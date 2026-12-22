// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"

	"golang.org/x/sync/errgroup"
	"mantis.local/mantis/hub/storage/sqlite"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ProjectSnapshot pairs the task board with the last event visible in the same transaction.
type ProjectSnapshot struct {
	Tasks       []Task `json:"tasks"`
	EventCursor int64  `json:"event_cursor"`
}

func (s *Store) SnapshotProject(ctx context.Context, actor Actor, project string) (ProjectSnapshot, error) {
	if err := projectAccess(actor, project); err != nil {
		return ProjectSnapshot{}, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (ProjectSnapshot, error) {
		if err := requireProject(ctx, tx, project); err != nil {
			return ProjectSnapshot{}, err
		}
		cursor, err := sqlite.ProjectEventHead(ctx, tx, project)
		if err != nil {
			return ProjectSnapshot{}, err
		}
		tasks, err := projectTasksWithDependencies(ctx, tx, actor, project, "")
		return ProjectSnapshot{Tasks: tasks, EventCursor: cursor}, err
	})
}

func (s *Store) streamEventPage(ctx context.Context, actor Actor, project string, after int64, first bool) (EventPage, error) {
	if err := projectAccess(actor, project); err != nil {
		return EventPage{}, err
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (EventPage, error) {
		if err := requireProject(ctx, tx, project); err != nil {
			return EventPage{}, err
		}
		if first {
			head, err := sqlite.ProjectEventHead(ctx, tx, project)
			if err != nil {
				return EventPage{}, err
			}
			if after > head {
				return EventPage{}, fault("CURSOR_RESET", "The event cursor is no longer in this project history. Read a fresh snapshot.")
			}
		}
		return readProjectEvents(ctx, tx, project, after)
	})
}

func streamStartCursor(r *http.Request) (int64, error) {
	raw := r.Header.Get("Last-Event-ID")
	if raw == "" {
		raw = r.URL.Query().Get("after")
	}
	if raw == "" {
		return 0, nil
	}
	after, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || after < 0 {
		return 0, fault("VALIDATION", "Invalid event cursor.")
	}
	return after, nil
}

type boardBootstrap struct {
	Identity IdentityReport   `json:"identity"`
	Projects []Project        `json:"projects"`
	Board    *ProjectSnapshot `json:"board,omitempty"`
}

func registerBoardBootstrap(m *http.ServeMux,
	identity func(context.Context, Actor, PresenceInput) (IdentityReport, error),
	projects func(context.Context, Actor) ([]Project, error),
	snapshot func(context.Context, Actor, string) (ProjectSnapshot, error),
) {
	m.HandleFunc("GET "+APIPrefix+"/board-bootstrap", compressProjectJSON(read(func(ctx context.Context, actor Actor, _ *http.Request) (boardBootstrap, error) {
		var out boardBootstrap
		var boardProject string
		loadBoard := func(ctx context.Context, project string) error {
			board, err := snapshot(ctx, actor, project)
			if err == nil {
				out.Board, boardProject = &board, project
			}
			return err
		}
		group, ctx := errgroup.WithContext(ctx)
		group.Go(func() error {
			var err error
			out.Identity, err = identity(ctx, actor, PresenceInput{})
			return err
		})
		// An Agent already has a selected project. The authorized board snapshot
		// can start immediately while the two existing session reads run.
		hasProject := !actor.Owner && actor.Project != ""
		if hasProject {
			group.Go(func() error { return loadBoard(ctx, actor.Project) })
		}
		group.Go(func() error {
			visible, err := projects(ctx, actor)
			out.Projects = visible
			if err == nil && !hasProject && len(visible) != 0 {
				return loadBoard(ctx, visible[0].ID)
			}
			return err
		})
		if err := group.Wait(); err != nil {
			return boardBootstrap{}, err
		}
		if boardProject != "" && (len(out.Projects) == 0 || out.Projects[0].ID != boardProject) {
			return boardBootstrap{}, fault("UNAUTHORIZED", "The visible project changed. Connect again.")
		}
		return out, nil
	})))
}

type projectEventPageReader func(context.Context, Actor, string, int64, bool) (EventPage, error)

func registerProjectEventRoutes(m *http.ServeMux,
	snapshot func(context.Context, Actor, string) (ProjectSnapshot, error),
	poll func(context.Context, Actor, string, int64) (EventPage, error),
	stream projectEventPageReader,
) {
	const projectRoute = "GET " + APIPrefix + "/projects/{project}/"
	m.HandleFunc(projectRoute+"snapshot", compressProjectJSON(read(func(ctx context.Context, actor Actor, r *http.Request) (ProjectSnapshot, error) {
		return snapshot(ctx, actor, r.PathValue("project"))
	})))
	m.HandleFunc(projectRoute+"events/stream", func(w http.ResponseWriter, r *http.Request) {
		serveProjectEventStream(w, r, stream)
	})
	projectEvents := read(func(ctx context.Context, actor Actor, r *http.Request) (EventPage, error) {
		var after int64
		if query := r.URL.Query().Get("after"); query != "" {
			value, err := strconv.ParseInt(query, 10, 64)
			if err != nil {
				return EventPage{}, fault("VALIDATION", "Invalid event cursor.")
			}
			after = value
		}
		if r.URL.Query().Get("validate_cursor") == "1" {
			return stream(ctx, actor, r.PathValue("project"), after, true)
		}
		return poll(ctx, actor, r.PathValue("project"), after)
	})
	m.HandleFunc(projectRoute+"events", projectEvents)
	m.HandleFunc(projectRoute+"audit", func(w http.ResponseWriter, r *http.Request) {
		if err := ownerOnly(getActor(r.Context())); err != nil {
			writeFault(w, err)
			return
		}
		projectEvents(w, r)
	})
}

func compressProjectJSON(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Vary", "Accept-Encoding")
		if r.Method == http.MethodHead || !acceptsProjectGzip(r.Header.Values("Accept-Encoding")) {
			next(w, r)
			return
		}
		writer := &projectGzipWriter{ResponseWriter: w}
		next(writer, r)
		if writer.compressed != nil {
			if err := writer.compressed.Close(); err != nil {
				slog.Debug("hub compressed project response closed", "error", err)
			}
		}
	}
}

func acceptsProjectGzip(fields []string) bool {
	var wildcard bool
	for _, field := range fields {
		for _, item := range strings.Split(field, ",") {
			coding, parameters, hasQuality := strings.Cut(item, ";")
			coding = strings.ToLower(strings.TrimSpace(coding))
			if coding != "gzip" && coding != "*" {
				continue
			}
			accepted := true
			if hasQuality {
				key, value, ok := strings.Cut(parameters, "=")
				quality, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
				accepted = ok && strings.EqualFold(strings.TrimSpace(key), "q") && err == nil && quality > 0 && quality <= 1
			}
			if coding == "gzip" {
				return accepted
			}
			wildcard = accepted
		}
	}
	return wildcard
}

type projectGzipWriter struct {
	http.ResponseWriter
	compressed *gzip.Writer
}

func (w *projectGzipWriter) WriteHeader(status int) {
	if status == http.StatusOK {
		// BestSpeed keeps large project responses inexpensive to encode.
		if compressed, err := gzip.NewWriterLevel(w.ResponseWriter, gzip.BestSpeed); err == nil {
			w.compressed = compressed
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Del("Content-Length")
		}
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *projectGzipWriter) Write(data []byte) (int, error) {
	if w.compressed != nil {
		return w.compressed.Write(data)
	}
	return w.ResponseWriter.Write(data)
}

func serveProjectEventStream(w http.ResponseWriter, r *http.Request, readPage projectEventPageReader) {
	project, actor := r.PathValue("project"), getActor(r.Context())
	if actor.credentialPolicy != "" {
		writeFault(w, credentialPermissionDenied())
		return
	}
	if err := projectAccess(actor, project); err != nil {
		writeFault(w, err)
		return
	}
	cursor, err := streamStartCursor(r)
	if err != nil {
		writeFault(w, err)
		return
	}
	// End each stream before the outer HTTP server's write timeout. The client
	// resumes from its last processed event on any serving instance.
	ctx, closeStream := context.WithTimeout(r.Context(), 25*time.Second)
	defer closeStream()
	page, err := readPage(ctx, actor, project, cursor, true)
	if err != nil {
		writeFault(w, err)
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("X-Accel-Buffering", "no")
	res := http.NewResponseController(w)
	if _, err := io.WriteString(w, ": connected\n\n"); err != nil || res.Flush() != nil {
		return
	}
	poll := time.NewTicker(500 * time.Millisecond)
	defer poll.Stop()
	keepalive := time.NewTicker(8 * time.Second)
	defer keepalive.Stop()

	for {
		if len(page.Items) > 0 {
			if err := writeProjectEvents(w, page.Items); err != nil || res.Flush() != nil {
				return
			}
			cursor = page.Next
		}
		if len(page.Items) < projectEventPageSize {
			select {
			case <-ctx.Done():
				return
			case <-poll.C:
			case <-keepalive.C:
				if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil || res.Flush() != nil {
					return
				}
			}
		}
		page, err = readPage(ctx, actor, project, cursor, false)
		if err != nil {
			return
		}
	}
}

func writeProjectEvents(w io.Writer, events []Event) error {
	for _, item := range events {
		body, err := json.Marshal(item)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", item.Cursor, body); err != nil {
			return err
		}
	}
	return nil
}
