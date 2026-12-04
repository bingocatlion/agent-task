// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"

	"mantis.local/mantis/hub/storage/sqlite"
	"net/http"
	"strconv"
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
		tasks, err := projectTasksWithDependencies(ctx, tx, project)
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

type projectEventPageReader func(context.Context, Actor, string, int64, bool) (EventPage, error)

func registerProjectEventRoutes(m *http.ServeMux,
	snapshot func(context.Context, Actor, string) (ProjectSnapshot, error),
	poll func(context.Context, Actor, string, int64) (EventPage, error),
	stream projectEventPageReader,
) {
	const projectRoute = "GET " + APIPrefix + "/projects/{project}/"
	m.HandleFunc(projectRoute+"snapshot", read(func(ctx context.Context, actor Actor, r *http.Request) (ProjectSnapshot, error) {
		return snapshot(ctx, actor, r.PathValue("project"))
	}))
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
