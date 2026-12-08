// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestProjectEventStream_ResumesAcrossTwoHubInstancesAndStopsOnRevocation(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "hub.sqlite")
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	writer, err := Open(path, Options{})
	check(err)
	t.Cleanup(func() { _ = writer.Close() })
	check(writer.Init(ctx))
	reader, err := Open(path, Options{})
	check(err)
	t.Cleanup(func() { _ = reader.Close() })
	const ownerToken = "synthetic-project-event-stream-owner-token"
	owner, err := writer.Authenticate(ctx, ownerToken, ownerToken)
	check(err)
	for _, project := range []string{"demo", "other"} {
		_, err = writer.CreateProject(ctx, owner, Project{ID: project})
		check(err)
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Observer", Scope: "read"})
	check(err)
	build := func(project, key string) string {
		t.Helper()
		tasks, err := writer.Import(ctx, owner, ImportInput{Project: project, Change: key, Entries: []ImportEntry{
			{Key: "1.1", Title: key, Fingerprint: strings.Repeat("a", 64)},
		}})
		check(err)
		return tasks[0].ID
	}
	baselineTask := build("demo", "existing")
	serverFor := func(store *Store) *httptest.Server {
		t.Helper()
		handler, err := NewHandler(store, ownerToken)
		check(err)
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		return server
	}
	readServer, writeServer := serverFor(reader), serverFor(writer)
	get := func(server *httptest.Server, path, last string, status int) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+APIPrefix+path, nil)
		check(err)
		req.Header.Set("Authorization", "Bearer "+agent.Token)
		if last != "" {
			req.Header.Set("Last-Event-ID", last)
		}
		response, err := server.Client().Do(req)
		check(err)
		t.Cleanup(func() { _ = response.Body.Close() })
		if response.StatusCode != status {
			t.Fatalf("%s returned HTTP %d, want %d", path, response.StatusCode, status)
		}
		return response
	}

	res := get(readServer, "/projects/demo/snapshot", "", http.StatusOK)
	var snapshot struct {
		Tasks  []Task `json:"tasks"`
		Cursor int64  `json:"event_cursor"`
	}
	check(json.NewDecoder(res.Body).Decode(&snapshot))
	check(res.Body.Close())
	if snapshot.Cursor <= 0 || len(snapshot.Tasks) != 1 || snapshot.Tasks[0].ID != baselineTask {
		t.Fatalf("snapshot lost the task or the matching committed cursor: %+v", snapshot)
	}
	res = get(readServer, "/board-bootstrap", "", http.StatusOK)
	var initial boardBootstrap
	check(json.NewDecoder(res.Body).Decode(&initial))
	check(res.Body.Close())
	if initial.Identity.ID != agent.ID || initial.Identity.Owner || initial.Identity.Scope != "read" ||
		len(initial.Projects) != 1 || initial.Projects[0].ID != "demo" || initial.Board == nil ||
		initial.Board.EventCursor != snapshot.Cursor || !reflect.DeepEqual(initial.Board.Tasks, snapshot.Tasks) {
		t.Fatal("bootstrap must return the authorized identity, visible project and matching snapshot cursor")
	}
	const route = "/projects/demo/events/stream?after="
	base := strconv.FormatInt(snapshot.Cursor, 10)
	check(get(readServer, "/projects/other/events/stream", "", http.StatusForbidden).Body.Close())
	check(get(readServer, route+strconv.FormatInt(snapshot.Cursor+100, 10), "", http.StatusConflict).Body.Close())
	stream := get(readServer, route+base, "", http.StatusOK)
	if stream.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("unexpected content type %q", stream.Header.Get("Content-Type"))
	}
	first := bufio.NewScanner(stream.Body)
	_ = build("other", "hidden")
	_ = build("demo", "first")
	readEvent := func(scanner *bufio.Scanner, after int64) Event {
		t.Helper()
		var cursor int64
		var item Event
		for scanner.Scan() {
			line := scanner.Text()
			switch {
			case strings.HasPrefix(line, "id: "):
				var err error
				cursor, err = strconv.ParseInt(strings.TrimPrefix(line, "id: "), 10, 64)
				check(err)
			case strings.HasPrefix(line, "data: "):
				check(json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &item))
			case line == "" && cursor != 0:
				if item.Cursor != cursor || cursor <= after || item.Kind != "plan_imported" {
					t.Fatalf("expected exactly the next visible project event, got %+v", item)
				}
				return item
			}
		}
		t.Fatalf("stream ended before delivering a visible event: %v", scanner.Err())
		return Event{}
	}
	item := readEvent(first, snapshot.Cursor)
	check(stream.Body.Close())
	_ = build("demo", "second")
	next := get(writeServer, route+base, strconv.FormatInt(item.Cursor, 10), http.StatusOK)
	scanner := bufio.NewScanner(next.Body)
	latest := readEvent(scanner, item.Cursor)
	page, err := writer.Events(ctx, owner, "demo", snapshot.Cursor)
	check(err)
	if len(page.Items) != 2 || page.Items[0] != item || page.Items[1] != latest {
		t.Fatalf("SSE and REST fallback disagree: stream=%+v, %+v; poll=%+v", item, latest, page)
	}

	check(writer.RevokeAgent(ctx, owner, agent.ID))
	check(get(readServer, "/board-bootstrap", "", http.StatusUnauthorized).Body.Close())
	_ = build("demo", "after-revocation")
	for scanner.Scan() {
		if strings.HasPrefix(scanner.Text(), "data: ") {
			t.Fatalf("stream delivered project data after revocation: %q", scanner.Text())
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("revocation did not close the stream: %v", err)
	}
}

func TestProjectSnapshotNegotiatesCompressionWithoutChangingJSON(t *testing.T) {
	mux := http.NewServeMux()
	expected := ProjectSnapshot{
		Tasks:       []Task{{ID: "task", Project: "demo", Title: strings.Repeat("Fixture evidence ", 1000)}},
		EventCursor: 7,
	}
	registerProjectEventRoutes(mux, func(_ context.Context, _ Actor, project string) (ProjectSnapshot, error) {
		if project != "demo" {
			return ProjectSnapshot{}, fault("NOT_FOUND", "Project not found.")
		}
		return expected, nil
	}, nil, nil)

	for _, sample := range []struct {
		name, project, accept, encoding string
		status                          int
	}{
		{"browser", "demo", "deflate, gzip, br", "gzip", http.StatusOK},
		{"old client", "demo", "", "", http.StatusOK},
		{"gzip denied", "demo", "gzip;q=0, *;q=1", "", http.StatusOK},
		{"gzip allowed by wildcard", "demo", "br, *;q=0.4", "gzip", http.StatusOK},
		{"malformed quality", "demo", "gzip;q=broken", "", http.StatusOK},
		{"plain fault", "absent", "gzip", "", http.StatusNotFound},
	} {
		t.Run(sample.name, func(t *testing.T) {
			request := httptest.NewRequest(http.MethodGet, APIPrefix+"/projects/"+sample.project+"/snapshot", nil)
			request.Header.Set("Accept-Encoding", sample.accept)
			response := httptest.NewRecorder()
			mux.ServeHTTP(response, request)
			if response.Code != sample.status || response.Header().Get("Content-Encoding") != sample.encoding {
				t.Fatalf("snapshot returned status %d and encoding %q", response.Code, response.Header().Get("Content-Encoding"))
			}
			if sample.status != http.StatusOK {
				return
			}
			if response.Header().Get("Vary") != "Accept-Encoding" || response.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("snapshot lost cache controls: %v", response.Header())
			}
			var body io.Reader = response.Body
			if sample.encoding == "gzip" {
				reader, err := gzip.NewReader(response.Body)
				if err != nil {
					t.Fatal(err)
				}
				defer reader.Close()
				body = reader
			}
			var snapshot ProjectSnapshot
			decoder := json.NewDecoder(body)
			if err := decoder.Decode(&snapshot); err != nil || !reflect.DeepEqual(snapshot, expected) {
				t.Fatalf("snapshot changed during encoding: %v", err)
			}
			if err := decoder.Decode(new(any)); err != io.EOF {
				t.Fatalf("expected one complete snapshot: %v", err)
			}
		})
	}
}

func TestProjectTasksCompressionKeepsAccessAndBody(t *testing.T) {
	ctx := t.Context()
	store, err := Open(filepath.Join(t.TempDir(), "hub.sqlite"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerToken = "synthetic-project-task-list-owner-token"
	owner, err := store.Authenticate(ctx, ownerToken, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	for _, project := range []string{"demo", "other"} {
		if _, err := store.CreateProject(ctx, owner, Project{ID: project}); err != nil {
			t.Fatal(err)
		}
	}
	tasks, err := store.Import(ctx, owner, ImportInput{Project: "demo", Change: "plan", Entries: []ImportEntry{
		{Key: "1.1", Title: strings.Repeat("Fixture task ", 100), Fingerprint: strings.Repeat("a", 64)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Observer", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := NewHandler(store, ownerToken)
	if err != nil {
		t.Fatal(err)
	}
	request := func(project, accept string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, APIPrefix+"/projects/"+project+"/tasks", nil)
		req.Header.Set("Authorization", "Bearer "+agent.Token)
		req.Header.Set("Accept-Encoding", accept)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	plain := request("demo", "identity")
	compressed := request("demo", "gzip")
	if plain.Code != http.StatusOK || compressed.Code != http.StatusOK ||
		plain.Header().Get("Content-Encoding") != "" || compressed.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("task list status or encoding: %d %v / %d %v", plain.Code, plain.Header(), compressed.Code, compressed.Header())
	}
	for _, response := range []*httptest.ResponseRecorder{plain, compressed} {
		if response.Header().Get("Vary") != "Accept-Encoding" || response.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("task list lost cache controls: %v", response.Header())
		}
	}
	reader, err := gzip.NewReader(compressed.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	body, err := io.ReadAll(reader)
	if err != nil || string(body) != plain.Body.String() || !strings.Contains(string(body), tasks[0].ID) {
		t.Fatalf("compressed list changed the response body: %v", err)
	}
	if denied := request("other", "gzip"); denied.Code != http.StatusForbidden || denied.Header().Get("Content-Encoding") != "" ||
		strings.Contains(denied.Body.String(), tasks[0].ID) {
		t.Fatalf("unauthorized project returned task data or compressed fault: %d %v", denied.Code, denied.Header())
	}
}
