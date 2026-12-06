// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/openspecfile"
)

func TestNotificationRelay_ReplaysCommittedReview_WhenFirstReceiptIsLost(t *testing.T) {
	// given
	ctx := t.Context()
	dir := t.TempDir()
	store, err := hub.Open(filepath.Join(dir, "hub.sqlite"), hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "owner-token-for-notification-relay-test"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	items, err := openspecfile.Parse([]byte("- [ ] 1.1 private task title\n"), false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Import(ctx, owner, hub.ImportInput{
		Project: "demo", Change: "test", Entries: []hub.ImportEntry{items[0].Entry},
	}); err != nil {
		t.Fatal(err)
	}
	issued, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "private agent name", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := store.Authenticate(ctx, issued.Token, token)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := store.ClaimNext(ctx, actor, hub.ClaimInput{Project: "demo"})
	if err != nil || claim == nil {
		t.Fatalf("claim = %+v, err = %v", claim, err)
	}
	if _, err := store.Handoff(ctx, actor, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: claim.ID, ClaimToken: claim.Token},
		ToStatus:   "review", Note: "private review note", RequestID: "send-to-review",
	}); err != nil {
		t.Fatal(err)
	}
	reader, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Notification reader", Scope: "read"})
	if err != nil {
		t.Fatal(err)
	}
	hubHandler, err := hub.NewHandler(store, token)
	if err != nil {
		t.Fatal(err)
	}
	hubServer := httptest.NewServer(hubHandler)
	t.Cleanup(hubServer.Close)

	var accepted []map[string]any
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/notification-bots/bot/hub-events" || r.URL.Query().Get("projectId") != "platform" ||
			r.Header.Get("Authorization") != "Bearer test-platform-token" {
			t.Errorf("unexpected bridge request: %s", r.URL.Path)
			w.WriteHeader(http.StatusForbidden)
			return
		}
		var event map[string]any
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		accepted = append(accepted, event)
		if len(accepted) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		key := fmt.Sprintf("hub_event\x00platform\x00bot\x00test-hub\x00demo\x00%.0f", event["cursor"])
		id := fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
		if len(accepted) == 2 {
			id = strings.Repeat("0", 64)
		}
		_ = json.NewEncoder(w).Encode(map[string]string{"id": id, "status": "pending"})
	}))
	t.Cleanup(platform.Close)
	t.Setenv("MANTIS_TOKEN", reader.Token)
	t.Setenv("MANTIS_NOTIFICATION_PLATFORM_TOKEN", "test-platform-token")
	state := filepath.Join(dir, "relay.json")
	args := []string{"notification-relay", "-url", hubServer.URL, "-platform-url", platform.URL,
		"-project", "demo", "-platform-project", "platform", "-bot", "bot", "-source", "test-hub",
		"-state", state, "-after", "0", "-watch", "0"}

	// when
	if err := run(ctx, args); err == nil {
		t.Fatal("lost receipt must leave a retryable error")
	}
	if err := run(ctx, args); err == nil {
		t.Fatal("an HTTP 200 receipt for a different delivery must not advance the checkpoint")
	}
	if _, err := os.Stat(state); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the mismatched receipt wrote a checkpoint: %v", err)
	}
	if err := run(ctx, args); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, args); err != nil {
		t.Fatal(err)
	}

	// then
	if err := run(ctx, append(args, "-state", filepath.Join(dir, "future.json"), "-after", "9223372036854775807")); err == nil {
		t.Fatal("future cursor must be rejected")
	}
	if err := run(ctx, append(args, "-source", "other-history")); err == nil {
		t.Fatal("checkpoint must not be used with another history")
	}
	if len(accepted) != 3 {
		t.Fatalf("expected two replays and no further sends, got %d", len(accepted))
	}
	for _, event := range accepted {
		if len(event) != 5 || event["source"] != "test-hub" || event["project"] != "demo" ||
			event["kind"] != "task_handoff" || event["status"] != "review" || event["cursor"] != accepted[0]["cursor"] {
			t.Fatalf("unexpected event coordinates: %#v", event)
		}
	}
}

func TestNotificationRelay_RejectsTheWholeInvalidPageBeforeEnqueue(t *testing.T) {
	const after = int64(4)
	event := hub.Event{Cursor: 5, Kind: "task_handoff", Status: "review"}
	binding := hubNoticeBinding{Source: "fixture", Project: "demo", PlatformProject: "platform", Bot: "bot"}
	for _, fixture := range []struct {
		name string
		page hub.EventPage
	}{
		{"inconsistent_next_cursor", hub.EventPage{Items: []hub.Event{event}, Next: 6}},
		{"repeated_event_cursor", hub.EventPage{Items: []hub.Event{event, event}, Next: event.Cursor}},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			// given
			source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(fixture.page)
			}))
			t.Cleanup(source.Close)
			var requests atomic.Int32
			platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				key := "hub_event\x00platform\x00bot\x00fixture\x00demo\x005"
				_ = json.NewEncoder(w).Encode(map[string]string{"id": fmt.Sprintf("%x", sha256.Sum256([]byte(key))), "status": "pending"})
			}))
			t.Cleanup(platform.Close)

			// when
			cursor, err := relayHubNotificationPage(t.Context(), apiClient{base: source.URL}, apiClient{base: platform.URL}, binding, after)

			// then
			if err == nil || cursor != after || requests.Load() != 0 {
				t.Fatalf("invalid page sent %d events and returned cursor %d: %v", requests.Load(), cursor, err)
			}
		})
	}
}
