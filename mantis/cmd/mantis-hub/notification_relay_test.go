// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/internal/filelock"
	"mantis.local/mantis/openspecfile"
)

func TestNotificationRelay_DoesNotOverwriteCheckpointFromAnotherProcess(t *testing.T) {
	// given
	var tip atomic.Int64
	tip.Store(1)
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var after int64
		if _, err := fmt.Sscan(r.URL.Query().Get("after"), &after); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		page := hub.EventPage{Next: after}
		for cursor := after + 1; cursor <= tip.Load(); cursor++ {
			page.Items = append(page.Items, hub.Event{Cursor: cursor, Kind: "task_handoff", Status: "review"})
			page.Next = cursor
		}
		_ = json.NewEncoder(w).Encode(page)
	}))
	t.Cleanup(source.Close)
	firstAccepted := make(chan struct{})
	resumeFirst := make(chan struct{})
	var resumeOnce sync.Once
	release := func() { resumeOnce.Do(func() { close(resumeFirst) }) }
	t.Cleanup(release)
	var attempts atomic.Int32
	platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event hubNoticePayload
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if attempts.Add(1) == 1 {
			close(firstAccepted)
			<-resumeFirst
		}
		key := fmt.Sprintf("hub_event\x00platform\x00bot\x00fixture\x00demo\x00%d", event.Cursor)
		_ = json.NewEncoder(w).Encode(hubNoticeReceipt{
			ID: fmt.Sprintf("%x", sha256.Sum256([]byte(key))), Status: "sent", EventType: "hub_review_requested",
		})
	}))
	t.Cleanup(platform.Close)
	defer release()
	t.Setenv("MANTIS_TOKEN", "fixture-hub-token")
	t.Setenv("MANTIS_NOTIFICATION_PLATFORM_TOKEN", "fixture-platform-token")
	state := filepath.Join(t.TempDir(), "relay.json")
	args := []string{"notification-relay", "-url", source.URL, "-platform-url", platform.URL,
		"-project", "demo", "-platform-project", "platform", "-bot", "bot", "-source", "fixture",
		"-state", state, "-after", "0", "-watch", "0"}

	// when the first relay holds a page and the source publishes another event
	firstResult := make(chan error, 1)
	go func() { firstResult <- run(t.Context(), args) }()
	select {
	case <-firstAccepted:
	case err := <-firstResult:
		t.Fatalf("first relay did not reach the platform: %v", err)
	case <-t.Context().Done():
		t.Fatal("first notification was not submitted")
	}
	tip.Store(2)
	otherErr := run(t.Context(), args)
	release()
	if err := <-firstResult; err != nil {
		t.Fatal(err)
	}

	// then another relay cannot write a competing checkpoint or repeat a post
	if !errors.Is(otherErr, filelock.ErrBusy) || attempts.Load() != 1 {
		t.Fatalf("competing relay was allowed to post: attempts=%d, error=%v", attempts.Load(), otherErr)
	}
	if err := run(t.Context(), args); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), args); err != nil {
		t.Fatal(err)
	}
	var checkpoint hubNoticeCheckpoint
	data, err := os.ReadFile(state)
	if err != nil || json.Unmarshal(data, &checkpoint) != nil || checkpoint.Cursor != 2 || attempts.Load() != 2 {
		t.Fatalf("expected cursor 2 after exactly two posts: attempts=%d, cursor=%d, error=%v", attempts.Load(), checkpoint.Cursor, err)
	}
}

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
		if r.Method == http.MethodGet {
			http.NotFound(w, r)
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
		_ = json.NewEncoder(w).Encode(hubNoticeReceipt{ID: id, Status: "pending", EventType: "hub_review_requested"})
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

func TestNotificationRelay_MatchesOnlyACompleteProviderReceiptToTheOriginalEvent(t *testing.T) {
	binding := hubNoticeBinding{Source: "fixture", Project: "demo", PlatformProject: "platform", Bot: "bot"}
	now := time.Now().UTC()
	event := hub.Event{Cursor: 5, TaskID: "task-first", Actor: "private-actor", Kind: "task_handoff", Status: "review", At: now}
	valid := hubProviderReceipt{
		hubNoticeReceipt: hubNoticeReceipt{ID: binding.receiptID(event.Cursor), Status: "sent", EventType: "hub_review_requested"},
		SentAt:           &now, ReceiptSource: "platform", DeliveryGeneration: 1, PlatformMessageID: "provider-receipt",
	}
	for _, tc := range []struct {
		name   string
		change func(*hub.Event, *hubProviderReceipt)
		want   string
	}{
		{name: "matched"},
		{name: "wrong delivery", change: func(_ *hub.Event, r *hubProviderReceipt) { r.ID = binding.receiptID(6) }, want: "does not match"},
		{name: "pending", change: func(_ *hub.Event, r *hubProviderReceipt) { r.Status = "pending" }, want: "no complete provider receipt"},
		{name: "manual", change: func(_ *hub.Event, r *hubProviderReceipt) { r.ReceiptSource = "manual" }, want: "no complete provider receipt"},
		{name: "archived", change: func(_ *hub.Event, r *hubProviderReceipt) { r.Archived = true }, want: "no complete provider receipt"},
		{name: "missing message", change: func(_ *hub.Event, r *hubProviderReceipt) { r.PlatformMessageID = "" }, want: "no complete provider receipt"},
		{name: "missing generation", change: func(_ *hub.Event, r *hubProviderReceipt) { r.DeliveryGeneration = 0 }, want: "no complete provider receipt"},
		{name: "missing time", change: func(_ *hub.Event, r *hubProviderReceipt) { r.SentAt = nil }, want: "no complete provider receipt"},
		{name: "wrong event", change: func(e *hub.Event, _ *hubProviderReceipt) { e.Cursor++ }, want: "could not be verified"},
		{name: "wrong type", change: func(_ *hub.Event, r *hubProviderReceipt) { r.EventType = "hub_lease_expired" }, want: "type does not match"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			candidate, receipt := event, valid
			if tc.change != nil {
				tc.change(&candidate, &receipt)
			}
			source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != "/api/hub/v1/projects/demo/events" || r.URL.Query().Get("after") != "4" {
					t.Error("receipt verification used an unexpected Hub request")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				_ = json.NewEncoder(w).Encode(hub.EventPage{Items: []hub.Event{candidate}, Next: candidate.Cursor})
			}))
			t.Cleanup(source.Close)
			proof, err := binding.verifyProviderReceipt(t.Context(), apiClient{base: source.URL}, event.Cursor, receipt)
			if tc.want != "" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || proof.Cursor != 0 {
					t.Fatalf("receipt verification did not reject %s: %+v (%v)", tc.name, proof, err)
				}
				return
			}
			if err != nil || proof.Cursor != 5 || proof.Binding != binding || proof.TaskID != event.TaskID ||
				proof.Kind != event.Kind || proof.Status != event.Status || proof.Receipt.PlatformMessageID != valid.PlatformMessageID {
				t.Fatalf("verification did not return the matched event and receipt: %+v (%v)", proof, err)
			}
			encoded, err := json.Marshal(proof)
			if err != nil || bytes.Contains(encoded, []byte(event.Actor)) {
				t.Fatalf("verification exposed the event actor: %s (%v)", encoded, err)
			}
		})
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

func TestNotificationRelay_ReconcilesUnknownCommitBeforeAdvancing(t *testing.T) {
	const after = int64(4)
	event := hub.Event{Cursor: 5, Kind: "task_handoff", Status: "review"}
	binding := hubNoticeBinding{Source: "fixture", Project: "demo", PlatformProject: "platform", Bot: "bot"}
	const deliveryKey = "hub_event\x00platform\x00bot\x00fixture\x00demo\x005"
	id := fmt.Sprintf("%x", sha256.Sum256([]byte(deliveryKey)))
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(hub.EventPage{Items: []hub.Event{event}, Next: event.Cursor})
	}))
	t.Cleanup(source.Close)

	for _, fixture := range []struct {
		name         string
		postStatus   int
		postBody     string
		lookupStatus int
		receiptID    string
		eventType    string
		wantCursor   int64
	}{
		{"original receipt", 503, `{"code":"COMMIT_UNKNOWN"}`, 200, id, "hub_review_requested", event.Cursor},
		{"receipt absent", 503, `{"code":"COMMIT_UNKNOWN"}`, 404, "", "", after},
		{"different delivery", 503, `{"code":"COMMIT_UNKNOWN"}`, 200, strings.Repeat("0", 64), "hub_review_requested", after},
		{"different event type", 503, `{"code":"COMMIT_UNKNOWN"}`, 200, id, "hub_lease_expired", after},
		{"truncated receipt", 200, `{"id":`, 200, id, "hub_review_requested", event.Cursor},
		{"truncated receipt not committed", 200, `{"id":`, 404, "", "", after},
		{"empty decoded receipt", 200, `null`, 200, id, "hub_review_requested", event.Cursor},
		{"incomplete receipt not committed", 200, `{}`, 404, "", "", after},
		{"receipt without state", 200, fmt.Sprintf(`{"id":%q,"eventType":"hub_review_requested"}`, id),
			200, id, "hub_review_requested", event.Cursor},
		{"older platform response", 200, fmt.Sprintf(`{"id":%q,"status":"pending"}`, id),
			200, id, "hub_review_requested", event.Cursor},
		{"different event type in successful response", 200,
			fmt.Sprintf(`{"id":%q,"status":"pending","eventType":"hub_lease_expired"}`, id), 0, "", "", after},
		{"different ID in incomplete response", 200,
			fmt.Sprintf(`{"id":%q}`, strings.Repeat("0", 64)), 0, "", "", after},
		{"request timeout", 408, "Request Timeout", 200, id, "hub_review_requested", event.Cursor},
		{"request timeout without a receipt", 408, "Request Timeout", 404, "", "", after},
		{"gateway replaced the response", 502, "Bad Gateway", 200, id, "hub_review_requested", event.Cursor},
		{"gateway timed out", 504, "Gateway Timeout", 200, id, "hub_review_requested", event.Cursor},
		{"server unavailable", 503, `{}`, 404, "", "", after},
		{"gateway without a receipt", 502, "Bad Gateway", 404, "", "", after},
		{"forbidden", 403, `{}`, 0, "", "", after},
		{"input conflict", 409, `{"code":"hub_event_conflict"}`, 0, "", "", after},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			var posts, lookups atomic.Int32
			platform := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/notification-bots/bot/hub-events" || r.URL.Query().Get("projectId") != "platform" {
					t.Errorf("unexpected destination: %s", r.URL)
				}
				switch r.Method {
				case http.MethodPost:
					posts.Add(1)
					var input hubNoticePayload
					if err := json.NewDecoder(r.Body).Decode(&input); err != nil ||
						input != (hubNoticePayload{Source: "fixture", Project: "demo", Cursor: 5, Kind: "task_handoff", Status: "review"}) {
						t.Errorf("wrong submission: %+v (%v)", input, err)
					}
					w.WriteHeader(fixture.postStatus)
					_, _ = w.Write([]byte(fixture.postBody))
				case http.MethodGet:
					lookups.Add(1)
					query := r.URL.Query()
					if query.Get("source") != "fixture" || query.Get("hubProject") != "demo" || query.Get("cursor") != "5" {
						t.Errorf("wrong receipt coordinates: %s", r.URL)
					}
					if fixture.lookupStatus == 0 {
						t.Error("unexpected receipt lookup")
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					w.WriteHeader(fixture.lookupStatus)
					_ = json.NewEncoder(w).Encode(hubNoticeReceipt{ID: fixture.receiptID, Status: "pending", EventType: fixture.eventType})
				default:
					t.Errorf("unexpected HTTP method: %s", r.Method)
					w.WriteHeader(http.StatusMethodNotAllowed)
				}
			}))
			t.Cleanup(platform.Close)

			cursor, err := relayHubNotificationPage(t.Context(), apiClient{base: source.URL}, apiClient{base: platform.URL}, binding, after)
			if cursor != fixture.wantCursor || (err == nil) != (fixture.wantCursor == event.Cursor) {
				t.Fatalf("cursor=%d, error=%v, want cursor=%d", cursor, err, fixture.wantCursor)
			}
			wantLookups := int32(0)
			if fixture.lookupStatus != 0 {
				wantLookups = 1
			}
			if posts.Load() != 1 || lookups.Load() != wantLookups {
				t.Fatalf("requests = %d POST, %d GET; want 1 POST, %d GET", posts.Load(), lookups.Load(), wantLookups)
			}
		})
	}
}
