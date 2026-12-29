// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/notificationstore"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"

	"github.com/gin-gonic/gin"
)

func hubEventTestPlatform(t *testing.T) (*repo.Store, func(string) http.Handler, domain.Project) {
	t.Helper()
	store, platform := dispatchTestPlatform(t)
	project, ok := store.Project("platform")
	if !ok || project.OwnerID == 0 {
		t.Fatal("fixture project owner is missing")
	}
	for i, role := range []string{"viewer", "member", "maintainer", "outsider"} {
		userID := int64(100 + i)
		if err := store.PutUser(domain.User{ID: userID, LoginName: "bridge-" + role}); err != nil {
			t.Fatal(err)
		}
		if role != "outsider" {
			project.Members = append(project.Members, domain.ProjectMember{UserID: userID, Role: role})
		}
		sum := sha256.Sum256([]byte("bridge-token-" + role))
		expires := time.Now().Add(time.Hour)
		if err := store.PutAPIToken(domain.APIToken{
			ID: "token-" + role, UserID: userID, TokenHash: hex.EncodeToString(sum[:]),
			ExpiresAt: &expires,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.PutProject(project); err != nil {
		t.Fatal(err)
	}
	bot := domain.NotificationBot{
		ID: "hub-event-bot", ProjectID: project.ID, OwnerID: project.OwnerID,
		Name: "test bot", BotID: "test-app", Enabled: true, SecretConfigured: true,
		Target: &domain.BotChat{ID: "private-target", Type: "group", Name: "private name"},
	}
	if err := store.SaveNotificationBot(bot, "fixture-secret"); err != nil {
		t.Fatal(err)
	}
	return store, platform, project
}

func TestHubEventNotice_RequiresAuthorizedBotManager_WhenAuthenticationIsOptional(t *testing.T) {
	// given
	store, platform, project := hubEventTestPlatform(t)
	h := platform("hub-event")
	const path = "/api/notification-bots/hub-event-bot/hub-events?projectId="
	const event = `{"source":"test-hub","project":"agent-work","cursor":123,"kind":"task_handoff","status":"review"}`
	const coordinate = "&source=test-hub&hubProject=agent-work&cursor=123"

	// when and then
	for _, tc := range []struct {
		role, project string
		status        int
	}{
		{"", project.ID, http.StatusUnauthorized},
		{"invalid", project.ID, http.StatusUnauthorized},
		{"viewer", project.ID, http.StatusForbidden},
		{"member", project.ID, http.StatusForbidden},
		{"outsider", project.ID, http.StatusForbidden},
		{"maintainer", "other", http.StatusNotFound},
	} {
		headers := map[string]string{}
		if tc.role != "" {
			headers["Authorization"] = "Bearer bridge-token-" + tc.role
		}
		rec := doJSON(t, h, http.MethodPost, path+tc.project, event, headers)
		if rec.Code != tc.status {
			t.Fatalf("%s in %s: got %d, want %d: %s", tc.role, tc.project, rec.Code, tc.status, rec.Body.String())
		}
		rec = doJSON(t, h, http.MethodGet, path+tc.project+coordinate, "", headers)
		if rec.Code != tc.status {
			t.Fatalf("receipt lookup for %s in %s: got %d, want %d: %s", tc.role, tc.project, rec.Code, tc.status, rec.Body.String())
		}
	}

	headers := map[string]string{"Authorization": "Bearer bridge-token-maintainer"}
	missing := doJSON(t, h, http.MethodGet, path+project.ID+coordinate, "", headers)
	if missing.Code != http.StatusNotFound || !strings.Contains(missing.Body.String(), "hub_receipt_not_found") {
		t.Fatalf("unrecorded coordinate should return a receipt-not-found error: %d %s", missing.Code, missing.Body.String())
	}
	if deliveries, err := store.NotificationDeliveries(project.ID); err != nil || len(deliveries) != 0 {
		t.Fatalf("lookup created work: %d deliveries (%v)", len(deliveries), err)
	}
	var deliveryID string
	for range 2 {
		rec := doJSON(t, h, http.MethodPost, path+project.ID, event, headers)
		var receipt struct{ ID, Status string }
		if err := json.Unmarshal(rec.Body.Bytes(), &receipt); err != nil || rec.Code != http.StatusOK ||
			receipt.ID == "" || receipt.Status != "pending" || strings.Contains(rec.Body.String(), "private") ||
			(deliveryID != "" && receipt.ID != deliveryID) {
			t.Fatalf("expected redacted delivery receipt: %d %s (%v)", rec.Code, rec.Body.String(), err)
		}
		deliveryID = receipt.ID
	}
	read := doJSON(t, h, http.MethodGet, path+project.ID+coordinate, "", headers)
	var receipt struct{ ID, Status, EventType string }
	if err := json.Unmarshal(read.Body.Bytes(), &receipt); err != nil || read.Code != http.StatusOK ||
		receipt.ID != deliveryID || receipt.Status != "pending" || receipt.EventType != "hub_review_requested" ||
		read.Header().Get("Cache-Control") != "no-store" || strings.Contains(read.Body.String(), "private") {
		t.Fatalf("expected the original redacted pending receipt: %d %s (%v)", read.Code, read.Body.String(), err)
	}
	for _, query := range []string{
		"&source=test-hub&hubProject=agent-work&cursor=124",
		"&source=other-hub&hubProject=agent-work&cursor=123",
		"&source=test-hub&hubProject=other-project&cursor=123",
	} {
		rec := doJSON(t, h, http.MethodGet, path+project.ID+query, "", headers)
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "hub_receipt_not_found") {
			t.Fatalf("different coordinate matched a receipt: %d %s", rec.Code, rec.Body.String())
		}
	}
	invalid := doJSON(t, h, http.MethodGet, path+project.ID+"&source=test-hub&hubProject=agent-work&cursor=0", "", headers)
	if invalid.Code != http.StatusBadRequest || !strings.Contains(invalid.Body.String(), "invalid_hub_event") {
		t.Fatalf("invalid coordinate was accepted: %d %s", invalid.Code, invalid.Body.String())
	}
	deliveries, err := store.NotificationDeliveries(project.ID)
	if err != nil || len(deliveries) != 1 || deliveries[0].ID != deliveryID {
		t.Fatalf("expected one persisted delivery, got %d (%v)", len(deliveries), err)
	}
}

func TestNotificationCatalogReadFailureKeepsHubEventRetryable(t *testing.T) {
	store, platform, project := hubEventTestPlatform(t)
	h := platform("hub-catalog-read-failure")
	const botID = "hub-event-bot"
	const event = `{"source":"test-hub","project":"agent-work","cursor":7201,"kind":"task_handoff","status":"review"}`
	headers := map[string]string{"Authorization": "Bearer bridge-token-maintainer"}
	const botPath = "/api/notification-bots/"
	eventPath := botPath + botID + "/hub-events?projectId=" + project.ID
	if missing := doJSON(t, h, http.MethodPut, botPath+"missing", `{}`, headers); missing.Code != http.StatusNotFound {
		t.Fatalf("missing Bot should return 404, got %d: %s", missing.Code, missing.Body.String())
	}
	var original []byte
	if err := store.DB.Raw("SELECT payload FROM notification_bots WHERE id = ?", botID).Row().Scan(&original); err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Exec("UPDATE notification_bots SET payload = ? WHERE id = ?", []byte("{"), botID).Error; err != nil {
		t.Fatal(err)
	}
	for _, req := range []struct{ method, path, body string }{
		{http.MethodGet, "/api/notification-bots?projectId=" + project.ID, ""},
		{http.MethodPut, botPath + botID, `{}`},
		{http.MethodPost, eventPath, event},
	} {
		rec := doJSON(t, h, req.method, req.path, req.body, headers)
		if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "notification_catalog_unavailable") || strings.Contains(rec.Body.String(), "JSON") {
			t.Fatalf("%s %s did not return an opaque, retryable catalog failure: %d %s", req.method, req.path, rec.Code, rec.Body.String())
		}
	}
	if deliveries, err := store.NotificationDeliveries(project.ID); err != nil || len(deliveries) != 0 {
		t.Fatalf("catalog failure caused a delivery: count=%d err=%v", len(deliveries), err)
	}
	if err := store.DB.Exec("UPDATE notification_bots SET payload = ? WHERE id = ?", original, botID).Error; err != nil {
		t.Fatal(err)
	}
	var firstReceipt string
	for attempt := range 2 {
		rec := doJSON(t, h, http.MethodPost, eventPath, event, headers)
		var receipt struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &receipt); err != nil || rec.Code != http.StatusOK || receipt.ID == "" {
			t.Fatalf("Hub retry %d failed after restoring the catalog: %d %s", attempt, rec.Code, rec.Body.String())
		}
		if attempt == 0 {
			firstReceipt = receipt.ID
		} else if receipt.ID != firstReceipt {
			t.Fatalf("retry created another delivery: %q instead of %q", receipt.ID, firstReceipt)
		}
	}
	if deliveries, err := store.NotificationDeliveries(project.ID); err != nil || len(deliveries) != 1 || deliveries[0].ID != firstReceipt {
		t.Fatalf("original event did not converge on one delivery: count=%d err=%v", len(deliveries), err)
	}
}

type hubNoticeProbe struct {
	queued, read int
	err          error
}

func (p *hubNoticeProbe) EnqueueHubNotice(context.Context, string, string, domain.HubEventNotice) (domain.NotificationDelivery, error) {
	p.queued++
	return domain.NotificationDelivery{}, p.err
}

func (p *hubNoticeProbe) LookupHubNoticeReceipt(context.Context, string, string, domain.HubEventNotice) (domain.NotificationDelivery, error) {
	p.read++
	return domain.NotificationDelivery{}, p.err
}

func TestHubEventNoticeUsesInjectedStoreAndPreservesWorkerGate(t *testing.T) {
	store, _, project := hubEventTestPlatform(t)
	probe := &hubNoticeProbe{}
	h := &notificationHandlers{deps: &deps{repo: store}, hubNotices: probe, hubProjects: store.ProjectsRepo}
	router := gin.New()
	router.GET("/bots/:id/hub-events", h.hubEvent)
	router.POST("/bots/:id/hub-events", h.hubEvent)
	path := "/bots/hub-event-bot/hub-events?projectId=" + project.ID
	headers := map[string]string{"Authorization": "Bearer bridge-token-maintainer"}
	const event = `{"source":"test-hub","project":"agent-work","cursor":123,"kind":"task_handoff","status":"review"}`
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{notificationstore.ErrHubNoticeConflict, http.StatusConflict, "hub_event_conflict"},
		{notificationstore.ErrHubNoticeTarget, http.StatusConflict, "target_unavailable"},
		{notificationstore.ErrDeliveryActionUnknown, http.StatusServiceUnavailable, "COMMIT_UNKNOWN"},
	} {
		probe.err = tc.err
		rec := doJSON(t, router, http.MethodPost, path, event, headers)
		if rec.Code != tc.status || !strings.Contains(rec.Body.String(), tc.code) {
			t.Fatalf("enqueue %v: %d %s", tc.err, rec.Code, rec.Body.String())
		}
	}
	probe.err = notificationstore.ErrHubNoticeNotFound
	rec := doJSON(t, router, http.MethodGet, path+"&source=test-hub&hubProject=agent-work&cursor=123", "", headers)
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "hub_receipt_not_found") {
		t.Fatalf("receipt: %d %s", rec.Code, rec.Body.String())
	}

	// A portable catalog alone does not provide notification workers.
	h.catalog = store
	rec = doJSON(t, router, http.MethodPost, path, event, headers)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "notification_worker_unavailable") {
		t.Fatalf("worker gate: %d %s", rec.Code, rec.Body.String())
	}
	if probe.queued != 3 || probe.read != 1 {
		t.Fatalf("unexpected store calls: queued=%d read=%d", probe.queued, probe.read)
	}
}

func TestHubEventNoticeKeepsPrimaryProjectAuthorityWithSelectedExecutionProjects(t *testing.T) {
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	primary, _, project := hubEventTestPlatform(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	outsider, ok := primary.UserByLoginName("bridge-outsider")
	if !ok {
		t.Fatal("missing primary outsider")
	}
	other, ok := selected.Project(project.ID)
	if !ok {
		t.Fatal("missing matching execution project")
	}
	other.OwnerID = outsider.ID
	other.Members = []domain.ProjectMember{}
	if err := selected.PutProject(other); err != nil {
		t.Fatal(err)
	}
	en := engine.New(primary, runtime.NewManager(t.TempDir()))
	en.ConfigureExecution("hub-mixed", "hub-mixed", 30*time.Second, false)
	ctx, cancel := context.WithCancel(t.Context())
	router, bg := NewWithNotificationsAndBackground(ctx, primary, en, tracker.NewService(), "", "", notification.New(primary),
		BackgroundOptions{ExecutionStorage: ExecutionHTTPStorage{Projects: selected.ProjectsRepo}})
	t.Cleanup(func() {
		cancel()
		bg.Stop()
	})

	path := "/api/notification-bots/hub-event-bot/hub-events?projectId=" + project.ID
	const event = `{"source":"test-hub","project":"agent-work","cursor":123,"kind":"task_handoff","status":"review"}`
	for _, tc := range []struct {
		role   string
		status int
	}{
		{"maintainer", http.StatusOK},
		{"outsider", http.StatusForbidden},
	} {
		headers := map[string]string{"Authorization": "Bearer bridge-token-" + tc.role}
		post := doJSON(t, router, http.MethodPost, path, event, headers)
		get := doJSON(t, router, http.MethodGet, path+"&source=test-hub&hubProject=agent-work&cursor=123", "", headers)
		if post.Code != tc.status || get.Code != tc.status {
			t.Fatalf("primary %s: POST %d %s, GET %d %s", tc.role, post.Code, post.Body.String(), get.Code, get.Body.String())
		}
	}
}
