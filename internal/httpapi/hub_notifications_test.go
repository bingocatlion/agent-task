// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestHubEventNotice_RequiresAuthorizedBotManager_WhenAuthenticationIsOptional(t *testing.T) {
	// given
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
