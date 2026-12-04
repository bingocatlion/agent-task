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
	}

	headers := map[string]string{"Authorization": "Bearer bridge-token-maintainer"}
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
	deliveries, err := store.NotificationDeliveries(project.ID)
	if err != nil || len(deliveries) != 1 || deliveries[0].ID != deliveryID {
		t.Fatalf("expected one persisted delivery, got %d (%v)", len(deliveries), err)
	}
}
