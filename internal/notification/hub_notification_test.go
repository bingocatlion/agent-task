// SPDX-License-Identifier: GPL-3.0-only
package notification

import (
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestHubEventNotice_ReplaysOneDelivery_WhenReceiptIsLost(t *testing.T) {
	// given
	store, service, provider, bot, event := hubNotificationFixture(t)

	// when
	first, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	retry, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	if first.ID == "" || retry.ID != first.ID || first.Status != "pending" || retry.Status != "pending" {
		t.Fatalf("expected one pending receipt, got %q/%q and %q/%q", first.ID, first.Status, retry.ID, retry.Status)
	}
	changed := event
	changed.Kind, changed.Status = "lease_expired", "blocked"
	if _, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, changed); !errors.Is(err, repo.ErrHubNoticeConflict) {
		t.Fatalf("same event with different kind returned %v", err)
	}
	if processed, err := service.ProcessOne(t.Context()); !processed || err != nil {
		t.Fatalf("processing notice: %v %v", processed, err)
	}

	// then
	receipt, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || receipt.ID != first.ID || receipt.Status != "sent" || receipt.SentAt == nil {
		t.Fatalf("sent receipt = %+v, error = %v", receipt, err)
	}
	if _, err := store.PurgeBotNotifications(t.Context(), time.Now().UTC().Add(3*time.Hour),
		repo.BotRetentionPolicy{Body: time.Hour, Record: 2 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	archived, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || archived.ID != first.ID || archived.Status != "sent" || archived.TargetID != "" || archived.Content != "" {
		t.Fatalf("expected a redacted receipt after retention, got %q/%q, err=%v", archived.ID, archived.Status, err)
	}
	if processed, err := service.ProcessOne(context.Background()); processed || err != nil {
		t.Fatalf("replay added delivery work: %v %v", processed, err)
	}
	if provider.sent != 1 || !strings.Contains(provider.content, "1 项任务待审核") ||
		strings.Contains(provider.content, event.Source) || strings.Contains(provider.content, event.Project) {
		t.Fatalf("expected one count-only delivery, got %d %q", provider.sent, provider.content)
	}
}

func TestHubEventNotice_StopsWithoutResending_WhenSendResultWasLost(t *testing.T) {
	// given
	store, service, provider, bot, event := hubNotificationFixture(t)
	queued, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	// Recover a worker whose lease expired after it stamped the send intent.
	claimed, err := store.ClaimNotification(time.Now().UTC().Add(time.Second), "stopped-worker")
	if err != nil || claimed == nil {
		t.Fatalf("claim: %v (%v)", claimed, err)
	}
	if _, _, _, err := store.BeginNotificationPush(*claimed); err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
		Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}

	// when
	if processed, err := service.ProcessOne(t.Context()); !processed || err != nil {
		t.Fatalf("processing notice: %v %v", processed, err)
	}

	// then
	receipt, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || receipt.Status != "send_unknown" || provider.sent != 0 {
		t.Fatalf("expected no resend after unknown outcome: %q, sends=%d, err=%v", receipt.Status, provider.sent, err)
	}
}

func TestHubEventNotice_StopsWithoutSending_WhenConfiguredTargetChanges(t *testing.T) {
	// given
	store, service, provider, bot, event := hubNotificationFixture(t)
	if _, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event); err != nil {
		t.Fatal(err)
	}
	bot.Target = &domain.BotChat{ID: "replacement-chat", Type: "group", Name: "新研发群"}
	if err := store.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}

	// when
	if processed, err := service.ProcessOne(t.Context()); !processed || err != nil {
		t.Fatalf("processing notice: %v %v", processed, err)
	}

	// then
	receipt, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || receipt.Status != "target_unavailable" || provider.sent != 0 {
		t.Fatalf("expected no send after target changed: %q, sends=%d, err=%v", receipt.Status, provider.sent, err)
	}
}

func hubNotificationFixture(t *testing.T) (*repo.Store, *Service, *fakeProvider, domain.NotificationBot, domain.HubEventNotice) {
	t.Helper()
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	service := New(store)
	target := domain.BotChat{ID: "authorized-chat", Name: "研发群", Type: "group"}
	provider := &fakeProvider{chats: []domain.BotChat{target}}
	service.Provider = provider
	bot := domain.NotificationBot{
		ID: "hub-bot", ProjectID: "platform-project", Name: "Hub reminders", BotID: "test-wecom",
		Enabled: true, Target: &target, SecretConfigured: true,
	}
	if err := store.SaveNotificationBot(bot, "fixture-secret"); err != nil {
		t.Fatal(err)
	}
	event := domain.HubEventNotice{Source: "test-hub", Project: "agent-work", Cursor: 42, Kind: "task_handoff", Status: "review"}
	return store, service, provider, bot, event
}
