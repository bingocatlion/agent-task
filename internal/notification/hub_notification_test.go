// SPDX-License-Identifier: GPL-3.0-only
package notification

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"gorm.io/gorm"
)

func TestHubEventNotice_TargetSwitchPreservesAnUnconfirmedPush(t *testing.T) {
	service, provider, bot := pushFixture(t, domain.BotChannelFeishu)
	bot = verifyTarget(t, service, bot)
	bot.SecretConfigured = true
	if err := service.Store.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	event := domain.HubEventNotice{Source: "review-hub", Project: "review-project", Cursor: 4, Kind: "task_handoff", Status: "review"}
	if _, err := service.Store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event); err != nil {
		t.Fatal(err)
	}
	provider.results = []botinteraction.SendResult{{Outcome: botinteraction.Unknown, SafeDetail: "response lost"}}
	drain(t, service)
	started, err := service.Store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || started.Status != "pending" || started.SendStartedAtUS == 0 || started.SendKey == "" {
		t.Fatalf("expected a send with an unconfirmed outcome: %q (%v)", started.Status, err)
	}
	trialsAndSends := provider.count()

	next := domain.BotChat{ID: "replacement-member", Type: "single"}
	if _, err := service.Store.SwitchNotificationTarget(bot.ID, next, "migrate"); err != nil {
		t.Fatal(err)
	}
	saved, err := service.Store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || saved.ID != started.ID || saved.Status != "send_unknown" || saved.TargetID != started.TargetID ||
		saved.SendKey != started.SendKey || saved.SendStartedAtUS != started.SendStartedAtUS || saved.DeliveryGeneration != started.DeliveryGeneration {
		t.Fatalf("target switch lost the unconfirmed delivery receipt: %q (%v)", saved.Status, err)
	}
	drain(t, service)
	if provider.count() != trialsAndSends {
		t.Fatal("target switch triggered another external send")
	}
	if err := service.Store.ConfirmNotificationReceived(bot.ProjectID, saved.ID, 42); err != nil {
		t.Fatal(err)
	}
}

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

func TestHubEventNotice_RecoversWhenBotConfigurationReadFails(t *testing.T) {
	// given
	store, service, provider, bot, event := hubNotificationFixture(t)
	queued, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Exec("ALTER TABLE notification_bots RENAME TO unavailable_notification_bots").Error; err != nil {
		t.Fatal(err)
	}

	// when
	processed, processErr := service.ProcessOne(t.Context())
	if err := store.DB.Exec("ALTER TABLE unavailable_notification_bots RENAME TO notification_bots").Error; err != nil {
		t.Fatal(err)
	}

	// then
	stored, err := store.NotificationDelivery(queued.ID)
	if !processed || processErr == nil || err != nil || stored.Status != "sending" || stored.LeaseUntil == nil ||
		stored.SendStartedAtUS != 0 || provider.sent != 0 {
		t.Fatalf("configuration read failure settled the delivery: status=%q, sends=%d, process=%v, read=%v",
			stored.Status, provider.sent, processErr, err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
		Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	drain(t, service)
	stored, err = store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || stored.ID != queued.ID || stored.Status != "sent" || stored.ReceiptSource != "platform" ||
		stored.Attempts != 2 || provider.sent != 1 {
		t.Fatalf("recovery did not send the original delivery once: status=%q, sends=%d, read=%v", stored.Status, provider.sent, err)
	}
}

func TestHubEventNotice_RetainsClaimWhenBotRecheckFails(t *testing.T) {
	// given
	store, service, provider, bot, event := hubNotificationFixture(t)
	queued, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	readFailure := errors.New("temporary configuration query failure")
	checkedSessions := false
	if err := store.DB.Callback().Update().After("gorm:update").Register("test_hub_notice_mark_session_check", func(tx *gorm.DB) {
		if tx.Statement.Table == "notification_bots" && tx.Error == nil {
			checkedSessions = true
		}
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Callback().Query().Before("gorm:query").Register("test_hub_notice_recheck_fault", func(tx *gorm.DB) {
		if tx.Statement.Table == "notification_bots" && checkedSessions {
			_ = tx.AddError(readFailure)
		}
	}); err != nil {
		t.Fatal(err)
	}

	// when
	processed, processErr := service.ProcessOne(t.Context())

	// then
	stored, err := store.NotificationDelivery(queued.ID)
	if !processed || !errors.Is(processErr, readFailure) || err != nil || stored.Status != "sending" ||
		stored.LeaseUntil == nil || stored.SendStartedAtUS != 0 || provider.sent != 0 {
		t.Fatalf("configuration recheck settled the delivery: status=%q, sends=%d, process=%v, read=%v",
			stored.Status, provider.sent, processErr, err)
	}
}

func TestHubEventNotice_RecoversDingTalkDeliveryWhenBindingReadFails(t *testing.T) {
	// given
	service, provider, bot := pushFixture(t, domain.BotChannelDingTalk)
	bot = verifyTarget(t, service, bot)
	store := service.Store
	bot.SecretConfigured = true
	if err := store.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	event := domain.HubEventNotice{Source: "test-hub", Project: "agent-work", Cursor: 42, Kind: "task_handoff", Status: "review"}
	queued, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	trialSends := provider.count()
	if err := store.DB.Exec("ALTER TABLE bot_user_bindings RENAME TO unavailable_bot_user_bindings").Error; err != nil {
		t.Fatal(err)
	}

	// when
	processed, processErr := service.ProcessOne(t.Context())
	if err := store.DB.Exec("ALTER TABLE unavailable_bot_user_bindings RENAME TO bot_user_bindings").Error; err != nil {
		t.Fatal(err)
	}

	// then
	stored, err := store.NotificationDelivery(queued.ID)
	if !processed || processErr == nil || err != nil || stored.Status != "sending" || stored.LeaseUntil == nil ||
		stored.SendStartedAtUS != 0 || provider.count() != trialSends {
		t.Fatalf("binding read failure settled the delivery: status=%q, sends=%d, process=%v, read=%v",
			stored.Status, provider.count()-trialSends, processErr, err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
		Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	drain(t, service)
	stored, err = store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || stored.ID != queued.ID || stored.Status != "sent" || stored.PlatformMessageID == "" ||
		stored.ReceiptSource != "platform" || stored.Attempts != 2 || provider.count() != trialSends+1 {
		t.Fatalf("recovery did not send the original delivery once: status=%q, sends=%d, read=%v",
			stored.Status, provider.count()-trialSends, err)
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

func TestHubEventNotice_CannotBeginSendingAfterTargetSwitch(t *testing.T) {
	store, _, _, bot, event := hubNotificationFixture(t)
	queued, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimNotification(time.Now().UTC().Add(time.Second), "recipient-switch-worker")
	if err != nil || claimed == nil || claimed.ID != queued.ID {
		t.Fatalf("claim did not return the queued notice: %v", err)
	}
	bot.Target = &domain.BotChat{ID: "new-group", Type: "group"}
	if err := store.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := store.BeginNotificationPush(*claimed); !errors.Is(err, repo.ErrHubNoticeTarget) {
		t.Fatalf("an old worker began sending after the target switch: %v", err)
	}
	stored, err := store.NotificationDelivery(queued.ID)
	if err != nil || stored.SendStartedAtUS != 0 || stored.SendKey != "" {
		t.Fatalf("the revoked target left a send intent: %v", err)
	}
}

func TestHubEventNotice_ExpiredLeaseKeepsAnUnconfirmedReceipt(t *testing.T) {
	store, service, provider, bot, event := hubNotificationFixture(t)
	queued, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimNotification(time.Now().UTC().Add(time.Second), "interrupted-old-worker")
	if err != nil || claimed == nil {
		t.Fatalf("claim failed: %v", err)
	}
	started, _, _, err := store.BeginNotificationPush(*claimed)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).Updates(map[string]any{
		"created_at": time.Now().UTC().Add(-25 * time.Hour), "lease_until": time.Now().UTC().Add(-time.Second),
	}).Error; err != nil {
		t.Fatal(err)
	}
	drain(t, service)
	saved, err := store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil || saved.Status != "send_unknown" || saved.SendKey != started.SendKey || provider.sent != 0 {
		t.Fatalf("expiry lost the unconfirmed send: %q (%v)", saved.Status, err)
	}
	if err := store.ConfirmNotificationReceived(bot.ProjectID, saved.ID, 42); err != nil {
		t.Fatal(err)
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
