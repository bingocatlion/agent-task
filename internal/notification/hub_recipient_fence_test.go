// SPDX-License-Identifier: GPL-3.0-only
package notification

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func queueHubDingTalkReview(t *testing.T) (*Service, *fakePushChannel, domain.NotificationBot, domain.NotificationDelivery) {
	t.Helper()
	service, provider, bot := pushFixture(t, domain.BotChannelDingTalk)
	bot = verifyTarget(t, service, bot)
	bot.SecretConfigured = true
	if err := service.Store.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	event := domain.HubEventNotice{Source: "test-hub", Project: "agent-work", Cursor: 42, Kind: "task_handoff", Status: "review"}
	queued, err := service.Store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
	if err != nil {
		t.Fatal(err)
	}
	return service, provider, bot, queued
}

func TestHubDingTalkSendIntentRechecksRecipient(t *testing.T) {
	for _, test := range []struct {
		name   string
		revoke func(t *testing.T, store *repo.Store, bot domain.NotificationBot, binding domain.BotUserBinding)
	}{
		{name: "unbound sender", revoke: func(t *testing.T, store *repo.Store, _ domain.NotificationBot, binding domain.BotUserBinding) {
			if err := store.RevokeBotUserBinding(binding.ID, binding.UserID, time.Now().UTC()); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "removed project member", revoke: func(t *testing.T, store *repo.Store, bot domain.NotificationBot, _ domain.BotUserBinding) {
			project, ok := store.Project(bot.ProjectID)
			if !ok {
				t.Fatal("project is missing")
			}
			project.Members = []domain.ProjectMember{}
			if err := store.PutProject(project); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			service, provider, bot, queued := queueHubDingTalkReview(t)
			store := service.Store
			claimed, err := store.ClaimNotification(time.Now().UTC(), "original-worker")
			if err != nil || claimed == nil || claimed.ID != queued.ID {
				t.Fatalf("claim review notification: %v", err)
			}
			binding, err := service.checkDeliveryTarget(bot, *claimed)
			if err != nil {
				t.Fatal(err)
			}
			test.revoke(t, store, bot, binding)
			if _, _, _, err := store.BeginNotificationPush(*claimed); !errors.Is(err, repo.ErrHubNoticeTarget) {
				t.Fatalf("send intent accepted a revoked recipient: %v", err)
			}
			processed, err := service.processPush(t.Context(), claimed, bot, queued.Content, nil)
			stored, loadErr := store.NotificationDelivery(queued.ID)
			if err != nil || !processed || loadErr != nil || stored.Status != "target_unavailable" ||
				stored.SendStartedAtUS != 0 || stored.SendKey != "" || provider.count() != 1 {
				t.Fatalf("revoked recipient settled as %q with %d provider calls: %v %v", stored.Status, provider.count(), err, loadErr)
			}
		})
	}
}

func TestHubDingTalkRecipientLookupFailurePreservesDelivery(t *testing.T) {
	service, provider, _, queued := queueHubDingTalkReview(t)
	store := service.Store
	if err := store.DB.Exec("ALTER TABLE project_members RENAME TO unavailable_project_members").Error; err != nil {
		t.Fatal(err)
	}
	processed, processErr := service.ProcessOne(t.Context())
	if err := store.DB.Exec("ALTER TABLE unavailable_project_members RENAME TO project_members").Error; err != nil {
		t.Fatal(err)
	}
	stored, err := store.NotificationDelivery(queued.ID)
	if !processed || processErr == nil || err != nil || stored.Status != "sending" || stored.LeaseUntil == nil ||
		stored.SendStartedAtUS != 0 || provider.count() != 1 {
		t.Fatalf("membership lookup failure settled as %q with %d provider calls: %v %v", stored.Status, provider.count(), processErr, err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
		Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	drain(t, service)
	stored, err = store.NotificationDelivery(queued.ID)
	if err != nil || stored.Status != "sent" || stored.Attempts != 2 || stored.PlatformMessageID == "" || provider.count() != 2 {
		t.Fatalf("retry after membership recovery settled as %q with %d provider calls: %v", stored.Status, provider.count(), err)
	}
}
