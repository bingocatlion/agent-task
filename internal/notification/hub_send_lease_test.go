// SPDX-License-Identifier: GPL-3.0-only
package notification

import (
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestExpiredHubNotificationClaimCannotStartSending(t *testing.T) {
	for _, channel := range []string{domain.BotChannelDingTalk, domain.BotChannelWeCom} {
		t.Run(channel, func(t *testing.T) {
			var service *Service
			var bot domain.NotificationBot
			var queued domain.NotificationDelivery
			var sends func() int
			var err error
			switch channel {
			case domain.BotChannelDingTalk:
				var provider *fakePushChannel
				service, provider, bot, queued = queueHubDingTalkReview(t)
				sends = func() int { return provider.count() - 1 }
			case domain.BotChannelWeCom:
				store, svc, provider, config, event := hubNotificationFixture(t)
				service, bot = svc, config
				queued, err = store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
				if err != nil {
					t.Fatal(err)
				}
				sends = func() int { return provider.sent }
			}
			store := service.Store
			claim, err := store.ClaimNotification("paused-worker")
			if err != nil || claim == nil || claim.ID != queued.ID {
				t.Fatalf("claim notification: %v", err)
			}
			if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
				Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
				t.Fatal(err)
			}

			var processed bool
			if channel == domain.BotChannelWeCom {
				processed, err = service.processHubWeCom(t.Context(), *claim, bot, queued.Content)
			} else {
				processed, err = service.processPush(t.Context(), claim, bot, queued.Content, nil)
			}
			stored, readErr := store.NotificationDelivery(queued.ID)
			if !processed || !errors.Is(err, repo.ErrHubNoticeLease) || readErr != nil || stored.Status != "sending" || stored.SendStartedAtUS != 0 ||
				stored.SendKey != "" || sends() != 0 {
				t.Fatalf("expired worker started a send: status=%q sends=%d process=%v read=%v", stored.Status, sends(), err, readErr)
			}

			drain(t, service)
			stored, err = store.NotificationDelivery(queued.ID)
			if err != nil || stored.Status != "sent" || stored.Attempts != 2 || stored.ReceiptSource != "platform" || sends() != 1 {
				t.Fatalf("replacement worker did not send the original notice once: status=%q sends=%d err=%v", stored.Status, sends(), err)
			}
		})
	}
}

func TestLiveHubNotificationSendIntentExtendsLease(t *testing.T) {
	service, _, _, queued := queueHubDingTalkReview(t)
	store := service.Store
	claim, err := store.ClaimNotification("active-worker")
	if err != nil || claim == nil || claim.ID != queued.ID {
		t.Fatalf("claim notification: %v", err)
	}
	if err := store.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", queued.ID).
		Update("lease_until", time.Now().UTC().Add(10*time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	started, _, resumed, err := store.BeginNotificationPush(*claim)
	if err != nil || resumed || started.LeaseUntil == nil || started.LeaseUntil.UnixMicro()-started.SendStartedAtUS < int64(time.Minute/time.Microsecond) {
		t.Fatalf("send intent did not reserve provider time: lease=%v resumed=%t err=%v", started.LeaseUntil, resumed, err)
	}
}
