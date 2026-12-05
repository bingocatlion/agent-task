// SPDX-License-Identifier: GPL-3.0-only
package notification

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"gorm.io/gorm"
)

func TestHubNotificationRecoversKnownChannelReceipt(t *testing.T) {
	for _, channel := range []string{domain.BotChannelDingTalk, domain.BotChannelWeCom} {
		for _, timing := range []string{"before commit", "commit response lost"} {
			t.Run(channel+"/"+timing, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var service *Service
				var queued domain.NotificationDelivery
				var sends func() int
				if channel == domain.BotChannelDingTalk {
					var adapter *fakePushChannel
					service, adapter, _, queued = queueHubDingTalkReview(t)
					sends = func() int { return adapter.count() - 1 }
				} else {
					store, svc, provider, bot, event := hubNotificationFixture(t)
					service = svc
					var err error
					queued, err = store.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, event)
					if err != nil {
						t.Fatal(err)
					}
					sends = func() int { return provider.sent }
				}
				var writes int
				inject := func(tx *gorm.DB) {
					values, ok := tx.Statement.Dest.(map[string]any)
					if !ok || tx.Statement.Table != "notification_deliveries" || values["status"] != "sent" {
						return
					}
					writes++
					if writes == 1 {
						cancel()
						_ = tx.AddError(errors.New("test interrupted the receipt write"))
					}
				}
				callbacks := service.Store.DB.Callback().Update()
				var callbackErr error
				if timing == "before commit" {
					callbackErr = callbacks.Before("gorm:begin_transaction").Register("test_hub_receipt_fail", inject)
				} else {
					callbackErr = callbacks.After("gorm:commit_or_rollback_transaction").Register("test_hub_receipt_fail", inject)
				}
				if callbackErr != nil {
					t.Fatal(callbackErr)
				}
				processed, err := service.ProcessOne(ctx)
				stored, readErr := service.Store.NotificationDelivery(queued.ID)
				if !processed || err != nil || readErr != nil || stored.Status != "sent" || stored.SentAt == nil ||
					stored.ReceiptSource != "platform" || stored.Attempts != 1 || writes != 2 || sends() != 1 {
					t.Fatalf("confirmed delivery after interrupted receipt: status=%q writes=%d sends=%d err=%v read=%v",
						stored.Status, writes, sends(), err, readErr)
				}
				if channel == domain.BotChannelDingTalk && (len(stored.SendKey) < 6 || stored.PlatformMessageID != "pm-"+stored.SendKey[:6]) {
					t.Fatal("recovered receipt lost the original platform message ID")
				}
			})
		}
	}
}

func TestHubReceiptMatchesOnlyTheOriginalSendGeneration(t *testing.T) {
	for _, replace := range []bool{false, true} {
		name := "late receipt"
		if replace {
			name = "manual resend"
		}
		t.Run(name, func(t *testing.T) {
			service, provider, _, queued := queueHubDingTalkReview(t)
			store, ctx := service.Store, t.Context()
			first, err := store.ClaimNotification("original-worker")
			if err != nil || first == nil || first.ID != queued.ID {
				t.Fatalf("claim original notice: %v", err)
			}
			original, _, _, err := store.BeginNotificationPush(*first)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			if err := store.FinishNotificationPush(*first, repo.NotificationPushResult{Status: "send_unknown", Next: now}); err != nil {
				t.Fatal(err)
			}
			if replace {
				if err := store.RetryNotification(queued.ProjectID, queued.ID); err != nil {
					t.Fatal(err)
				}
				second, err := store.ClaimNotification("replacement-worker")
				if err != nil || second == nil || second.ID != queued.ID {
					t.Fatalf("claim replacement notice: %v", err)
				}
				replacement, _, _, err := store.BeginNotificationPush(*second)
				if err != nil || replacement.SendKey == original.SendKey || replacement.DeliveryGeneration <= original.DeliveryGeneration {
					t.Fatalf("new send intent did not start a new generation: %v", err)
				}
				if err := store.RecordHubNotificationReceipt(ctx, original, "pm-original", now); !errors.Is(err, repo.ErrHubNoticeReceiptSuperseded) {
					t.Fatalf("receipt for the original send affected its replacement: %v", err)
				}
				stored, err := store.NotificationDelivery(queued.ID)
				if err != nil || stored.Status != "sending" || stored.LeaseToken != second.LeaseToken ||
					stored.SendKey != replacement.SendKey || stored.PlatformMessageID != "" {
					t.Fatalf("superseded receipt changed the current delivery: %q (%v)", stored.Status, err)
				}
			} else {
				if err := store.RecordHubNotificationReceipt(ctx, original, "pm-original", now); err != nil {
					t.Fatal(err)
				}
				if err := store.RecordHubNotificationReceipt(ctx, original, "pm-original", now.Add(time.Minute)); err != nil {
					t.Fatal(err)
				}
				if err := store.RecordHubNotificationReceipt(ctx, original, "pm-other", now); !errors.Is(err, repo.ErrHubNoticeReceiptSuperseded) {
					t.Fatalf("different platform receipt accepted: %v", err)
				}
				stored, err := store.NotificationDelivery(queued.ID)
				if err != nil || stored.Status != "sent" || stored.ReceiptSource != "platform" || stored.PlatformMessageID != "pm-original" ||
					stored.SentAt == nil || !stored.SentAt.Equal(now) {
					t.Fatalf("unexpected reconciled original receipt: %q (%v)", stored.Status, err)
				}
			}
			if provider.count() != 1 {
				t.Fatal("receipt reconciliation called the provider again")
			}
		})
	}
}
