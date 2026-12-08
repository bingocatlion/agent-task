package repo

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"gorm.io/gorm"
)

func retryReceiptFixture(t *testing.T, s *Store) domain.NotificationDelivery {
	t.Helper()
	now := time.Now().UTC()
	delivery := domain.NotificationDelivery{ID: randomHex(16), ProjectID: "retry-receipt", BotID: "retry-bot",
		Status: "failed", CreatedAt: now, NextAttemptAt: now}
	if err := s.CreateNotificationDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	return delivery
}

func TestNotificationRetryReceiptRollsBackQueueUpdate(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	delivery := retryReceiptFixture(t, s)
	blocked := errors.New("refuse retry receipt insert")
	if err := s.DB.Callback().Create().Before("gorm:create").Register("reject-retry-receipt", func(tx *gorm.DB) {
		if tx.Statement.Table == (notificationDeliveryReceipt{}).TableName() {
			_ = tx.AddError(blocked)
		}
	}); err != nil {
		t.Fatal(err)
	}
	err = s.RetryNotificationWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, "retry-once", 0)
	if !errors.Is(err, blocked) {
		t.Fatalf("retry error = %v, want receipt insert failure", err)
	}
	if got, err := s.NotificationDelivery(delivery.ID); err != nil || got.Status != "failed" || got.DeliveryGeneration != 0 {
		t.Fatalf("failed transaction changed delivery: %s generation %d: %v", got.Status, got.DeliveryGeneration, err)
	}
	if err := s.DB.Callback().Create().Remove("reject-retry-receipt"); err != nil {
		t.Fatal(err)
	}
	if err := s.RetryNotificationWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, "retry-once", 0); err != nil {
		t.Fatal(err)
	}
}

func TestNotificationRetryReconcilesCommitReply(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	db, err := s.DB.DB()
	if err != nil {
		t.Fatal(err)
	}
	for _, outcome := range []string{"committed", "rolled_back"} {
		t.Run(outcome, func(t *testing.T) {
			delivery := retryReceiptFixture(t, s)
			pool := &commitReplyFaultPool{DB: db, committed: outcome == "committed", inject: true, matches: func(query string) bool {
				return strings.HasPrefix(query, "UPDATE") && strings.Contains(query, "notification_deliveries")
			}}
			statementPool, configPool := s.DB.Statement.ConnPool, s.DB.Config.ConnPool
			s.DB.Statement.ConnPool, s.DB.Config.ConnPool = pool, pool
			defer func() { s.DB.Statement.ConnPool, s.DB.Config.ConnPool = statementPool, configPool }()
			err := s.RetryNotificationWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, delivery.ID, 0)
			if pool.inject {
				t.Fatal("commit fault did not fire")
			}
			if pool.committed {
				if err != nil {
					t.Fatalf("committed retry did not recover its receipt: %v", err)
				}
			} else {
				if !errors.Is(err, ErrNotificationActionUnknown) {
					t.Fatalf("unconfirmed retry = %v, want commit unknown", err)
				}
				if got, readErr := s.NotificationDelivery(delivery.ID); readErr != nil || got.DeliveryGeneration != 0 {
					t.Fatalf("rolled-back generation = %d: %v", got.DeliveryGeneration, readErr)
				}
			}
			if err := s.RetryNotificationWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, delivery.ID, 0); err != nil {
				t.Fatal(err)
			}
			if got, err := s.NotificationDelivery(delivery.ID); err != nil || got.DeliveryGeneration != 1 {
				t.Fatalf("recovered generation = %d: %v", got.DeliveryGeneration, err)
			}
		})
	}
}

func TestHubNoticeQueueReconcilesCommitReply(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	bot := domain.NotificationBot{ID: "hub-commit-bot", ProjectID: "hub-commit-project", BotID: "hub-commit-fixture",
		Enabled: true, SecretConfigured: true, Target: &domain.BotChat{ID: "fixture-recipient", Type: "group"}}
	if err := s.SaveNotificationBot(bot, "fixture-secret"); err != nil {
		t.Fatal(err)
	}
	db, err := s.DB.DB()
	if err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		name      string
		committed bool
		cancel    bool
	}{
		{"committed", true, false},
		{"rolled back", false, false},
		{"canceled after commit", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			attemptCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			notice := domain.HubEventNotice{Source: "fixture-hub", Project: "demo", Cursor: int64(i + 1), Kind: "task_handoff", Status: "review"}
			pool := &commitReplyFaultPool{DB: db, committed: tc.committed, inject: true, matches: func(query string) bool {
				return strings.HasPrefix(query, "INSERT") && strings.Contains(query, "notification_deliveries")
			}}
			if tc.cancel {
				pool.afterFault = cancel
			}
			statementPool, configPool := s.DB.Statement.ConnPool, s.DB.Config.ConnPool
			s.DB.Statement.ConnPool, s.DB.Config.ConnPool = pool, pool
			t.Cleanup(func() { s.DB.Statement.ConnPool, s.DB.Config.ConnPool = statementPool, configPool })

			first, err := s.QueueHubEventNotice(attemptCtx, bot.ProjectID, bot.ID, notice)
			if pool.inject {
				t.Fatalf("commit fault did not fire: %v", err)
			}
			if tc.committed && !tc.cancel {
				if err != nil || first.Status != "pending" || first.ID == "" {
					t.Fatalf("committed event did not recover its delivery: %+v (%v)", first, err)
				}
			} else if !errors.Is(err, ErrNotificationActionUnknown) || first.ID != "" {
				t.Fatalf("unconfirmed event returned a delivery: %+v (%v)", first, err)
			}

			stored, err := s.HubEventNoticeReceipt(ctx, bot.ProjectID, bot.ID, notice)
			if tc.committed {
				if err != nil || stored.ID == "" || (!tc.cancel && first.ID != stored.ID) {
					t.Fatalf("committed event has no matching durable receipt: %+v (%v)", stored, err)
				}
			} else if !errors.Is(err, gorm.ErrRecordNotFound) {
				t.Fatalf("rolled-back notification left a receipt: %v", err)
			}

			retry, err := s.QueueHubEventNotice(ctx, bot.ProjectID, bot.ID, notice)
			if err != nil || retry.Status != "pending" || (tc.committed && retry.ID != stored.ID) {
				t.Fatalf("retry did not return the original delivery: %+v (%v)", retry, err)
			}
			changed := notice
			changed.Kind, changed.Status = "lease_expired", "todo"
			if _, err := s.QueueHubEventNotice(ctx, bot.ProjectID, bot.ID, changed); !errors.Is(err, ErrHubNoticeConflict) {
				t.Fatalf("same cursor with a different notification = %v, want conflict", err)
			}
			var count int64
			if err := s.DB.Model(&domain.NotificationDelivery{}).Where("project_id = ? AND bot_id = ?", bot.ProjectID, bot.ID).Count(&count).Error; err != nil || count != int64(i+1) {
				t.Fatalf("outbox deliveries = %d, want %d: %v", count, i+1, err)
			}
		})
	}
}

func TestNotificationOriginalRetryReceiptSurvivesActionSchemaUpgrade(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	delivery := retryReceiptFixture(t, s)
	if err := s.RetryNotificationWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, "original-retry", 0); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.Exec("ALTER TABLE notification_retry_receipts DROP COLUMN action").Error; err != nil {
		t.Fatal(err)
	}
	if err := autoMigrateIncremental(s.DB); err != nil {
		t.Fatal(err)
	}
	if err := s.RetryNotificationWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, "original-retry", 0); err != nil {
		t.Fatalf("prior receipt did not replay after startup migration: %v", err)
	}
	if err := s.ConfirmNotificationReceivedWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, "original-retry", 0); !errors.Is(err, ErrNotificationActionConflict) {
		t.Fatalf("old retry key matched confirmation: %v", err)
	}
}

func TestMySQLNotificationRetryReceiptSerializes(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("local MySQL DSN not set")
	}
	s, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	delivery := retryReceiptFixture(t, s)
	defer s.DB.Where("id = ?", delivery.ID).Delete(&domain.NotificationDelivery{})
	defer s.DB.Where("delivery_id = ?", delivery.ID).Delete(&notificationDeliveryReceipt{})
	other, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, store := range []*Store{s, other} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if err := store.RetryNotificationWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, delivery.ID, 0); err != nil {
				t.Errorf("concurrent retry: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	if got, err := other.NotificationDelivery(delivery.ID); err != nil || got.Status != "pending" || got.DeliveryGeneration != 1 {
		t.Fatalf("retry state: %s generation %d: %v", got.Status, got.DeliveryGeneration, err)
	}
	var count int64
	if err := s.DB.Model(&notificationDeliveryReceipt{}).Where("delivery_id = ?", delivery.ID).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("receipt count = %d: %v", count, err)
	}
	if err := s.DB.Model(&delivery).Update("status", "send_unknown").Error; err != nil {
		t.Fatal(err)
	}
	if err := other.ConfirmNotificationReceivedWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, "stale-"+delivery.ID, 0); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("stale confirmation = %v, want generation conflict", err)
	}
	for _, store := range []*Store{s, other} {
		if err := store.ConfirmNotificationReceivedWithReceipt(t.Context(), delivery.ProjectID, delivery.ID, 1, "confirm-"+delivery.ID, 1); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := other.NotificationDelivery(delivery.ID); err != nil || got.Status != "sent" ||
		got.DeliveryGeneration != 1 || got.ConfirmedBy != 1 || got.ReceiptSource != "manual" || got.ConfirmedAt == nil {
		t.Fatalf("confirmed state: %s generation %d, actor %d: %v", got.Status, got.DeliveryGeneration, got.ConfirmedBy, err)
	}
	if err := s.DB.Model(&notificationDeliveryReceipt{}).Where("delivery_id = ?", delivery.ID).Count(&count).Error; err != nil || count != 2 {
		t.Fatalf("delivery action receipts = %d: %v", count, err)
	}
}
