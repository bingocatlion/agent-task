package repo

import (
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
		if tx.Statement.Table == (notificationRetryReceipt{}).TableName() {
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
				if !errors.Is(err, ErrNotificationRetryUnknown) {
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
	defer s.DB.Where("delivery_id = ?", delivery.ID).Delete(&notificationRetryReceipt{})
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
	if err := s.DB.Model(&notificationRetryReceipt{}).Where("delivery_id = ?", delivery.ID).Count(&count).Error; err != nil || count != 1 {
		t.Fatalf("receipt count = %d: %v", count, err)
	}
}
