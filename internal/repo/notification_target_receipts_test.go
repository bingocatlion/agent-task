package repo

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestMySQLNotificationTargetReceipt(t *testing.T) {
	s := openBotMySQL(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	id := fmt.Sprintf("bot-target-receipt-%d", time.Now().UnixNano())
	bot := domain.NotificationBot{ID: id, ProjectID: "receipt-fixture", BotID: id, Name: "original", Enabled: true}
	if err := s.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.DeleteNotificationBot(id); err != nil {
			t.Error(err)
		}
	})
	bot, err := s.NotificationBot(id)
	if err != nil {
		t.Fatal(err)
	}
	bot.Target = &domain.BotChat{ID: "fixture-group", Name: "旧项目群", Type: "group"}
	request := PushTrialRequest{ActorID: 7, RequestID: "fixture-target"}
	const digest = "fixture-fingerprint"

	type result struct {
		bot domain.NotificationBot
		err error
	}
	results := make(chan result, 2)
	ready := make(chan struct{})
	for range 2 {
		go func() {
			<-ready
			first, err := s.SaveNotificationTargetWithReceipt(ctx, bot, bot.ConfigVersion, nil, request, digest)
			results <- result{bot: first, err: err}
		}()
	}
	close(ready)
	first, duplicate := <-results, <-results
	if first.err != nil || duplicate.err != nil || first.bot.ConfigVersion != bot.ConfigVersion+1 ||
		string(mustJSON(first.bot)) != string(mustJSON(duplicate.bot)) {
		t.Fatalf("concurrent saves: %+v, %+v", first, duplicate)
	}
	newer := first.bot
	newer.Name = "later"
	if err := s.SaveNotificationBot(newer, ""); err != nil {
		t.Fatal(err)
	}

	lock := s.DB.WithContext(ctx).Begin()
	if lock.Error != nil {
		t.Fatal(lock.Error)
	}
	defer lock.Rollback()
	var row notificationBotRow
	if err := s.locking(lock).Take(&row, "id = ?", id).Error; err != nil {
		t.Fatal(err)
	}
	readCtx, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	replayed, found, err := s.NotificationTargetReceipt(readCtx, newer, request, digest)
	if err != nil || !found || string(mustJSON(first.bot)) != string(mustJSON(replayed)) || row.ConfigVersion != first.bot.ConfigVersion+1 {
		t.Fatalf("replay under config lock: version %d, replay %+v, found %v, %v", row.ConfigVersion, replayed, found, err)
	}
	if _, _, err := s.NotificationTargetReceipt(readCtx, newer, request, "changed"); !errors.Is(err, ErrNotificationActionConflict) {
		t.Fatalf("same key with different input: %v", err)
	}
}
