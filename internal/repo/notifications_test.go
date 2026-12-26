package repo

import (
	"agentflow/internal/domain"
	"fmt"
	"gorm.io/gorm"
	"os"
	"sync"
	"testing"
	"time"
)

func notificationFixture(t *testing.T, s *Store, suffix string) (domain.NotificationBot, domain.Run) {
	t.Helper()
	bot := domain.NotificationBot{ID: "bot-" + suffix, ProjectID: "project-" + suffix, Name: "通知 Bot", BotID: "wecom-test", Enabled: true, SecretConfigured: true, Target: &domain.BotChat{ID: "chat-test", Name: "研发群", Type: "group"}}
	if err := s.PutProject(domain.Project{ID: bot.ProjectID, Name: "研发项目"}); err != nil {
		t.Fatal(err)
	}
	// Stores opened with Open (MySQL tests) have no keyring until the
	// process installs one; secrets are sealed, so tests install the test key.
	if s.credentialKeyring() == nil {
		s.SetCredentialKeyring(testCredentialKeyring)
	}
	if err := s.SaveNotificationBot(bot, "ciphertext-not-a-real-secret"); err != nil {
		t.Fatal(err)
	}
	node := domain.WorkflowNode{ID: "agent", Name: "工程师", Type: "agent", Notifications: []domain.NodeNotification{{BotID: bot.ID, Events: []string{"succeeded", "failed", "waiting"}}}}
	run := domain.Run{ID: "run-" + suffix, WorkflowID: "wf-" + suffix, Status: "running", ExecutionContext: domain.TelemetryContext{ProjectID: bot.ProjectID}, WorkflowSnapshot: domain.WorkflowDefinition{ID: "wf-" + suffix, ProjectID: bot.ProjectID, Name: "交付流程", Nodes: []domain.WorkflowNode{node}}, Nodes: map[string]*domain.NodeRun{"agent": {NodeID: "agent", Status: "succeeded", Attempt: 1}}, Events: []domain.RunEvent{{ID: "event-" + suffix, NodeID: "agent", Type: "node.failed", Timestamp: time.Now().UTC()}}}
	return bot, run
}
func TestNotificationOutboxAtomicAndIdempotent(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	bot, run := notificationFixture(t, s, "atomic")
	// An invalid persisted Bot forces enqueue failure, rolling back the run event and header.
	if err = s.DB.Model(&notificationBotRow{}).Where("id = ?", bot.ID).Update("payload", []byte(`not-json`)).Error; err != nil {
		t.Fatal(err)
	}
	if err = s.PutRun(run); err == nil {
		t.Fatal("expected rollback")
	}
	if _, ok := s.RunState(run.ID); ok {
		t.Fatal("run committed despite outbox failure")
	}
	if err = s.SaveNotificationBot(bot, ""); err == nil {
		t.Fatal("corrupt bot should not be silently overwritten")
	}
	if err = s.DB.Where("id = ?", bot.ID).Delete(&notificationBotRow{}).Error; err != nil {
		t.Fatal(err)
	}
	if err = s.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if err = s.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}
	items, err := s.NotificationDeliveries(bot.ProjectID)
	if err != nil || len(items) != 1 {
		t.Fatalf("expected one delivery: %v %+v", err, items)
	}
	// Cross-project references in a snapshot must never enqueue messages.
	other := run
	other.ID = "other-run"
	other.ExecutionContext.ProjectID = "another-project"
	if err = s.PutRun(other); err != nil {
		t.Fatal(err)
	}
	items, _ = s.NotificationDeliveries(bot.ProjectID)
	if len(items) != 1 {
		t.Fatal("cross-project enqueue")
	}
	// A stale lease owner cannot complete a reclaimed job.
	first, err := s.ClaimNotification("owner-1")
	if err != nil || first == nil {
		t.Fatal(err)
	}
	if row, err := s.ClaimNotification("owner-2"); err != nil || row != nil {
		t.Fatalf("concurrent claimant got row: %v", err)
	}
	if err = s.DB.Model(first).Update("lease_until", time.Now().UTC().Add(-time.Minute)).Error; err != nil {
		t.Fatal(err)
	}
	second, err := s.ClaimNotification("owner-2")
	if err != nil || second == nil {
		t.Fatal(err)
	}
	if err = s.FinishNotification(*first, "sent", "", time.Now()); err != nil {
		t.Fatal(err)
	}
	items, _ = s.NotificationDeliveries(bot.ProjectID)
	if items[0].Status != "sending" {
		t.Fatal("stale owner completed job")
	}
	if err = s.FinishNotification(*second, "sent", "", time.Now()); err != nil {
		t.Fatal(err)
	}
	items, _ = s.NotificationDeliveries(bot.ProjectID)
	if items[0].Status != "sent" {
		t.Fatal("current owner could not finish")
	}
}
func TestWorkflowNotificationValidation(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, run := notificationFixture(t, s, "validation")
	w := run.WorkflowSnapshot
	if err = s.PutWorkflow(w); err != nil {
		t.Fatal(err)
	}
	w, _ = s.Workflow(w.ID)
	w.Nodes[0].Notifications[0].Template = "{{secret}}"
	if err = s.PutWorkflow(w); err == nil {
		t.Fatal("unknown template variable accepted")
	}
	w.Nodes[0].Notifications[0].Template = ""
	w.ProjectID = "foreign"
	if err = s.PutWorkflow(w); err == nil {
		t.Fatal("cross-project bot accepted")
	}
	w.ProjectID = run.ExecutionContext.ProjectID
	w.Shared = true
	if err = s.PutWorkflow(w); err == nil {
		t.Fatal("project bot leaked into shared workflow")
	}
}
func TestMySQLNotificationConcurrentClaims(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("local MySQL DSN not set")
	}
	s, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	bot, run := notificationFixture(t, s, fmt.Sprint(time.Now().UnixNano()))
	t.Cleanup(func() {
		_ = s.DeleteNotificationBot(bot.ID)
		_ = s.DB.Where("project_id = ?", bot.ProjectID).Delete(&domain.NotificationDelivery{}).Error
	})
	if err = s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	deliveries, err := s.NotificationDeliveries(bot.ProjectID)
	if err != nil || len(deliveries) != 1 {
		t.Fatalf("expected one fixture delivery, got %d: %v", len(deliveries), err)
	}
	target := deliveries[0].ID
	var unrelated int64
	if err := s.DB.Model(&domain.NotificationDelivery{}).
		Where("id <> ? AND status IN ?", target, []string{"pending", "sending"}).
		Count(&unrelated).Error; err != nil || unrelated != 0 {
		t.Fatalf("notification claim test requires an isolated queue: unrelated=%d err=%v", unrelated, err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	count := 0
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			row, err := s.ClaimNotification(fmt.Sprint(i))
			if err != nil {
				t.Errorf("claim: %v", err)
				return
			}
			if row != nil {
				if row.ID != target {
					t.Errorf("claim consumed a different delivery: %s", row.ID)
					return
				}
				mu.Lock()
				count++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if count != 1 {
		t.Fatalf("got %d claimants", count)
	}
}

// A failed enclosing transaction must roll back outbox insertion even after a valid enqueue.
func TestNotificationEnqueueRollback(t *testing.T) {
	s, _ := OpenTest()
	defer s.Close()
	bot, run := notificationFixture(t, s, "rollback")
	_ = s.DB.Transaction(func(tx *gorm.DB) error {
		if err := s.NotificationsRepo.enqueueRunNotifications(tx, run, run.Events[0], 0); err != nil {
			t.Fatal(err)
		}
		return fmt.Errorf("abort")
	})
	items, _ := s.NotificationDeliveries(bot.ProjectID)
	if len(items) != 0 {
		t.Fatal("outbox escaped transaction")
	}
}

func TestNotificationHumanDecisionEvents(t *testing.T) {
	for _, tc := range []struct{ kind, trigger string }{
		{"agent.turns.declined", "failed"}, {"agent.turns.exhausted", "waiting"}, {"agent.loop.exhausted", "waiting"}, {"node.paused", "waiting"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			s, err := OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()
			bot, run := notificationFixture(t, s, tc.kind)
			run.Events[0].Type = tc.kind
			if err = s.PutRun(run); err != nil {
				t.Fatal(err)
			}
			items, err := s.NotificationDeliveries(bot.ProjectID)
			if err != nil || len(items) != 1 || items[0].EventType != tc.trigger {
				t.Fatalf("event not covered: %v %+v", err, items)
			}
		})
	}
}
func TestDisabledBotDoesNotPreventEditingItsWorkflow(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	bot, run := notificationFixture(t, s, "disabled-flow")
	bot.Enabled = false
	if err = s.SaveNotificationBot(bot, ""); err != nil {
		t.Fatal(err)
	}
	if err = s.PutWorkflow(run.WorkflowSnapshot); err != nil {
		t.Fatal(err)
	}
	if err = s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	items, _ := s.NotificationDeliveries(bot.ProjectID)
	if len(items) != 0 {
		t.Fatal("disabled bot enqueued notification")
	}
}

func TestRunNotificationBindings(t *testing.T) {
	sopBindings := []domain.NotificationBinding{{BotID: "bot-sop", Events: []string{"succeeded", "failed"}, Scope: "run"}}
	run := domain.Run{WorkflowSnapshot: domain.WorkflowDefinition{Notifications: sopBindings, Nodes: []domain.WorkflowNode{{ID: "agent", Type: "agent"}}}}
	sopNode := domain.WorkflowNode{Type: "agent", Notifications: sopBindings}
	nodeFailed := []domain.RunEvent{{NodeID: "agent", Type: "node.failed"}}

	got := runNotificationBindings(run, domain.WorkflowNode{ID: "agent"}, "failed")
	if len(got) != 1 || got[0].BotID != "bot-sop" || got[0].Scope != "node" || fmt.Sprint(got[0].Events) != "[waiting failed]" {
		t.Fatalf("workflow node should use LOOP reminder bindings, got %+v", got)
	}
	if got := runNotificationBindings(run, sopNode, "succeeded"); fmt.Sprint(got) != fmt.Sprint(sopBindings) {
		t.Fatalf("LOOP node on success should keep its own bindings, got %+v", got)
	}
	run.Events = nodeFailed
	if got := runNotificationBindings(run, sopNode, "failed"); fmt.Sprint(got) != fmt.Sprint(sopBindings) {
		t.Fatalf("LOOP node after a node failure should keep its own bindings, got %+v", got)
	}
	run.Events = nil
	got = runNotificationBindings(run, sopNode, "failed")
	if len(got) != 1 || got[0].BotID != "bot-sop" || got[0].Scope != "run" || fmt.Sprint(got[0].Events) != "[failed]" || got[0].WaitingPolicy != "actionable" {
		t.Fatalf("LOOP node failing without node failure should fall back to run-scoped failed reminders, got %+v", got)
	}
	if fmt.Sprint(sopBindings[0].Events) != "[succeeded failed]" {
		t.Fatalf("fallback must not mutate the workflow bindings, got %+v", sopBindings)
	}
}

func TestRunHasNodeFailureEvent(t *testing.T) {
	cases := []struct {
		name   string
		events []domain.RunEvent
		want   bool
	}{
		{"empty", nil, false},
		{"run-level failure", []domain.RunEvent{{Type: "node.failed"}}, false},
		{"node success", []domain.RunEvent{{NodeID: "agent", Type: "node.succeeded"}}, false},
		{"node failure", []domain.RunEvent{{NodeID: "agent", Type: "node.succeeded"}, {NodeID: "agent", Type: "node.failed"}}, true},
		{"declined turns", []domain.RunEvent{{NodeID: "agent", Type: "agent.turns.declined"}}, true},
	}
	for _, tc := range cases {
		if got := runHasNodeFailureEvent(tc.events); got != tc.want {
			t.Errorf("%s: runHasNodeFailureEvent = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestClaimNotificationUsesDatabaseTime(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	base := time.Date(2030, time.January, 2, 3, 4, 5, 0, time.UTC)
	advance := pinDBClock(t, base.UnixMicro())
	item := domain.NotificationDelivery{ID: "db-clock-delivery", Status: "pending", SourceType: domain.NotificationSourceHub,
		CreatedAt: base, NextAttemptAt: base.Add(time.Second)}
	if err := store.CreateNotificationDelivery(item); err != nil {
		t.Fatal(err)
	}
	if claimed, err := store.ClaimNotification("too-early"); err != nil || claimed != nil {
		t.Fatalf("claim before database due time: %v (%v)", claimed, err)
	}
	advance(time.Second.Microseconds())
	first, err := store.ClaimNotification("first")
	if err != nil || first == nil || first.ID != item.ID || first.LeaseUntil == nil ||
		!first.LeaseUntil.Equal(item.NextAttemptAt.Add(notificationClaimDuration)) {
		t.Fatalf("lease did not start at database due time: %v (%v)", first, err)
	}
	advance((notificationClaimDuration - time.Microsecond).Microseconds())
	if claimed, err := store.ClaimNotification("too-early-again"); err != nil || claimed != nil {
		t.Fatalf("claimed a lease before database expiry: %v (%v)", claimed, err)
	}
	advance(1)
	second, err := store.ClaimNotification("second")
	if err != nil || second == nil || second.ID != item.ID || second.Attempts != 2 || second.LeaseToken == first.LeaseToken {
		t.Fatalf("lease not reclaimed at database expiry: %v (%v)", second, err)
	}
}

func TestRunNotificationQueueUsesDatabaseTimeForEnqueueAndRetry(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	now := time.Date(2025, time.January, 2, 3, 4, 5, 789000000, time.UTC)
	advance := pinDBClock(t, now.UnixMicro())
	bot, run := notificationFixture(t, store, "run-due-clock")
	if err := store.RecordBotChatOrigin(domain.BotChatOrigin{
		ConfigID: bot.ID, ProjectID: bot.ProjectID, RunID: run.ID, ConversationID: "source-chat",
		ChatType: "group", ChatID: "source-group",
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
	items, err := store.NotificationDeliveries(bot.ProjectID)
	if err != nil || len(items) != 2 {
		t.Fatalf("expected workflow and chat-origin notifications: %d (%v)", len(items), err)
	}
	for _, item := range items {
		if !item.CreatedAt.Equal(now) || !item.NextAttemptAt.Equal(now) {
			t.Errorf("notification for %q used host time: created %v, due %v, want %v", item.TargetID, item.CreatedAt, item.NextAttemptAt, now)
		}
	}
	first, err := store.ClaimNotification("db-clock-initial")
	if err != nil || first == nil {
		t.Fatalf("notification was not claimable at its database enqueue time: %v", err)
	}
	if err := store.FinishNotification(*first, "failed", "fixture", now); err != nil {
		t.Fatal(err)
	}
	advance(time.Minute.Microseconds())
	if err := store.RetryNotification(first.ProjectID, first.ID); err != nil {
		t.Fatal(err)
	}
	var retry domain.NotificationDelivery
	if err := store.DB.Where("id = ?", first.ID).Take(&retry).Error; err != nil {
		t.Fatal(err)
	}
	if retry.Status != "pending" || !retry.CreatedAt.Equal(now) || !retry.NextAttemptAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("retry did not preserve creation and use the current database time: %+v", retry)
	}
}

func TestImmediateNotificationCreationUsesDatabaseTime(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	now := time.Date(2025, time.January, 3, 3, 4, 5, 789000000, time.UTC)
	pinDBClock(t, now.UnixMicro())

	queued, err := store.CreateImmediateNotificationDelivery(domain.NotificationDelivery{ID: "immediate-queue", Status: "pending"})
	if err != nil || !queued.CreatedAt.Equal(now) || !queued.NextAttemptAt.Equal(now) {
		t.Fatalf("immediate creation did not return the database time: %+v (%v)", queued, err)
	}
	claimed, err := store.ClaimNotification("immediate-worker")
	if err != nil || claimed == nil || claimed.ID != queued.ID {
		t.Fatalf("delivery was not claimable immediately: %+v (%v)", claimed, err)
	}

	trial, err := store.CreateImmediateNotificationDelivery(domain.NotificationDelivery{
		ID: "immediate-trial", Status: "sending", EventType: "test", Attempts: 1, LeaseToken: "trial-worker",
	})
	if err != nil || !trial.CreatedAt.Equal(now) || !trial.NextAttemptAt.Equal(now) ||
		trial.LeaseUntil == nil || !trial.LeaseUntil.Equal(now.Add(notificationClaimDuration)) {
		t.Fatalf("trial did not start its lease on the database clock: %+v (%v)", trial, err)
	}
	saved, err := store.NotificationDelivery(trial.ID)
	if err != nil || saved.LeaseToken != trial.LeaseToken || saved.LeaseUntil == nil || !saved.LeaseUntil.Equal(*trial.LeaseUntil) {
		t.Fatalf("trial lease was not persisted: %+v (%v)", saved, err)
	}
}
