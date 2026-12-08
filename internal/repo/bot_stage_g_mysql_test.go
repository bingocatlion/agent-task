package repo

import (
	"agentflow/internal/domain"
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"
)

func TestMySQLHubNoticeReplayReadsCommittedReceiptWhileBotConfigIsLocked(t *testing.T) {
	// given
	s := openBotMySQL(t)
	ctx := t.Context()
	suffix := fmt.Sprint(time.Now().UnixNano())
	bot := domain.NotificationBot{ID: "relay-" + suffix, ProjectID: "project-" + suffix,
		BotID: "fixture-" + suffix, Enabled: true, SecretConfigured: true, Target: &domain.BotChat{ID: "fixture-recipient", Type: "group"}}
	if err := s.SaveNotificationBot(bot, "fixture-secret"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.DeleteNotificationBot(bot.ID); err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			t.Error(err)
		}
	})
	event := domain.HubEventNotice{Source: "fixture-hub", Project: "demo", Cursor: 1, Kind: "task_handoff", Status: "review"}
	if _, err := s.QueueHubEventNotice(ctx, bot.ProjectID, bot.ID, event); err != nil {
		t.Fatal(err)
	}
	initial, err := s.HubEventNoticeReceipt(ctx, bot.ProjectID, bot.ID, event)
	if err != nil || initial.Status != "pending" {
		t.Fatalf("queue original review notification: %q (%v)", initial.Status, err)
	}
	lock := s.DB.WithContext(ctx).Begin()
	if lock.Error != nil {
		t.Fatal(lock.Error)
	}
	defer func() { _ = lock.Rollback().Error }()
	var row notificationBotRow
	if err := s.locking(lock).Take(&row, "id = ?", bot.ID).Error; err != nil {
		t.Fatal(err)
	}

	// when the relay retries its accepted event and tries different data for the same key
	limited, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	replay, err := s.QueueHubEventNotice(limited, bot.ProjectID, bot.ID, event)
	if err != nil || replay.ID != initial.ID || replay.Status != initial.Status || !replay.CreatedAt.Equal(initial.CreatedAt) {
		t.Fatalf("accepted event replay under bot row lock: %q (%v)", replay.Status, err)
	}
	changed := event
	changed.Kind, changed.Status = "lease_expired", "todo"
	if _, err := s.QueueHubEventNotice(limited, bot.ProjectID, bot.ID, changed); !errors.Is(err, ErrHubNoticeConflict) {
		t.Fatalf("changed event was not rejected: %v", err)
	}

	// then an unseen event still requires the bot lock to select its recipient
	newEvent := event
	newEvent.Cursor++
	if _, err := s.QueueHubEventNotice(limited, bot.ProjectID, bot.ID, newEvent); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("new event bypassed the bot row lock: %v", err)
	}
	if err := lock.Rollback().Error; err != nil {
		t.Fatal(err)
	}
	items, err := s.NotificationDeliveries(bot.ProjectID)
	if err != nil || len(items) != 1 || items[0].ID != initial.ID {
		t.Fatalf("expected exactly the original queued delivery: %d (%v)", len(items), err)
	}
	if err := s.DeleteNotificationBot(bot.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.QueueHubEventNotice(ctx, bot.ProjectID, bot.ID, event); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Fatalf("old receipt bypassed the deleted bot check: %v", err)
	}
}

func TestMySQLPushTrialReservation(t *testing.T) {
	s := openBotMySQL(t)
	bot := domain.NotificationBot{ID: "claim-trial-" + randomHex(12), ProjectID: "push-trial", ConfigVersion: 1}
	binding := domain.BotUserBinding{ID: "trial-binding", UserID: 42, UpdatedAt: time.Now().UTC()}
	request := PushTrialRequest{RequestID: "same-trial", Action: "test", ActorID: 42}
	type claim struct {
		id      string
		created bool
		err     error
	}
	start := make(chan struct{})
	claims := make(chan claim, 2)
	for _, lease := range []string{"first", "second"} {
		go func() {
			<-start
			row, created, err := s.ReservePushTrial(t.Context(), domain.NotificationDelivery{
				BotID: bot.ID, ProjectID: bot.ProjectID, EventType: "test", TargetID: "member",
				Status: "sending", LeaseToken: lease,
			}, bot, binding, request)
			claims <- claim{id: row.ID, created: created, err: err}
		}()
	}
	close(start)
	a, b := <-claims, <-claims
	if a.err != nil || b.err != nil || a.id == "" || a.id != b.id || a.created == b.created {
		t.Fatalf("concurrent trial reservations: %+v, %+v", a, b)
	}
	if err := s.DB.Delete(&domain.NotificationDelivery{}, "id = ?", a.id).Error; err != nil {
		t.Fatal(err)
	}
}

func TestMySQLWeComTrialReceipt(t *testing.T) {
	s := openBotMySQL(t)
	bot := domain.NotificationBot{ID: "wecom-trial-" + randomHex(12), ProjectID: "wecom-project",
		BotID: "wecom-app", Channel: domain.BotChannelWeCom, Enabled: true,
		Target: &domain.BotChat{ID: "wecom-target", Type: "group", Name: "fixture target"}}
	var err error
	bot, err = s.SaveNotificationBotChecked(bot, "fixture-secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	input := domain.NotificationDelivery{BotID: bot.ID, ProjectID: bot.ProjectID, EventType: "test",
		TargetID: bot.Target.ID, TargetType: bot.Target.Type, Status: "sending", LeaseToken: "trial-lease"}
	request := PushTrialRequest{RequestID: "wecom-once", Action: "test", ActorID: 42}
	item, owned, err := s.ReservePushTrial(t.Context(), input, bot, domain.BotUserBinding{}, request)
	if err != nil || !owned {
		t.Fatalf("reserve WeCom trial: %t %v", owned, err)
	}
	if _, _, _, err := s.BeginWeComTrial(item, bot.ConfigVersion+1); !errors.Is(err, ErrHubNoticeTarget) {
		t.Fatalf("wrong bot version: %v", err)
	}
	intent, _, resumed, err := s.BeginWeComTrial(item, bot.ConfigVersion)
	if err != nil || resumed || intent.SendStartedAtUS == 0 {
		t.Fatalf("WeCom send intent: %t %d %v", resumed, intent.SendStartedAtUS, err)
	}
	if _, err := s.FinishPushTrial(t.Context(), intent, "sent", PushTrialReceipt{Outcome: "delivered", Target: bot.Target}); err != nil {
		t.Fatal(err)
	}
	input.LeaseToken = "replay-lease"
	replay, owned, err := s.ReservePushTrial(t.Context(), input, bot, domain.BotUserBinding{}, request)
	if err != nil || owned || replay.ID != item.ID || replay.Status != "sent" || replay.SentAt == nil || replay.TrialReceipt == "" {
		t.Fatalf("replay WeCom trial: %t %q %v", owned, replay.Status, err)
	}
}

func TestMySQLPushTrialSettlement(t *testing.T) {
	s := openBotMySQL(t)
	suffix := fmt.Sprint(time.Now().UnixNano())
	bot := domain.NotificationBot{ID: "trial-bot-" + suffix, ProjectID: "trial-project-" + suffix, OwnerID: 42,
		Channel: domain.BotChannelDingTalk, BotID: "trial-app-" + suffix, Enabled: true,
		TenantKey: "fixture-tenant", TenantState: domain.BotTenantLocked}
	if err := s.PutUser(domain.User{ID: bot.OwnerID, LoginName: "trial-owner"}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutProject(domain.Project{ID: bot.ProjectID, OwnerID: bot.OwnerID}); err != nil {
		t.Fatal(err)
	}
	var err error
	bot, err = s.SaveNotificationBotChecked(bot, "fixture-secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	link, err := s.NewBotBindingChallenge(bot, "staff", now, true)
	if err != nil {
		t.Fatal(err)
	}
	code, err := s.ClaimBotBindingChallenge(link, bot.OwnerID, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.ConfirmBotUserBinding(bot, "staff", code, now); err != nil {
		t.Fatal(err)
	}
	trialBinding, err := s.BotPushTarget(bot, "staff")
	if err != nil {
		t.Fatal(err)
	}
	trial, err := s.CreateImmediateNotificationDelivery(domain.NotificationDelivery{
		ID: "trial-" + suffix, ProjectID: bot.ProjectID, BotID: bot.ID, EventType: "test",
		TargetID: "staff", TargetType: "single", Status: "sending", LeaseToken: "current-trial-lease",
	})
	if err != nil {
		t.Fatal(err)
	}
	stale := bot
	stale.ConfigVersion++
	if _, _, _, err := s.BeginBoundPushTrial(t.Context(), trial, stale, trialBinding); !errors.Is(err, ErrNotificationTargetUnverified) {
		t.Fatalf("wrong trial config version = %v", err)
	}
	if row, err := s.NotificationDelivery(trial.ID); err != nil || row.SendStartedAtUS != 0 || row.SendKey != "" {
		t.Fatalf("stale trial committed an intent: %+v, %v", row, err)
	}
	trial, _, _, err = s.BeginBoundPushTrial(t.Context(), trial, bot, trialBinding)
	if err != nil {
		t.Fatal(err)
	}
	wrongLease := trial
	wrongLease.LeaseToken = "old-trial-lease"
	if _, err := s.RecordVerifiedPushTrial(t.Context(), wrongLease, bot, trialBinding, "trial-result"); !errors.Is(err, ErrNotificationTrialSuperseded) {
		t.Fatalf("obsolete trial lease = %v", err)
	}
	if _, err := s.RecordVerifiedPushTrial(t.Context(), trial, bot, trialBinding, "trial-result"); err != nil {
		t.Fatal(err)
	}
	settled, err := s.NotificationDelivery(trial.ID)
	if err != nil || settled.Status != "sent" || settled.PlatformMessageID != "trial-result" || settled.SentAt == nil {
		t.Fatalf("trial delivery = %s, %s, %v, error %v", settled.Status, settled.PlatformMessageID, settled.SentAt, err)
	}
	verified, err := s.BotPushTarget(bot, "staff")
	if err != nil || verified.TargetVerifiedAt == nil || !verified.TargetVerifiedAt.Equal(*settled.SentAt) {
		t.Fatalf("trial verification %v does not match the delivery %v: %v", verified.TargetVerifiedAt, settled.SentAt, err)
	}

}

// Stage G statements on a real MySQL/MariaDB: push targets and their
// verification, two-phase notification pushes, target switching, the
// expired-reply push resend and pending draft confirmation under
// concurrency. Run with AGENTFLOW_TEST_MYSQL_DSN.
func TestMySQLStageGPushAndDrafts(t *testing.T) {
	dsn := os.Getenv("AGENTFLOW_BOT_TEST_MYSQL_DSN")
	if dsn == "" {
		dsn = os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
	}
	if dsn == "" {
		t.Skip("MySQL required")
	}
	s, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.SetCredentialKeyring(testCredentialKeyring)
	suffix := fmt.Sprint(time.Now().UnixNano())
	bot := domain.NotificationBot{ID: "g-" + suffix, Channel: domain.BotChannelDingTalk, BotID: "ding-" + suffix, ProjectID: "p-" + suffix, OwnerID: 1, Enabled: true, InteractionEnabled: true, TenantKey: "corp", TenantState: domain.BotTenantLocked}
	if err := s.PutUser(domain.User{ID: 1, LoginName: "owner"}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutUser(domain.User{ID: 2, LoginName: "review-recipient"}); err != nil {
		t.Fatal(err)
	}
	if err := s.PutProject(domain.Project{ID: bot.ProjectID, OwnerID: 1, Members: []domain.ProjectMember{{UserID: 2, Role: "member"}}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SaveNotificationBotChecked(bot, "secret", nil); err != nil {
		t.Fatal(err)
	}
	bot, _ = s.NotificationBot(bot.ID)
	now := time.Now().UTC()
	bindTarget := func(sender string, userID int64) {
		t.Helper()
		token, err := s.NewBotBindingChallenge(bot, sender, now, true)
		if err != nil {
			t.Fatal(err)
		}
		code, err := s.ClaimBotBindingChallenge(token, userID, now)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.ConfirmBotUserBinding(bot, sender, code, now); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkBotPushTargetVerified(bot, sender, userID, now); err != nil {
			t.Fatal(err)
		}
	}
	bindTarget("staff", 1)
	if err := s.MarkBotPushTargetVerified(bot, "staff", 2, now); !errors.Is(err, ErrNotificationTargetUnverified) {
		t.Fatalf("wrong user verified: %v", err)
	}
	targets, err := s.BotPushTargets(bot)
	if err != nil || len(targets) != 1 || targets[0].VerifiedAt == nil {
		t.Fatalf("targets = %+v %v", targets, err)
	}

	// Two-phase push with database time.
	d := domain.NotificationDelivery{ID: "gd-" + suffix, ProjectID: bot.ProjectID, BotID: bot.ID, EventType: "failed", TargetID: "staff", Content: "x", Status: "pending", CreatedAt: now, NextAttemptAt: now.Add(-time.Second)}
	if err := s.CreateNotificationDelivery(d); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", d.ID).Updates(map[string]any{"status": "sending", "lease_token": "lt"}).Error; err != nil {
		t.Fatal(err)
	}
	d.Status, d.LeaseToken = "sending", "lt"
	begun, elapsed, resumed, err := s.BeginNotificationPush(d)
	if err != nil || resumed || begun.SendKey == "" || begun.SendStartedAtUS == 0 || elapsed != 0 {
		t.Fatalf("begin = %+v %d %v %v", begun, elapsed, resumed, err)
	}
	if again, _, resumed, _ := s.BeginNotificationPush(d); !resumed || again.SendKey != begun.SendKey {
		t.Fatalf("second begin = %+v %v", again, resumed)
	}
	if err := s.FinishNotificationPush(d, NotificationPushResult{Status: "send_unknown", Detail: "未知", Next: now}); err != nil {
		t.Fatal(err)
	}
	if err := s.ConfirmNotificationReceived(bot.ProjectID, d.ID, 1); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.NotificationDelivery(d.ID); got.Status != "sent" || got.ReceiptSource != "manual" {
		t.Fatalf("confirmed = %+v", got)
	}
	q := domain.NotificationDelivery{ID: "gq-" + suffix, ProjectID: bot.ProjectID, BotID: bot.ID, EventType: "failed", TargetID: "staff", Content: "x", Status: "pending", CreatedAt: now, NextAttemptAt: now.Add(time.Hour)}
	s.CreateNotificationDelivery(q)
	if n, err := s.SwitchNotificationTarget(bot.ID, domain.BotChat{ID: "other", Name: "o", Type: "single"}, "migrate"); err != nil || n != 1 {
		t.Fatalf("migrate = %d %v", n, err)
	}
	if got, _ := s.NotificationDelivery(q.ID); got.TargetID != "other" || got.DeliveryGeneration != 1 {
		t.Fatalf("migrated = %+v", got)
	}
	bot.Target = &domain.BotChat{ID: "other", Name: "o", Type: "single"}
	bot.SecretConfigured = true
	bot, err = s.SaveNotificationBotChecked(bot, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	startedEvent := domain.HubEventNotice{Source: "mysql-hub", Project: bot.ProjectID, Cursor: 1, Kind: "task_handoff", Status: "review"}
	startedNotice, err := s.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, startedEvent)
	if err != nil {
		t.Fatal(err)
	}
	claim, err := s.ClaimNotification("mysql-target-change")
	if err != nil || claim == nil || claim.ID != startedNotice.ID {
		t.Fatalf("claim for the Hub notice failed: %v", err)
	}
	if _, _, _, err := s.BeginNotificationPush(*claim); !errors.Is(err, ErrHubNoticeTarget) {
		t.Fatalf("Hub send intent accepted an unbound sender: %v", err)
	}
	if got, err := s.NotificationDelivery(claim.ID); err != nil || got.SendStartedAtUS != 0 || got.SendKey != "" {
		t.Fatalf("rejected intent changed the delivery: %v", err)
	}
	bindTarget("other", 2)
	if err := s.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", claim.ID).
		Update("lease_until", time.Now().UTC().Add(-time.Second)).Error; err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.BeginNotificationPush(*claim); !errors.Is(err, ErrHubNoticeLease) {
		t.Fatalf("an expired worker recorded Hub send intent: %v", err)
	}
	claim, err = s.ClaimNotification("mysql-notification-takeover")
	if err != nil || claim == nil || claim.ID != startedNotice.ID || claim.Attempts != 2 {
		t.Fatalf("replacement worker did not claim the same Hub notice: %v", err)
	}
	startedHub, _, _, err := s.BeginNotificationPush(*claim)
	if err != nil {
		t.Fatal(err)
	}
	project, ok := s.Project(bot.ProjectID)
	if !ok {
		t.Fatal("project is missing")
	}
	project.Members = []domain.ProjectMember{}
	if err := s.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := s.BeginNotificationPush(*claim); !errors.Is(err, ErrHubNoticeTarget) {
		t.Fatalf("Hub retry accepted a removed member: %v", err)
	}
	if err := s.FinishNotificationPush(*claim, NotificationPushResult{Status: "pending", KeepStarted: true, Next: now.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	bot.Target = &domain.BotChat{ID: "staff", Name: "staff", Type: "single"}
	if _, err := s.SaveNotificationBotWithTargetChange(bot, "", &bot.ConfigVersion, "migrate"); err != nil {
		t.Fatal(err)
	}
	if got, err := s.NotificationDelivery(q.ID); err != nil || got.TargetID != "staff" || got.Status != "pending" {
		t.Fatalf("unsent notice was not migrated: %q (%v)", got.Status, err)
	}
	if got, err := s.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, startedEvent); err != nil || got.Status != "send_unknown" ||
		got.TargetID != "other" || got.SendKey != startedHub.SendKey || got.SendStartedAtUS != startedHub.SendStartedAtUS {
		t.Fatalf("unconfirmed notice lost its original send evidence: %q (%v)", got.Status, err)
	}
	const messageID = "mysql-confirmed-message"
	if err := s.RecordHubNotificationReceipt(t.Context(), startedHub, messageID, now); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordHubNotificationReceipt(t.Context(), startedHub, messageID, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := s.RecordHubNotificationReceipt(t.Context(), startedHub, "not-the-original-message", now); !errors.Is(err, ErrHubNoticeReceiptSuperseded) {
		t.Fatalf("inconsistent old receipt accepted: %v", err)
	}
	if got, err := s.QueueHubEventNotice(t.Context(), bot.ProjectID, bot.ID, startedEvent); err != nil || got.Status != "sent" ||
		got.TargetID != "other" || got.SendKey != startedHub.SendKey || got.PlatformMessageID != messageID || got.ReceiptSource != "platform" {
		t.Fatalf("late provider result lost the original target or receipt: %q (%v)", got.Status, err)
	}

	// Expired reply switched to a push.
	item := domain.BotInteraction{ID: "gi-" + suffix, BotID: bot.ID, ProjectID: bot.ProjectID, SenderID: "staff", Reply: "答复", Status: domain.BotReplyFailed, TerminalReason: "route_expired", DeliveryGeneration: 1, SendKey: "old", CreatedAt: now, UpdatedAt: now}
	if err := s.DB.Create(&item).Error; err != nil {
		t.Fatal(err)
	}
	out, err := s.PushResendBotInteraction(item.ID, 1, 1, "k", "过期")
	if err != nil || out.SendRoute != BotSendRoutePush || out.DeliveryGeneration != 2 {
		t.Fatalf("push resend = %+v %v", out, err)
	}

	// Pending drafts: concurrent confirmations, revocation.
	draft, err := s.CreateBotPendingDraft(domain.BotPendingDraft{ConfigID: bot.ID, IdentityScope: bot.IdentityScope(), SenderID: "staff", ProjectID: bot.ProjectID, UserID: 1, Summary: "1. 保存需求：😀", Drafts: `[{"tool":"issues_save","body":{"title":"` + strings.Repeat("长", 3000) + `"}}]`}, now)
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() { _, err := s.BeginBotPendingDraft(draft.ID, 1, now); results <- err }()
	}
	won := 0
	for i := 0; i < 8; i++ {
		if err := <-results; err == nil {
			won++
		} else if !errors.Is(err, ErrBotDraftNotPending) {
			t.Fatal(err)
		}
	}
	if won != 1 {
		t.Fatalf("confirmed %d times", won)
	}
	pending, _ := s.CreateBotPendingDraft(domain.BotPendingDraft{ConfigID: bot.ID, IdentityScope: bot.IdentityScope(), SenderID: "staff", UserID: 1, Drafts: "[]"}, now)
	binding, _ := s.BotUserBinding(bot.IdentityScope(), "staff")
	if err := s.RevokeBotUserBinding(binding.ID, 1, now); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.BotPendingDraft(pending.ID, now); got.Status != BotDraftCancelled {
		t.Fatalf("after revoke = %+v", got)
	}
	if b, _ := s.UsersRepo.botBindingRow(s.DB, binding.ID); b.TargetVerifiedAt != nil {
		t.Fatal("revocation kept the push verification")
	}
	if err := s.DeleteNotificationBot(bot.ID); err != nil {
		t.Fatal(err)
	}
}
