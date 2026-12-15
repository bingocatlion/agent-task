// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	notificationTestProject = "outbox-project"
	notificationTestOwner   = int64(71)
	notificationTestUser    = int64(72)
	notificationTestSender  = "outbox-private-recipient"
	notificationTestSecret  = "local-outbox-fixture-secret"
)

func TestMongoNotificationOutboxAtomicAppendAndNoAmbiguousResend(t *testing.T) {
	ctx, notifications, runs, _, bot := newExecutionNotificationFixture(t)
	run := createExecutionNotificationRun(t, ctx, runs, bot, "outbox-atomic")
	waiting := waitingNotificationRun(run)
	waiting.Artifacts = []domain.Artifact{{ID: "invalid-artifact", BlobID: "missing-blob", RunID: run.ID, NodeID: "build"}}
	if err := runs.PutRunAtRevision(waiting, run.Revision); err == nil {
		t.Fatal("invalid artifact did not roll back the run transition")
	}
	history, err := notifications.ListExecutionDeliveries(ctx, notificationTestProject)
	if err != nil || len(history) != 0 {
		t.Fatalf("rolled-back run published its notification: deliveries=%d error=%v", len(history), err)
	}
	waiting.Artifacts = nil
	if err := runs.PutRunAtRevision(waiting, run.Revision); err != nil {
		t.Fatal(err)
	}
	if err := runs.PutRunAtRevision(waiting, run.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("old transition was not fenced: %v", err)
	}
	expectedID := executionNotificationID("run:" + run.ID + ":2:" + bot.ID)
	history, err = notifications.ListExecutionDeliveries(ctx, notificationTestProject)
	if err != nil || len(history) != 1 || history[0].ID != expectedID || history[0].EventType != "waiting" || history[0].NodeID != "build" ||
		!strings.Contains(history[0].Content, "需要人工处理") || !strings.Contains(history[0].Content, domain.NotificationURLMarker) {
		t.Fatalf("committed notification metadata did not match the exact workflow event: count=%d error=%v", len(history), err)
	}
	if history[0].Status != notificationstore.DeliveryPending {
		t.Fatalf("expected a pending record: state=%s detail=%s", history[0].Status, history[0].LastError)
	}
	if _, err := notifications.ExecutionDelivery(ctx, "other-project", expectedID); !errors.Is(err, notificationstore.ErrDeliveryNotFound) {
		t.Fatalf("foreign project could inspect receipt: %v", err)
	}
	public, err := json.Marshal(history[0])
	if err != nil || bytes.Contains(public, []byte(notificationTestSender)) || bytes.Contains(public, []byte(domain.NotificationURLMarker)) {
		t.Fatal("public receipt JSON disclosed a private recipient or content")
	}
	var raw bson.Raw
	if err := notifications.db.Collection(notificationDeliveries).FindOne(ctx, idFilter(expectedID)).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte(notificationTestSecret)) {
		t.Fatal("credential appeared in queued BSON")
	}
	_, startTimestamp := raw.LookupErr("send_started_at")
	due := history[0].NextAttemptAt
	now, err := notificationServerNow(ctx, notifications.db)
	if err != nil || startTimestamp == nil || due.IsZero() || due.After(now) {
		t.Fatalf("initial queue state is not ready: startTsPresent=%t due=%s serverNow=%s error=%v", startTimestamp == nil, due, now, err)
	}
	type claimResult struct {
		item *domain.NotificationDelivery
		err  error
	}
	start, claimed := make(chan struct{}), make(chan claimResult, 2)
	for _, token := range []string{"worker-a", "worker-b"} {
		go func() {
			<-start
			item, err := notifications.ClaimExecutionDelivery(ctx, token)
			claimed <- claimResult{item, err}
		}()
	}
	close(start)
	a, b := <-claimed, <-claimed
	if a.err != nil || b.err != nil || (a.item == nil) == (b.item == nil) {
		t.Fatalf("Mongo lease did not select exactly one sender: %v %v", a.err, b.err)
	}
	if a.item == nil {
		a = b
	}
	winner := a.item
	forceExecutionDeliveryExpiry(t, ctx, notifications, winner.ID)
	reclaimed, err := notifications.ClaimExecutionDelivery(ctx, "worker-reclaimed-before-intent")
	if err != nil || reclaimed == nil || reclaimed.ID != winner.ID || reclaimed.Attempts != winner.Attempts+1 {
		t.Fatalf("pre-intent lease was not safely reclaimable: %v", err)
	}
	if intent, err := notifications.BeginExecutionDelivery(ctx, *winner); intent != nil || !errors.Is(err, notificationstore.ErrDeliveryLease) {
		t.Fatalf("reclaimed lease started its contradicted generation: %v", err)
	}
	winner = reclaimed
	forged := *winner
	forged.LeaseToken = "stale-holder"
	if started, err := notifications.BeginExecutionDelivery(ctx, forged); started != nil || !errors.Is(err, notificationstore.ErrDeliveryLease) {
		t.Fatalf("foreign lease disclosed intent: %v", err)
	}
	intent, err := notifications.BeginExecutionDelivery(ctx, *winner)
	if err != nil || intent == nil || intent.Secret != notificationTestSecret || intent.Delivery.SendKey == "" || intent.Delivery.SendStartedAtUS <= 0 ||
		intent.Bot.Target == nil || intent.Bot.Target.VerifiedAt == nil {
		t.Fatalf("valid lease failed to record verified send intent: %v", err)
	}
	if second, err := notifications.BeginExecutionDelivery(ctx, *winner); second != nil || !errors.Is(err, notificationstore.ErrDeliveryLease) {
		t.Fatalf("same lease began a second provider call: %v", err)
	}
	forceExecutionDeliveryExpiry(t, ctx, notifications, winner.ID)
	if item, err := notifications.ClaimExecutionDelivery(ctx, "worker-after-restart"); err != nil || item != nil {
		t.Fatalf("interrupted DingTalk intent was automatically reclaimed: %v", err)
	}
	item, err := notifications.ExecutionDelivery(ctx, notificationTestProject, winner.ID)
	if err != nil || item.Status != notificationstore.DeliveryUnknown || item.SendKey != intent.Delivery.SendKey {
		t.Fatalf("interrupted DingTalk intent lost its stable identity: %v", err)
	}
	generation := item.DeliveryGeneration
	action := notificationstore.DeliveryAction{ActorID: notificationTestOwner, Kind: "retry", RequestID: "verify-unknown", ExpectedGeneration: &generation}
	if err := notifications.ApplyExecutionDeliveryAction(ctx, notificationTestProject, item.ID, action); !errors.Is(err, notificationstore.ErrDeliveryRetryUnsafe) {
		t.Fatalf("unknown outcome accepted retry: %v", err)
	}
	action.ActorID, action.Kind = notificationTestUser, "confirm"
	if err := notifications.ApplyExecutionDeliveryAction(ctx, notificationTestProject, item.ID, action); err == nil {
		t.Fatal("viewer confirmed a provider receipt manually")
	}
	action.ActorID = notificationTestOwner
	for range 2 {
		if err := notifications.ApplyExecutionDeliveryAction(ctx, notificationTestProject, item.ID, action); err != nil {
			t.Fatalf("record or replay manual confirmation: %v", err)
		}
	}
	action.Kind = "retry"
	if err := notifications.ApplyExecutionDeliveryAction(ctx, notificationTestProject, item.ID, action); !errors.Is(err, notificationstore.ErrDeliveryActionConflict) {
		t.Fatalf("changed action reused receipt key: %v", err)
	}
	item, err = notifications.ExecutionDelivery(ctx, notificationTestProject, item.ID)
	if err != nil || item.Status != notificationstore.DeliverySent || item.ReceiptSource != "manual" || item.ConfirmedBy != notificationTestOwner || item.DeliveryGeneration != generation {
		t.Fatalf("manual receipt was not attributed to original send generation: %v", err)
	}
}

func TestMongoNotificationOutboxCurrentApprovalRecipientAndProviderReceipt(t *testing.T) {
	ctx, notifications, runs, projects, bot := newExecutionNotificationFixture(t)
	claim := func(token string) domain.NotificationDelivery {
		t.Helper()
		item, err := notifications.ClaimExecutionDelivery(ctx, token)
		if item == nil || err != nil {
			t.Fatalf("claim notification: %v", err)
		}
		return *item
	}
	read := func(id string) domain.NotificationDelivery {
		t.Helper()
		item, err := notifications.ExecutionDelivery(ctx, notificationTestProject, id)
		if err != nil {
			t.Fatal(err)
		}
		return item
	}
	run := createExecutionNotificationRun(t, ctx, runs, bot, "outbox-close-waiting")
	if err := runs.PutRun(waitingNotificationRun(run)); err != nil {
		t.Fatal(err)
	}
	item := claim("stale-approval-holder")
	current, ok := runs.RunState(run.ID)
	if !ok {
		t.Fatal("missing workflow run")
	}
	approveRun(&current, "build", notificationTestOwner, "local-approver")
	if err := runs.PutRunAtRevision(current, current.Revision); err != nil {
		t.Fatal(err)
	}
	if intent, err := notifications.BeginExecutionDelivery(ctx, item); err != nil || intent != nil || read(item.ID).Status != notificationstore.DeliveryExpired {
		t.Fatalf("approved node still obtained a send intent: %v", err)
	}
	current, _ = runs.RunState(run.ID)
	current.Status = "succeeded"
	current.Events = append(current.Events, domain.RunEvent{ID: run.ID + "-terminal", RunID: run.ID, Type: "run.succeeded", Timestamp: time.Now().UTC()})
	if err := runs.PutRun(current); err != nil {
		t.Fatal(err)
	}
	item = claim("terminal-holder")
	if item.EventType != "succeeded" || item.NodeID != "" || item.ReportState != "" || !strings.Contains(item.Content, "Outbox build") {
		t.Fatal("terminal notification did not freeze the workflow's deterministic output report")
	}
	intent, err := notifications.BeginExecutionDelivery(ctx, item)
	if err != nil || intent == nil {
		t.Fatalf("terminal intent: %v", err)
	}
	forceExecutionDeliveryExpiry(t, ctx, notifications, item.ID)
	if claimed, err := notifications.ClaimExecutionDelivery(ctx, "restart-after-terminal-intent"); err != nil || claimed != nil {
		t.Fatalf("terminal notification intent was automatically retried: %v", err)
	}
	receipt := notificationstore.ExecutionSendResult{Status: notificationstore.DeliverySent, ProviderMessageID: "local-dingtalk-ack"}
	for range 2 {
		if err := notifications.FinishExecutionDelivery(ctx, *intent, receipt); err != nil {
			t.Fatalf("record or replay provider receipt after lease recovery: %v", err)
		}
	}
	if got := read(item.ID); got.Status != notificationstore.DeliverySent || got.ReceiptSource != "platform" || got.PlatformMessageID != receipt.ProviderMessageID {
		t.Fatal("positive provider receipt failed to reconcile original intent")
	}
	other := createExecutionNotificationRun(t, ctx, runs, bot, "outbox-roster-change")
	if err := runs.PutRun(waitingNotificationRun(other)); err != nil {
		t.Fatal(err)
	}
	item = claim("before-roster-change")
	project, found := projects.Project(notificationTestProject)
	if !found {
		t.Fatal("missing project")
	}
	project.Members = []domain.ProjectMember{}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if intent, err := notifications.BeginExecutionDelivery(ctx, item); err != nil || intent != nil || read(item.ID).Status != notificationstore.DeliveryTargetUnavailable {
		t.Fatalf("removed project recipient obtained send credentials: %v", err)
	}
	project, _ = projects.Project(notificationTestProject)
	project.Members = []domain.ProjectMember{{UserID: notificationTestUser, Role: domain.ProjectRoleViewer}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	rotatedRun := createExecutionNotificationRun(t, ctx, runs, bot, "outbox-key-rotation")
	if err := runs.PutRun(waitingNotificationRun(rotatedRun)); err != nil {
		t.Fatal(err)
	}
	item = claim("before-rotation")
	bot.Target = nil
	if _, err := notifications.SaveNotificationBotChecked(bot, "local-rotated-fixture-secret", &bot.ConfigVersion); err != nil {
		t.Fatal(err)
	}
	if intent, err := notifications.BeginExecutionDelivery(ctx, item); err != nil || intent != nil || read(item.ID).Status != notificationstore.DeliveryTargetUnavailable {
		t.Fatalf("delivery crossed a changed credential version: %v", err)
	}
}

func newExecutionNotificationFixture(t *testing.T) (context.Context, *NotificationsRepo, *RunsRepo, *ProjectsRepo, domain.NotificationBot) {
	t.Helper()
	ctx, notifications := newMongoNotifications(t)
	projects, err := OpenProjectsRepo(ctx, notifications.db)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := OpenRunsRepo(ctx, notifications.db)
	if err != nil {
		t.Fatal(err)
	}
	project := domain.Project{ID: notificationTestProject, Name: "Outbox team", OwnerID: notificationTestOwner,
		Members: []domain.ProjectMember{{UserID: notificationTestUser, Role: domain.ProjectRoleViewer}}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	bot, err := notifications.SaveNotificationBotChecked(domain.NotificationBot{ID: "outbox-bot", BotID: "outbox-app",
		Channel: domain.BotChannelDingTalk, Name: "Outbox bot", ProjectID: project.ID, OwnerID: project.OwnerID,
		Enabled: true, TenantExpected: "outbox-tenant", TenantExpectedBy: project.OwnerID}, notificationTestSecret, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := notifications.RecordBotTenantCandidate(bot.ID, bot.TenantExpected, "local-event", bot.CredentialVersion); err != nil {
		t.Fatal(err)
	}
	bot, err = notifications.NotificationBot(bot.ID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	revision, err := notifications.RecordNotificationRecipient(ctx, bot, domain.BotUserBinding{ID: "outbox-binding",
		SenderID: notificationTestSender, SenderName: "Fixture recipient", UserID: notificationTestUser,
		BotID: bot.IdentityScope(), Channel: bot.ChannelKind(), ConfigID: bot.ID, UpdatedAt: now})
	if err != nil {
		t.Fatal(err)
	}
	sentAt := now.Add(time.Millisecond)
	trial := domain.NotificationDelivery{ID: "outbox-trial", BotID: bot.ID, ProjectID: project.ID, EventType: "test",
		TargetType: "single", TargetID: notificationTestSender, Status: "sent", PlatformMessageID: "local-trial-ack",
		SendKey: "local-trial-key", SendStartedAtUS: sentAt.UnixMicro(), SentAt: &sentAt, DeliveryGeneration: 1}
	if err := notifications.RecordVerifiedNotificationTrial(ctx, bot, revision, trial); err != nil {
		t.Fatal(err)
	}
	bot.Target = &domain.BotChat{ID: notificationTestSender}
	bot, err = notifications.SaveNotificationBotChecked(bot, "", &bot.ConfigVersion)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, notifications, runs, projects, bot
}

func createExecutionNotificationRun(t *testing.T, ctx context.Context, runs *RunsRepo, bot domain.NotificationBot, id string) domain.Run {
	t.Helper()
	run := fixtureRun(notificationTestProject, id)
	run.ExecutionContext.ResponsibleUserID = notificationTestOwner
	run.WorkflowSnapshot = domain.WorkflowDefinition{ID: run.WorkflowID, ProjectID: notificationTestProject, Name: "Outbox workflow",
		Nodes:         []domain.WorkflowNode{{ID: "build", Name: "Outbox build", Type: "approval"}},
		Notifications: []domain.NotificationBinding{{BotID: bot.ID, Events: []string{"succeeded"}, Scope: "run"}}}
	stored, created, err := runs.createDispatchedRunWithPolicy(ctx, run, fixtureDispatch(notificationTestProject, id), fixturePolicy(runstore.PlatformAdmissionBucketKey, 0))
	if err != nil || !created {
		t.Fatalf("fixed execution fixture run: %v", err)
	}
	return stored
}

func waitingNotificationRun(run domain.Run) domain.Run {
	run.Status = "waiting"
	run.Nodes["build"].Status, run.Nodes["build"].Attempt = "waiting_approval", 1
	run.Events = append(run.Events, domain.RunEvent{ID: run.ID + "-wait", RunID: run.ID, NodeID: "build", Type: "approval.waiting", Timestamp: time.Now().UTC()})
	return run
}

func forceExecutionDeliveryExpiry(t *testing.T, ctx context.Context, store *NotificationsRepo, id string) {
	t.Helper()
	_, err := store.db.Collection(notificationDeliveries).UpdateOne(ctx, idFilter(id),
		setFields(bson.D{{Key: "lease_until", Value: time.Now().UTC().Add(-time.Minute)}}))
	if err != nil {
		t.Fatal(err)
	}
}
