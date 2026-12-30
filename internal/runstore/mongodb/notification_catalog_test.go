// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoNotificationWorkflowRequiresCurrentVerifiedProjectRecipient(t *testing.T) {
	ctx, store := newMongoNotifications(t)
	projects, err := OpenProjectsRepo(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	const projectID, otherProject = "notifications-local", "notifications-foreign"
	const owner, recipient = 41, 42
	project := domain.Project{ID: projectID, Name: "Notification team", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: recipient, Role: domain.ProjectRoleViewer}}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: otherProject, Name: "Other team", OwnerID: 43}); err != nil {
		t.Fatal(err)
	}
	workflows, err := OpenWorkflowsRepo(ctx, store.db, WorkflowLookups{NotificationBinding: store.ValidateWorkflowNotificationBindings})
	if err != nil {
		t.Fatal(err)
	}
	bot, err := store.SaveNotificationBotChecked(domain.NotificationBot{
		ID: "workflow-notification-bot", BotID: "workflow-fixture-app", Name: "Workflow bot", Channel: domain.BotChannelDingTalk,
		OwnerID: owner, ProjectID: projectID, Enabled: true, InteractionEnabled: true,
		TenantExpected: "fixture-corp", TenantExpectedBy: owner, TenantState: domain.BotTenantLocked, TenantKey: "forged-corp",
	}, "synthetic-notification-secret", nil)
	if err != nil {
		t.Fatal(err)
	}
	if bot.TenantState != domain.BotTenantAwaiting || bot.TenantKey != "" || bot.Target != nil || bot.CredentialVersion != 1 {
		t.Fatal("creating a bot accepted operator-supplied provider state")
	}
	if _, err := store.RecordBotTenantCandidate(bot.ID, "fixture-corp", "expired-event", 0); !errors.Is(err, notificationstore.ErrBotTenantCandidate) {
		t.Fatal("stale credentials recorded a tenant candidate")
	}
	if state, err := store.RecordBotTenantCandidate(bot.ID, "fixture-corp", "local-authenticated-event", bot.CredentialVersion); err != nil || state != domain.BotTenantLocked {
		t.Fatalf("matching trusted event did not lock the configured tenant: %v", err)
	}
	bot, err = store.NotificationBot(bot.ID)
	if err != nil || bot.TenantConfirmedBy != owner || bot.ConfigVersion != 2 {
		t.Fatalf("tenant lock did not preserve its attribution and version: %v", err)
	}
	wf := domain.WorkflowDefinition{ID: "notification-workflow", Name: "Workflow with notifications", ProjectID: projectID,
		AutoSelectSandbox: true, Notifications: []domain.NotificationBinding{{BotID: bot.ID, Events: []string{"succeeded"}, Scope: "run"}}}
	if _, err := workflows.SaveWorkflow(wf); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("workflow without an authoritative recipient: %v", err)
	}
	now := time.Now().UTC()
	const sender = "local-bound-recipient"
	config := bot
	config.Target = &domain.BotChat{ID: sender, Name: "Forged name", Type: "group", VerifiedAt: &now}
	if _, err := store.SaveNotificationBotChecked(config, "", &bot.ConfigVersion); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("an operator-supplied verification granted authority: %v", err)
	}
	binding := domain.BotUserBinding{
		ID: "local-confirmed-binding", SenderID: sender, SenderName: "Bound member", UserID: recipient,
		BotID: bot.IdentityScope(), Channel: bot.ChannelKind(), ConfigID: bot.ID, UpdatedAt: now, TargetVerifiedAt: &now,
	}
	outside := binding
	outside.UserID = 43
	if _, err := store.RecordNotificationRecipient(ctx, bot, outside); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("a foreign project's user became eligible for the notifications: %v", err)
	}
	revision, err := store.RecordNotificationRecipient(ctx, bot, binding)
	if err != nil || revision == "" {
		t.Fatalf("record trusted private chat binding: %v", err)
	}
	if _, err := store.SaveNotificationBotChecked(config, "", &bot.ConfigVersion); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("an authenticated binding bypassed a successful trial: %v", err)
	}
	sentAt := now.Add(time.Millisecond)
	trial := domain.NotificationDelivery{
		ID: "local-trial", ProjectID: projectID, BotID: bot.ID, EventType: "test", TargetType: "single",
		TargetID: sender, Status: "sent", PlatformMessageID: "local-adapter-ack", SendKey: "local-send-intent",
		SendStartedAtUS: now.UnixMicro(), DeliveryGeneration: 1, SentAt: &sentAt,
	}
	foreignTrial := trial
	foreignTrial.ProjectID = otherProject
	if err := store.RecordVerifiedNotificationTrial(ctx, bot, revision, foreignTrial); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("verified a receipt from another project: %v", err)
	}
	if err := store.RecordVerifiedNotificationTrial(ctx, bot, revision, trial); err != nil {
		t.Fatal(err)
	}
	bot, err = store.SaveNotificationBotChecked(config, "", &bot.ConfigVersion)
	if err != nil || bot.Target == nil || bot.Target.VerifiedAt == nil || bot.Target.Name != "Bound member" || bot.Target.Type != "single" {
		t.Fatalf("configuration did not use the verified recipient metadata: %v", err)
	}
	stored, err := workflows.SaveWorkflow(wf)
	if err != nil {
		t.Fatal(err)
	}
	foreign := wf
	foreign.ID, foreign.ProjectID = "foreign-notification-workflow", otherProject
	if _, err := workflows.SaveWorkflow(foreign); err == nil || !strings.Contains(err.Error(), "不属于当前项目") {
		t.Fatalf("foreign workflow referenced another project's verified Bot: %v", err)
	}
	if err := store.RevokeNotificationRecipient(ctx, bot.ID, sender, revision, recipient); err != nil {
		t.Fatal(err)
	}
	current, err := store.NotificationBot(bot.ID)
	if err != nil || current.Target != nil {
		t.Fatalf("revoked recipient was projected as active: %v", err)
	}
	stored.Name = "Stale recipient should block save"
	if _, err := workflows.SaveWorkflow(stored); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("workflow saved with a revoked recipient: %v", err)
	}
	if _, err := store.RecordNotificationRecipient(ctx, bot, binding); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("obsolete identity binding re-enabled its revoked target: %v", err)
	}
	if err := store.RecordVerifiedNotificationTrial(ctx, bot, revision, trial); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("obsolete trial re-enabled its revoked target: %v", err)
	}
	binding.UpdatedAt = sentAt.Add(time.Millisecond)
	renewed, err := store.RecordNotificationRecipient(ctx, bot, binding)
	if err != nil || renewed == revision {
		t.Fatalf("confirming a renewed binding did not create a new proof scope: %v", err)
	}
	if err := store.RecordVerifiedNotificationTrial(ctx, bot, renewed, trial); !errors.Is(err, notificationstore.ErrTargetUnverified) {
		t.Fatalf("a trial started before the rebind verified its new identity: %v", err)
	}
	newReceipt := trial
	newReceipt.ID, newReceipt.PlatformMessageID = "renewed-trial", "renewed-local-ack"
	newReceipt.SendStartedAtUS = binding.UpdatedAt.UnixMicro()
	reboundAt := binding.UpdatedAt.Add(time.Millisecond)
	newReceipt.SentAt = &reboundAt
	if err := store.RecordVerifiedNotificationTrial(ctx, bot, renewed, newReceipt); err != nil {
		t.Fatal(err)
	}
	binding.UpdatedAt = reboundAt.Add(time.Millisecond)
	if later, err := store.RecordNotificationRecipient(ctx, bot, binding); err != nil || later == renewed {
		t.Fatalf("a newer same-user confirmation retained obsolete proof: %v", err)
	}
	if current, err := store.NotificationBot(bot.ID); err != nil || current.Target != nil {
		t.Fatalf("a newly reconfirmed identity inherited verification from its previous binding: %v", err)
	}
}

func TestMongoNotificationConfigCASReceiveSlotAndEncryptedCredential(t *testing.T) {
	ctx, store := newMongoNotifications(t)
	const secret = "local-initial-notification-key"
	bot := domain.NotificationBot{ID: "notification-first", Name: "First", ProjectID: "first-project", OwnerID: 41,
		BotID: "shared-app", Channel: domain.BotChannelFeishu, Enabled: true, InteractionEnabled: true}
	competing := bot
	competing.ID, competing.Name, competing.ProjectID = "notification-second", "Second", "second-project"
	type result struct {
		bot domain.NotificationBot
		err error
	}
	start, results := make(chan struct{}), make(chan result, 2)
	for _, candidate := range []domain.NotificationBot{bot, competing} {
		go func() {
			<-start
			saved, err := store.SaveNotificationBotChecked(candidate, secret, nil)
			results <- result{saved, err}
		}()
	}
	close(start)
	winner, loser := <-results, <-results
	if winner.err != nil {
		winner, loser = loser, winner
	}
	if winner.err != nil || !errors.Is(loser.err, notificationstore.ErrInteractiveBotAlreadyExists) {
		t.Fatalf("global active receiver slot is not exclusive: %v, %v", winner.err, loser.err)
	}
	bot = winner.bot
	doc, err := store.readBot(ctx, bot.ID, false)
	if err != nil || !credcrypt.IsSealed(doc.Credential) {
		t.Fatalf("notification credential was not stored in a sealed envelope: %v", err)
	}
	raw, err := bson.Marshal(doc)
	publicJSON, jsonErr := json.Marshal(bot)
	if err != nil || jsonErr != nil || bytes.Contains(raw, []byte(secret)) || bytes.Contains(publicJSON, []byte(secret)) ||
		bytes.Contains(publicJSON, []byte(doc.Credential)) {
		t.Fatal("notification credentials appeared in the database as plaintext or in public JSON")
	}
	if value, err := store.BotCredential(bot.ID); err != nil || value != secret {
		t.Fatalf("cannot open the authorized configuration credential: %v", err)
	}
	if _, err := notificationstore.OpenBotSecret(store.keys, "wrong-config", bot.ChannelKind(), doc.Credential); !errors.Is(err, credcrypt.ErrDecrypt) {
		t.Fatal("a sealed credential could be opened for another configuration")
	}
	if state, err := store.RecordBotTenantCandidate(bot.ID, "local-tenant", "trusted-event", bot.CredentialVersion); err != nil || state != domain.BotTenantAwaiting {
		t.Fatalf("trusted candidate could not be recorded: %v", err)
	}
	if _, err := store.ConfirmBotTenant(bot.ID, "wrong-tenant", bot.ConfigVersion, 41); !errors.Is(err, notificationstore.ErrBotTenantCandidate) {
		t.Fatalf("confirmed a mismatched tenant: %v", err)
	}
	bot, err = store.ConfirmBotTenant(bot.ID, "local-tenant", bot.ConfigVersion, 41)
	if err != nil {
		t.Fatal(err)
	}
	original := bot
	resources := make(chan result, 2)
	for _, name := range []string{"parallel rename one", "parallel rename two"} {
		go func() {
			edit := original
			edit.Name = name
			saved, err := store.SaveNotificationBotChecked(edit, "", &original.ConfigVersion)
			resources <- result{saved, err}
		}()
	}
	one, two := <-resources, <-resources
	if one.err != nil {
		one, two = two, one
	}
	if one.err != nil || !errors.Is(two.err, notificationstore.ErrBotConfigChanged) ||
		one.bot.CredentialVersion != original.CredentialVersion || one.bot.ConfigVersion != original.ConfigVersion+1 {
		t.Fatalf("notification concurrent edit did not honor configuration CAS: %v, %v", one.err, two.err)
	}
	bot = one.bot
	const tenantName = "Verified enterprise for current configuration"
	if err := store.SetBotTenantName(bot.ID, tenantName, bot.ConfigVersion); err != nil {
		t.Fatalf("current metadata update failed: %v", err)
	}
	if err := store.SetBotTenantName(bot.ID, "Stale enterprise", original.ConfigVersion); !errors.Is(err, notificationstore.ErrBotConfigChanged) {
		t.Fatalf("a stale configuration rewrote tenant metadata: %v", err)
	}
	bot, err = store.NotificationBot(bot.ID)
	if err != nil || bot.TenantName != tenantName || bot.ConfigVersion != one.bot.ConfigVersion {
		t.Fatalf("stale metadata changed the selected configuration: revision=%d, %v", bot.ConfigVersion, err)
	}
	edit := bot
	edit.ProjectID = "wrong-project"
	if _, err := store.SaveNotificationBotChecked(edit, "", &bot.ConfigVersion); !errors.Is(err, notificationstore.ErrBotImmutableField) {
		t.Fatalf("configuration moved to another project: %v", err)
	}
	edit = bot
	edit.Enabled = false
	disabled, err := store.SaveNotificationBotChecked(edit, "local-rotated-notification-key", &bot.ConfigVersion)
	if err != nil || disabled.CredentialVersion != bot.CredentialVersion+1 || disabled.TenantKey != bot.TenantKey ||
		disabled.OwnerID != bot.OwnerID || !disabled.CreatedAt.Equal(bot.CreatedAt) {
		t.Fatalf("rotating credentials did not preserve tenant and ownership: %v", err)
	}
	if _, err := store.SaveNotificationBotChecked(domain.NotificationBot{
		ID: "another-active-recipient", ProjectID: "other-project", Channel: bot.ChannelKind(),
		BotID: bot.BotID, Name: "Another receiver", OwnerID: 44, Enabled: true, InteractionEnabled: true,
	}, "local-alternate-notification-key", nil); err != nil {
		t.Fatalf("disabled configuration did not release receive slot: %v", err)
	}
	if err := store.DeleteNotificationBotChecked(bot.ID, bot.ConfigVersion); !errors.Is(err, notificationstore.ErrBotConfigChanged) {
		t.Fatalf("deleted a newer configuration with an old version: %v", err)
	}
	if err := store.DeleteNotificationBotChecked(bot.ID, disabled.ConfigVersion); err != nil {
		t.Fatal(err)
	}
	deleted, err := store.readBot(ctx, bot.ID, false)
	if err != nil || !deleted.Deleted || deleted.Credential != "" || len(deleted.Payload) != 0 {
		t.Fatalf("deleting the configuration did not erase the credential and public payload: %v", err)
	}
}

func newMongoNotifications(t *testing.T) (context.Context, *NotificationsRepo) {
	t.Helper()
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	keys, err := credcrypt.Parse("notification-fixture:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0xa2}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenNotificationsRepo(ctx, db, keys)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, store
}
