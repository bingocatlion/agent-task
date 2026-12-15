// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func TestMongoNotificationBindingChallengeReceiverFenceAndTrial(t *testing.T) {
	ctx, store := newMongoNotifications(t)
	accounts, err := OpenAccountsRepo(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	identity := func(login string) domain.User {
		t.Helper()
		user, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		return user
	}
	owner, viewer, outsider := identity("binding-owner"), identity("binding-viewer"), identity("binding-outsider")
	projects, err := OpenProjectsRepo(ctx, store.db)
	if err != nil {
		t.Fatal(err)
	}
	project := domain.Project{ID: "incoming-project", Name: "Incoming project", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	const sender = "fixture-private-sender"
	const secret = "fixture-receiver-credential"
	bot, err := store.SaveNotificationBotChecked(domain.NotificationBot{ID: "incoming-bot", BotID: "incoming-app", Name: "Incoming Bot",
		ProjectID: project.ID, OwnerID: owner.ID, Enabled: true, InteractionEnabled: true, Channel: domain.BotChannelDingTalk,
		TenantExpected: "incoming-tenant", TenantExpectedBy: owner.ID}, secret, nil)
	if err != nil {
		t.Fatal(err)
	}
	listed, err := store.ListExecutionReceivers(ctx)
	if err != nil || len(listed) != 1 || listed[0].ID != bot.ID {
		t.Fatalf("receiver inventory missing: %v", err)
	}
	lease, err := store.ClaimExecutionReceiver(ctx, listed[0], "receiver-a")
	if err != nil || lease == nil || lease.Epoch != 1 || lease.Secret != secret || lease.Until.IsZero() {
		t.Fatalf("receiver claim did not establish a fenced lease: %v", err)
	}
	if competing, err := store.ClaimExecutionReceiver(ctx, listed[0], "receiver-b"); competing != nil || err != nil {
		t.Fatalf("a second service connected to the same application: %v", err)
	}
	event := notificationstore.ExecutionBindingEvent{Channel: bot.ChannelKind(), ApplicationID: bot.BotID,
		TenantKey: bot.TenantExpected, ChatType: "single", SenderID: sender, SenderName: "Fixture member"}
	command := func(id, operation, code string) notificationstore.ExecutionBindingReply {
		t.Helper()
		incoming := event
		incoming.MessageID, incoming.EventID, incoming.Operation, incoming.Code = id, "event-"+id, operation, code
		reply, err := store.ApplyExecutionBindingEvent(ctx, *lease, incoming)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}
	group := event
	group.ChatType, group.MessageID, group.Operation = "group", "group-request", "begin"
	if reply, err := store.ApplyExecutionBindingEvent(ctx, *lease, group); err != nil || reply.Kind != "ignored" || reply.Token != "" {
		t.Fatalf("a group received a private link: %v", err)
	}
	if reply := command("discover-tenant", "discover", ""); reply.Kind != "ignored" || reply.Token != "" {
		t.Fatal("ordinary private messages unexpectedly issued an account link")
	}
	bot, err = store.NotificationBot(bot.ID)
	if err != nil || bot.TenantState != domain.BotTenantLocked || bot.TenantKey != event.TenantKey {
		t.Fatalf("trusted private discovery did not lock the configured tenant: %v", err)
	}
	wrongTenant := event
	wrongTenant.MessageID, wrongTenant.Operation, wrongTenant.TenantKey = "foreign-tenant", "begin", "unrelated-tenant"
	if reply, err := store.ApplyExecutionBindingEvent(ctx, *lease, wrongTenant); err != nil || reply.Kind != "ignored" {
		t.Fatalf("different tenant reached binding commands: %v", err)
	}
	link := command("private-link", "begin", "")
	if link.Kind != "link" || len(link.Token) != 64 {
		t.Fatal("authenticated private chat did not receive a random link")
	}
	// Two private chats can both be in the pending phase while all public
	// binding IDs are still unset. Uniqueness applies only after confirmation.
	otherSender := event
	otherSender.SenderID, otherSender.MessageID, otherSender.EventID, otherSender.Operation = "different-sender", "other-private-link", "event-other-private-link", "begin"
	otherLink, err := store.ApplyExecutionBindingEvent(ctx, *lease, otherSender)
	if err != nil || otherLink.Kind != "link" || len(otherLink.Token) != 64 || otherLink.Token == link.Token {
		t.Fatalf("second unbound sender could not receive an independent link: %v", err)
	}
	if replay := command("private-link", "begin", ""); replay.Kind != "duplicate" || replay.Token != "" {
		t.Fatal("provider replay could issue a second link or disclose its bearer token")
	}
	if second := command("too-soon", "begin", ""); second.Kind != "rate_limited" || second.Token != "" {
		t.Fatal("repeated link issuance bypassed sender rate limiting")
	}
	if _, err := store.ExecutionBindingStatus(ctx, link.Token, outsider.ID); !errors.Is(err, notificationstore.ErrBindingForbidden) {
		t.Fatalf("nonmember inspected link metadata: %v", err)
	}
	before, err := store.ExecutionBindingStatus(ctx, link.Token, viewer.ID)
	if err != nil || before.Status != notificationstore.BindingPending || before.Command != "" || before.Sender == sender {
		t.Fatalf("pending link status disclosed sender or code: %v", err)
	}
	claim, err := store.ClaimExecutionBinding(ctx, link.Token, viewer.ID)
	if err != nil || claim.Status != notificationstore.BindingClaimed || len(claim.Command) != len("/bind ")+20 {
		t.Fatalf("viewer account could not claim its own notification link: %v", err)
	}
	if replay, err := store.ClaimExecutionBinding(ctx, link.Token, viewer.ID); err != nil || replay.Command != claim.Command {
		t.Fatalf("browser lost the code after a reload: %v", err)
	}
	if _, err := store.ClaimExecutionBinding(ctx, link.Token, owner.ID); !errors.Is(err, notificationstore.ErrBindingForbidden) {
		t.Fatalf("another member retrieved the browser confirmation code: %v", err)
	}
	code := strings.TrimPrefix(claim.Command, "/bind ")
	var challenge notificationChallengeDoc
	collection := store.db.Collection(notificationChallenges)
	if err := collection.FindOne(ctx, idFilter(executionNotificationID(link.Token))).Decode(&challenge); err != nil {
		t.Fatal(err)
	}
	encoded, err := bson.Marshal(challenge)
	if err != nil || bytes.Contains(encoded, []byte(link.Token)) || bytes.Contains(bytes.ToLower(encoded), []byte(strings.ToLower(code))) ||
		!credcrypt.IsSealed(challenge.EncryptedCode) || challenge.UserID != viewer.ID {
		t.Fatal("binding stored plaintext secrets or omitted the viewer fence")
	}
	wrongSender := event
	wrongSender.SenderID, wrongSender.MessageID, wrongSender.Operation, wrongSender.Code = "different-sender", "wrong-sender", "confirm", code
	if reply, err := store.ApplyExecutionBindingEvent(ctx, *lease, wrongSender); err != nil || reply.Kind != "invalid_code" {
		t.Fatalf("another sender completed the claimed link: %v", err)
	}
	if first, again := command("bad-guess", "confirm", strings.Repeat("Z", 20)), command("bad-guess", "confirm", strings.Repeat("Z", 20)); first.Kind != "invalid_code" || again.Kind != "duplicate" {
		t.Fatal("wrong code or duplicate guess did not preserve request identity")
	}
	if err := collection.FindOne(ctx, idFilter(challenge.ID)).Decode(&challenge); err != nil || challenge.Attempts != 1 {
		t.Fatalf("cross-sender or duplicate event consumed guesses: %v", err)
	}
	if reply := command("correct-code", "confirm", code); reply.Kind != "bound" {
		t.Fatalf("matching private sender did not complete the binding: %s", reply.Kind)
	}
	if status, err := store.ExecutionBindingStatus(ctx, link.Token, viewer.ID); err != nil || status.Status != notificationstore.BindingConfirmed || status.Command != "" {
		t.Fatalf("browser status did not reflect confirmed binding: %v", err)
	}
	bindings, err := store.ListExecutionBindings(ctx, viewer.ID)
	if err != nil || len(bindings) != 1 || bindings[0].TargetVerifiedAt != nil || bindings[0].SenderID == sender {
		t.Fatalf("confirmed sender must remain unverified until trial: %v", err)
	}
	recipients, err := store.ListExecutionBindingRecipients(ctx, project.ID, bot.ID)
	if err != nil || len(recipients) != 1 || recipients[0].ID != sender || recipients[0].VerifiedAt != nil {
		t.Fatalf("manager did not see the unverified recipient: %v", err)
	}
	request := notificationstore.ExecutionTrialRequest{BotID: bot.ID, ProjectID: project.ID, TargetID: sender, ActorID: owner.ID,
		RequestID: "trial-request", ExpectedConfigVersion: bot.ConfigVersion}
	intent, replay, err := store.BeginExecutionPushTrial(ctx, request)
	if err != nil || intent == nil || replay != nil || intent.Secret != secret || intent.SendKey == "" {
		t.Fatalf("initial trial did not persist an intent: %v", err)
	}
	if duplicate, receipt, err := store.BeginExecutionPushTrial(ctx, request); err != nil || duplicate != nil || receipt == nil || receipt.Status != notificationstore.DeliverySending {
		t.Fatalf("duplicate trial request returned a new provider send: %v", err)
	}
	other := request
	other.RequestID = "competing-trial"
	if competing, _, err := store.BeginExecutionPushTrial(ctx, other); competing != nil || !errors.Is(err, notificationstore.ErrTrialSuperseded) {
		t.Fatalf("concurrent distinct trial started another send: %v", err)
	}
	receipt, err := store.FinishExecutionPushTrial(ctx, *intent, notificationstore.ExecutionSendResult{Status: notificationstore.DeliverySent, ProviderMessageID: "fixture-ack"})
	if err != nil || receipt.Status != notificationstore.DeliverySent || receipt.Target == nil || receipt.Target.VerifiedAt == nil {
		t.Fatalf("provider receipt failed to verify the exact recipient: %v", err)
	}
	bot.Target = receipt.Target
	bot, err = store.SaveNotificationBotChecked(bot, "", &bot.ConfigVersion)
	if err != nil {
		t.Fatal(err)
	}
	request.ExpectedConfigVersion = bot.ConfigVersion
	if afterEdit, replay, err := store.BeginExecutionPushTrial(ctx, request); afterEdit != nil || err != nil || replay == nil || replay.ID != intent.ID || replay.Status != notificationstore.DeliverySent {
		t.Fatalf("configuration edit caused provider trial replay: %v", err)
	}
	request.RequestID = "trial-ambiguous"
	ambiguous, _, err := store.BeginExecutionPushTrial(ctx, request)
	if err != nil || ambiguous == nil {
		t.Fatalf("separate explicit trial failed: %v", err)
	}
	if result, err := store.FinishExecutionPushTrial(ctx, *ambiguous, notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryUnknown}); err != nil || result.Status != notificationstore.DeliveryUnknown || result.Target != nil {
		t.Fatalf("ambiguous provider result was treated as verified: %v", err)
	}
	if again, replay, err := store.BeginExecutionPushTrial(ctx, request); again != nil || err != nil || replay == nil || replay.Status != notificationstore.DeliveryUnknown {
		t.Fatalf("ambiguous trial replay could send twice: %v", err)
	}
	if err := store.RevokeExecutionBinding(ctx, owner.ID, bindings[0].ID); !errors.Is(err, notificationstore.ErrBindingNotFound) {
		t.Fatalf("a different account revoked the binding: %v", err)
	}
	if err := store.RevokeExecutionBinding(ctx, viewer.ID, bindings[0].ID); err != nil {
		t.Fatal(err)
	}
	if current, err := store.NotificationBot(bot.ID); err != nil || current.Target != nil {
		t.Fatalf("revoked binding remained a verified recipient: %v", err)
	}
	if _, err := store.ExecutionBindingStatus(ctx, link.Token, viewer.ID); !errors.Is(err, notificationstore.ErrBindingChallenge) {
		t.Fatalf("revoked binding left a usable browser link: %v", err)
	}
	if _, err := store.db.Collection(notificationBindings).UpdateOne(ctx, idFilter(challenge.BindingID),
		setFields(bson.D{{Key: "last_link_at", Value: time.Now().UTC().Add(-2 * time.Minute)}})); err != nil {
		t.Fatal(err)
	}
	newLink := command("new-generation-link", "begin", "")
	if newLink.Kind != "link" || newLink.Token == link.Token {
		t.Fatal("explicit rebind reused the previous browser challenge")
	}
	newClaim, err := store.ClaimExecutionBinding(ctx, newLink.Token, viewer.ID)
	if err != nil || newClaim.Command == "" {
		t.Fatalf("new generation could not claim: %v", err)
	}
	for _, eventID := range []string{"guess-a", "guess-b", "guess-c", "guess-d", "guess-e"} {
		if got := command(eventID, "confirm", "11111111111111111111"); got.Kind != "invalid_code" {
			t.Fatal("invalid private guesses did not consume the bounded attempts")
		}
	}
	if got := command("correct-after-five", "confirm", strings.TrimPrefix(newClaim.Command, "/bind ")); got.Kind != "invalid_code" {
		t.Fatal("exhausted challenge still authorized account binding")
	}
	if _, err := store.ExecutionBindingStatus(ctx, newLink.Token, viewer.ID); !errors.Is(err, notificationstore.ErrBindingChallenge) {
		t.Fatalf("exhausted link was still usable: %v", err)
	}
	if _, err := store.db.Collection(notificationReceivers).UpdateOne(ctx, idFilter(lease.Slot), setFields(bson.D{{Key: "until", Value: time.Now().UTC().Add(-time.Minute)}})); err != nil {
		t.Fatal(err)
	}
	newOwner, err := store.ClaimExecutionReceiver(ctx, bot, "receiver-b")
	if err != nil || newOwner == nil || newOwner.Epoch != lease.Epoch+1 {
		t.Fatalf("expired receiver did not transfer ownership: %v", err)
	}
	if renewed, err := store.RenewExecutionReceiver(ctx, *lease, "online"); err != nil || renewed {
		t.Fatalf("expired lease could renew after takeover: %v", err)
	}
	staleEvent := event
	staleEvent.MessageID, staleEvent.Operation = "stale-receiver-with-valid-app", "begin"
	if _, err := store.ApplyExecutionBindingEvent(ctx, *lease, staleEvent); !errors.Is(err, notificationstore.ErrReceiverLease) {
		t.Fatalf("expired application receiver could mutate binding state: %v", err)
	}
	if err := store.ReleaseExecutionReceiver(ctx, *lease); err != nil {
		t.Fatal(err)
	}
	if err := store.CheckExecutionReceiver(ctx, *newOwner, 10*time.Second); err != nil {
		t.Fatalf("stale release changed the current receiver epoch: %v", err)
	}
}

func TestMongoNotificationBindingRequiresExplicitV15Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 14
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("cannot read v14 audit history: %v", err)
	}
	if _, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || audit.Version != prior || len(audit.Pending) != len(plans)-prior ||
		audit.Pending[0].Version != 15 || audit.Pending[0].SHA256 != plans[prior].record.SHA256 {
		t.Fatalf("runtime accepted uninstalled binding catalog: %+v %v", audit, err)
	}
	if _, err := ApplyExecutionCatalog(ctx, db, false); err != nil {
		t.Fatal(err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != len(plans) || !slices.Equal(before, after[:prior]) || after[prior].Version != 15 ||
		after[prior].Filename != plans[prior].record.Filename || after[prior].SHA256 != plans[prior].record.SHA256 || after[prior].AppliedAt.IsZero() {
		t.Fatalf("v15 audit did not preserve the v14 predecessor: %v", err)
	}
	unique := physicalMongoExecutionIndex(t, ctx, db.Collection(notificationBindings), "notification_binding_public_id")
	partial, ok := unique.Lookup("partialFilterExpression").DocumentOK()
	if !unique.Lookup("unique").Boolean() || !ok || partial.Lookup("public_id").Document().Lookup("$gt").StringValue() != "" {
		t.Fatal("pending senders are not excluded from the physical unique binding index")
	}
	retention := physicalMongoExecutionIndex(t, ctx, db.Collection(notificationChallenges), "notification_link_retention")
	if ttl, ok := retention.Lookup("expireAfterSeconds").AsInt64OK(); !ok || ttl != 0 || retention.Lookup("key").Document().Lookup("purge_at").AsInt64() != 1 {
		t.Fatal("MongoDB does not have a physical deadline TTL for binding challenges")
	}
	if _, err := ApplyExecutionCatalog(ctx, db, false); err != nil {
		t.Fatal(err)
	}
	repeated, err := readHistory(ctx, db, plans)
	if err != nil || !slices.Equal(after, repeated) {
		t.Fatalf("replaying binding upgrade changed existing receipts: %v", err)
	}
}

func physicalMongoExecutionIndex(t *testing.T, ctx context.Context, collection *mongo.Collection, name string) bson.Raw {
	t.Helper()
	rows, err := collection.Indexes().List(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close(ctx)
	for rows.Next(ctx) {
		var index bson.Raw
		if err := rows.Decode(&index); err != nil {
			t.Fatal(err)
		}
		if index.Lookup("name").StringValue() == name {
			return index
		}
	}
	t.Fatalf("could not read physical MongoDB index %q: %v", name, rows.Err())
	return nil
}
