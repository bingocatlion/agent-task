// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type notificationSaveAuthorityChannel struct {
	stubChannel
	onVerify func(botinteraction.Credential)
}

func (c notificationSaveAuthorityChannel) Verify(_ context.Context, _ domain.NotificationBot, credential botinteraction.Credential) (botinteraction.Verification, error) {
	c.onVerify(credential)
	return botinteraction.Verification{}, nil
}

func TestMongoNotificationHTTPSetupWorkflowAndPermissions(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	accounts, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := executionmongo.OpenTokensRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := credcrypt.Parse("notification-http-fixture:" + base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0xbb}, 32)))
	if err != nil {
		t.Fatal(err)
	}
	notices, err := executionmongo.OpenNotificationsRepo(ctx, db, keys)
	if err != nil {
		t.Fatal(err)
	}
	workflows, err := executionmongo.OpenWorkflowsRepo(ctx, db, executionmongo.WorkflowLookups{NotificationBinding: notices.ValidateWorkflowNotificationBindings})
	if err != nil {
		t.Fatal(err)
	}
	sql, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(sql.Close)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_BOT_WORKERS_ENABLED", "true")
	fixtureUser := func(label string) (int64, map[string]string) {
		t.Helper()
		login := "mongo-notification-" + label
		account, err := accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || account.ID <= 0 {
			t.Fatalf("create fixture user %q: %v", label, err)
		}
		raw := "fixture-notification-token-" + label
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: account.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return account.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, ownerToken := fixtureUser("owner")
	member, memberToken := fixtureUser("member")
	viewer, viewerToken := fixtureUser("viewer")
	_, outsiderToken := fixtureUser("outsider")
	const projectID = "mongo-notification-http-project"
	if err := projects.PutProject(domain.Project{
		ID: projectID, Name: "Notifications project", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	d := &deps{repo: sql, projectAccess: projects, accountStore: accounts, tokenStore: tokens, workflowReader: workflows}
	// The local adapter only simulates credential verification. No provider
	// receiver, session lookup or notification send is started or called.
	service := notification.New(sql)
	service.Interactions.RegisterChannel(stubChannel{kind: domain.BotChannelDingTalk})
	h := &notificationHandlers{deps: d, catalog: notices, service: service}
	catalog := &catalogHandlers{deps: d, notifications: h, workflowStore: workflows, assetStore: sql.CatalogRepo}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth())
	const botPath, workflowPath = "/api/notification-bots", "/api/workflows"
	router.GET(botPath, h.bots)
	router.POST(botPath, h.bots)
	router.PUT(botPath+"/:id", h.bot)
	router.DELETE(botPath+"/:id", h.bot)
	router.POST(botPath+"/:id/test", h.test)
	router.PUT(workflowPath, catalog.workflows)
	check := func(method, url string, body any, headers map[string]string, status int) []byte {
		t.Helper()
		response := requestWithHeaders(t, router, method, url, body, headers)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, url, response.Code, status, response.Body.String())
		}
		return response.Body.Bytes()
	}
	config := map[string]any{
		"projectId": projectID, "name": "Project notifications", "channel": "dingtalk", "botId": "local-app",
		"secret": "good", "enabled": true, "interactionEnabled": true, "tenantKey": "local-corp",
	}
	check(http.MethodPost, botPath, config, viewerToken, http.StatusForbidden)
	check(http.MethodPost, botPath, config, outsiderToken, http.StatusForbidden)
	public := check(http.MethodPost, botPath, config, ownerToken, http.StatusOK)
	var bot domain.NotificationBot
	if err := json.Unmarshal(public, &bot); err != nil || bot.ID == "" || bot.OwnerID != owner ||
		bot.TenantState != domain.BotTenantAwaiting || bot.CredentialFormat != "encrypted" ||
		bytes.Contains(public, []byte(`"secret":`)) || bytes.Contains(public, []byte("lf1:")) {
		t.Fatalf("unexpected public configuration: %v", err)
	}
	if _, err := sql.NotificationBot(bot.ID); err == nil {
		t.Fatal("the notification configuration was written to SQL")
	}
	list := botPath + "?projectId=" + projectID
	var bots []domain.NotificationBot
	if err := json.Unmarshal(check(http.MethodGet, list, nil, viewerToken, http.StatusOK), &bots); err != nil ||
		len(bots) != 1 || bots[0].ID != bot.ID {
		t.Fatalf("project viewer could not inspect stored notifications: %v", err)
	}
	check(http.MethodGet, list, nil, outsiderToken, http.StatusForbidden)
	item := botPath + "/" + bot.ID
	check(http.MethodPut, botPath+"/missing", map[string]any{}, ownerToken, http.StatusNotFound)
	withUnreadableBot := func(t *testing.T, verify func()) {
		t.Helper()
		collection := db.Collection("execution_notification_bots")
		key := bson.M{"_id": bot.ID}
		var original struct {
			Payload []byte `bson:"payload"`
		}
		if err := collection.FindOne(ctx, key).Decode(&original); err != nil {
			t.Fatal(err)
		}
		if _, err := collection.UpdateOne(ctx, key, bson.M{"$set": bson.M{"payload": []byte("{")}}); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if result, err := collection.UpdateOne(ctx, key, bson.M{"$set": bson.M{"payload": original.Payload}}); err != nil || result.MatchedCount != 1 {
				t.Errorf("restore original MongoDB bot payload: %v", err)
			}
		}()
		verify()
	}
	t.Run("unreadable_catalog_preserves_configuration", func(t *testing.T) {
		withUnreadableBot(t, func() {
			for _, req := range []struct{ method, path string }{
				{http.MethodGet, list},
				{http.MethodPut, item},
				{http.MethodDelete, item},
			} {
				body := check(req.method, req.path, map[string]any{}, ownerToken, http.StatusServiceUnavailable)
				if !bytes.Contains(body, []byte("notification_catalog_unavailable")) || strings.Contains(string(body), "MongoDB") {
					t.Fatalf("leaked storage details for %s: %s", req.method, body)
				}
			}
		})
		stored, err := notices.NotificationBot(bot.ID)
		if err != nil || stored.ConfigVersion != bot.ConfigVersion || stored.CredentialVersion != bot.CredentialVersion {
			t.Fatalf("read errors changed the selected bot configuration: %v", err)
		}
	})
	for _, tc := range []struct {
		name, method, path string
		initialRole        string
		roleDuringVerify   string
		applicationID      string
	}{
		{"credential_create_rechecks_membership", http.MethodPost, botPath, domain.ProjectRoleMember, domain.ProjectRoleViewer, "revoked-create-app"},
		{"credential_rotation_rechecks_management", http.MethodPut, item, domain.ProjectRoleMaintainer, domain.ProjectRoleMember, bot.BotID},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setMemberRole := func(role string) {
				t.Helper()
				project, found := projects.Project(projectID)
				if !found {
					t.Fatal("read authoritative project membership")
				}
				project.Members = []domain.ProjectMember{
					{UserID: member, Role: role}, {UserID: viewer, Role: domain.ProjectRoleViewer},
				}
				if err := projects.PutProject(project); err != nil {
					t.Fatalf("change authoritative member role: %v", err)
				}
			}
			setMemberRole(tc.initialRole)
			t.Cleanup(func() { setMemberRole(domain.ProjectRoleMember) })
			t.Cleanup(func() { service.Interactions.RegisterChannel(stubChannel{kind: domain.BotChannelDingTalk}) })

			providerChecks := 0
			service.Interactions.RegisterChannel(notificationSaveAuthorityChannel{
				stubChannel: stubChannel{kind: domain.BotChannelDingTalk},
				onVerify: func(credential botinteraction.Credential) {
					providerChecks++
					if credential.Secret != "fixture-replacement" {
						t.Fatal("credential validation received an unexpected fixture value")
					}
					setMemberRole(tc.roleDuringVerify)
				},
			})
			request := map[string]any{
				"projectId": projectID, "name": "Changed notification", "channel": "dingtalk", "botId": tc.applicationID,
				"secret": "fixture-replacement", "tenantKey": "local-corp", "enabled": true,
			}
			if tc.method == http.MethodPut {
				request["configVersion"] = bot.ConfigVersion
			}
			response := requestWithHeaders(t, router, tc.method, tc.path, request, memberToken)
			if response.Code != http.StatusForbidden || providerChecks != 1 {
				t.Fatalf("permission changed during credential verification: status=%d provider checks=%d", response.Code, providerChecks)
			}
			current, err := notices.NotificationBots(projectID)
			if err != nil || len(current) != 1 || current[0].ID != bot.ID ||
				current[0].ConfigVersion != bot.ConfigVersion || current[0].CredentialVersion != bot.CredentialVersion || current[0].Name != bot.Name {
				t.Fatalf("denied request changed stored notification configuration: count=%d err=%v", len(current), err)
			}
			credential, err := notices.BotCredential(bot.ID)
			if err != nil || credential != "good" {
				t.Fatalf("denied request changed the stored credential: %v", err)
			}
		})
	}
	wf := domain.WorkflowDefinition{
		ID: "http-notification-workflow", Name: "Notification workflow", ProjectID: projectID, AutoSelectSandbox: true,
		Notifications: []domain.NotificationBinding{{BotID: bot.ID, Events: []string{"succeeded"}, Scope: "run"}},
	}
	check(http.MethodPut, workflowPath, wf, viewerToken, http.StatusForbidden)
	check(http.MethodPut, workflowPath, wf, memberToken, http.StatusBadRequest)
	if state, err := notices.RecordBotTenantCandidate(bot.ID, "local-corp", "fixture-receiver-event", bot.CredentialVersion); err != nil ||
		state != domain.BotTenantLocked {
		t.Fatalf("persist fixture receiver event: %v", err)
	}
	bot, err = notices.NotificationBot(bot.ID)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	binding := domain.BotUserBinding{
		ID: "fixture-binding", ConfigID: bot.ID, BotID: bot.IdentityScope(), Channel: bot.ChannelKind(),
		SenderID: "fixture-member-sender", SenderName: "Bound viewer", UserID: viewer, UpdatedAt: now,
	}
	update := map[string]any{
		"name": bot.Name, "botId": bot.BotID, "enabled": true, "targetId": binding.SenderID, "configVersion": bot.ConfigVersion,
	}
	check(http.MethodPut, item, update, memberToken, http.StatusForbidden)
	check(http.MethodPut, item, update, ownerToken, http.StatusConflict)
	bindingRevision, err := notices.RecordNotificationRecipient(ctx, bot, binding)
	if err != nil {
		t.Fatal(err)
	}
	check(http.MethodPut, item, update, ownerToken, http.StatusConflict)
	check(http.MethodPost, item+"/test", nil, ownerToken, http.StatusServiceUnavailable)
	at := now.Add(time.Millisecond)
	if err := notices.RecordVerifiedNotificationTrial(ctx, bot, bindingRevision, domain.NotificationDelivery{
		ID: "fixture-http-delivery", ProjectID: projectID, BotID: bot.ID, EventType: "test", TargetType: "single",
		TargetID: binding.SenderID, Status: "sent", PlatformMessageID: "fixture-receipt-from-local-adapter",
		SendKey: "fixture-http-intent", DeliveryGeneration: 1, SendStartedAtUS: now.UnixMicro(), SentAt: &at,
	}); err != nil {
		t.Fatal(err)
	}
	t.Run("unreadable_catalog_preserves_fixed_delivery_receipt", func(t *testing.T) {
		fixed := gin.New()
		fixed.Use((&tokenHandlers{deps: d}).userAccessAuth())
		registerFixedExecutionNotificationRoutes(fixed, &notificationHandlers{deps: d, catalog: notices, fixedStore: notices})
		const deliveryID, runID = "fixture-sent-runtime-delivery", "fixture-notification-run"
		const providerReceipt = "fixture-runtime-provider-receipt"
		// Trial verification stores its receipt on the recipient, not in the Run outbox.
		message := domain.NotificationDelivery{ID: deliveryID, ProjectID: projectID, BotID: bot.ID,
			RunID: runID, SourceType: "run", SourceID: runID, EventType: "succeeded", TargetID: binding.SenderID, TargetType: "single"}
		if _, err := db.Collection("execution_notification_deliveries").InsertOne(ctx, bson.M{
			"_id": deliveryID, "project_id": projectID, "message": message, "state": "sent", "generation": 1,
			"created_at": now, "next_attempt_at": now, "sent_at": at, "provider_message_id": providerReceipt, "receipt_source": "platform",
			"tenant": bot.TenantKey, "credential_version": bot.CredentialVersion, "binding_revision": bindingRevision, "recipient_user_id": binding.UserID,
		}); err != nil {
			t.Fatal(err)
		}
		retry := "/api/notification-deliveries/" + deliveryID + "/retry?projectId=" + projectID + "&requestId=catalog-retry&expectedGeneration=1"
		withUnreadableBot(t, func() {
			res := requestWithHeaders(t, fixed, http.MethodPost, retry, nil, ownerToken)
			if res.Code != http.StatusServiceUnavailable || !strings.Contains(res.Body.String(), "notification_catalog_unavailable") {
				t.Fatalf("fixed retry during a catalog read failure: %d %s", res.Code, res.Body.String())
			}
		})
		res := requestWithHeaders(t, fixed, http.MethodPost, retry, nil, ownerToken)
		if res.Code != http.StatusConflict {
			t.Fatalf("an already-sent delivery must remain non-retryable after recovery: %d %s", res.Code, res.Body.String())
		}
		stored, err := notices.ExecutionDelivery(ctx, projectID, deliveryID)
		if err != nil || stored.Status != "sent" || stored.DeliveryGeneration != 1 || stored.PlatformMessageID != providerReceipt {
			t.Fatalf("fixed retry changed the original provider receipt: %v", err)
		}
	})
	public = check(http.MethodPut, item, update, ownerToken, http.StatusOK)
	if err := json.Unmarshal(public, &bot); err != nil || bot.Target == nil || bot.Target.VerifiedAt == nil {
		t.Fatalf("verified target was not selected: %v", err)
	}
	check(http.MethodPut, item, update, ownerToken, http.StatusConflict)
	check(http.MethodPut, workflowPath, wf, memberToken, http.StatusOK)
	if err := notices.RevokeNotificationRecipient(ctx, bot.ID, binding.SenderID, bindingRevision, viewer); err != nil {
		t.Fatal(err)
	}
	revised, ok := workflows.Workflow(wf.ID)
	if !ok {
		t.Fatal("the workflow was not saved in MongoDB")
	}
	revised.Name = "Workflow change after revocation"
	check(http.MethodPut, workflowPath, revised, memberToken, http.StatusBadRequest)
	check(http.MethodDelete, item, nil, viewerToken, http.StatusForbidden)
	check(http.MethodDelete, item, nil, ownerToken, http.StatusOK)
	check(http.MethodPut, item, update, ownerToken, http.StatusNotFound)
}
