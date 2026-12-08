package httpapi

import (
	"bytes"
	"net/http/httptest"

	"github.com/gin-gonic/gin"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notification"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// stubPushChannel is a DingTalk adapter with scripted proactive sends.
type stubPushChannel struct {
	stubChannel
	mu      sync.Mutex
	results []botinteraction.SendResult
	targets []string
	onPush  func(botinteraction.OutboundMessage)
}

func (s *stubPushChannel) Push(_ context.Context, _ domain.NotificationBot, _ botinteraction.Credential, msg botinteraction.OutboundMessage) botinteraction.SendResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.targets = append(s.targets, msg.ChatID)
	if s.onPush != nil {
		s.onPush(msg)
	}
	if len(s.results) == 0 {
		return botinteraction.SendResult{Outcome: botinteraction.Delivered}
	}
	r := s.results[0]
	s.results = s.results[1:]
	return r
}

func TestPushTargetSelectionTrialSwitchAndConfirm(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	nh := &notificationHandlers{deps: &deps{repo: f.s, engine: f.e}, service: notification.New(f.s)}
	push := &stubPushChannel{stubChannel: stubChannel{botinteraction.ChannelDingTalk}}
	nh.service.Interactions.RegisterChannel(push)
	decode := func(code int, body []byte) map[string]any {
		out := map[string]any{"_code": float64(code)}
		json.Unmarshal(body, &out)
		return out
	}
	rec := cvBDirectHandlerRequest(t, f, http.MethodPost, "/api/notification-bots", map[string]any{"projectId": "platform", "name": "钉钉通知", "channel": "dingtalk", "botId": "ding-app", "secret": "good", "enabled": true, "tenantKey": "ding-corp"}, nh.bots, nil, true)
	created := decode(rec.Code, rec.Body.Bytes())
	if rec.Code != 200 {
		t.Fatalf("create = %v", created)
	}
	id := created["id"].(string)
	stored, _ := f.s.NotificationBot(id)
	if _, err := f.s.RecordBotTenantCandidate(id, "ding-corp", "e1", stored.CredentialVersion); err != nil {
		t.Fatal(err)
	}
	stored, _ = f.s.NotificationBot(id)
	bindBotTestUser(t, f.s, stored, "staff-1", f.user.ID)
	put := func(body map[string]any) map[string]any {
		t.Helper()
		current, _ := f.s.NotificationBot(id)
		req := map[string]any{"projectId": "platform", "name": "钉钉通知", "channel": "dingtalk", "botId": "ding-app", "enabled": true, "configVersion": current.ConfigVersion}
		for k, v := range body {
			req[k] = v
		}
		rec := cvBDirectHandlerRequest(t, f, http.MethodPut, "/api/notification-bots/"+id, req, nh.bot, map[string]string{"id": id}, true)
		return decode(rec.Code, rec.Body.Bytes())
	}
	rec = cvBDirectHandlerRequest(t, f, http.MethodGet, "/api/notification-bots/"+id+"/sessions", nil, nh.sessions, map[string]string{"id": id}, true)
	if out := decode(rec.Code, rec.Body.Bytes()); rec.Code != 200 || out["total"].(float64) != 1 {
		t.Fatalf("sessions = %v", out)
	}
	if out := put(map[string]any{"targetId": "stranger"}); out["code"] != "push_target_unverified" {
		t.Fatalf("unbound target = %v", out)
	}
	push.results = []botinteraction.SendResult{{Outcome: botinteraction.Unknown, SafeDetail: "钉钉返回服务端错误，送达结果未知"}}
	if out := put(map[string]any{"targetId": "staff-1"}); out["_code"].(float64) != 502 || out["code"] != "push_trial_failed" || out["outcome"] != "unknown" {
		t.Fatalf("unknown trial = %v", out)
	}
	if b, _ := f.s.NotificationBot(id); b.Target != nil {
		t.Fatal("target saved after an unknown trial")
	}
	if out := put(map[string]any{"targetId": "staff-1"}); out["_code"].(float64) != 200 {
		t.Fatalf("trial = %v", out)
	}
	bot, _ := f.s.NotificationBot(id)
	if bot.Target == nil || bot.Target.ID != "staff-1" || bot.Target.VerifiedAt == nil {
		t.Fatalf("target = %+v", bot.Target)
	}
	// Saving the same verified target again sends no new trial.
	trials := len(push.targets)
	if out := put(map[string]any{"targetId": "staff-1", "name": "钉钉通知"}); out["_code"].(float64) != 200 || len(push.targets) != trials {
		t.Fatalf("resave = %v trials %d", out, len(push.targets)-trials)
	}
	// Switching with queued notifications needs an explicit choice.
	now := time.Now().UTC()
	queued := domain.NotificationDelivery{ID: "queued", ProjectID: "platform", BotID: id, EventType: "failed", TargetID: "staff-1", TargetType: "single", Content: "x", Status: "pending", CreatedAt: now, NextAttemptAt: now.Add(time.Hour), DeliveryGeneration: 1}
	if err := f.s.CreateNotificationDelivery(queued); err != nil {
		t.Fatal(err)
	}
	bindBotTestUser(t, f.s, bot, "staff-2", f.user.ID)
	if out := put(map[string]any{"targetId": "staff-2"}); out["code"] != "pending_deliveries" || out["pending"].(float64) != 1 {
		t.Fatalf("switch without choice = %v", out)
	}
	beforeSwitch, err := f.s.NotificationBot(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.DB.Exec(`CREATE TRIGGER fail_target_switch BEFORE UPDATE OF target_id ON notification_deliveries
		WHEN OLD.id = 'queued' BEGIN SELECT RAISE(ABORT, 'fixture queue failure'); END`).Error; err != nil {
		t.Fatal(err)
	}
	switchPath := "/api/notification-bots/" + id + "?requestId=recover-target-switch"
	keyedSwitch := func(action string) *httptest.ResponseRecorder {
		t.Helper()
		req := map[string]any{"projectId": "platform", "name": bot.Name, "channel": "dingtalk", "botId": bot.BotID,
			"enabled": true, "configVersion": beforeSwitch.ConfigVersion, "targetId": "staff-2", "pendingTargetAction": action}
		return cvBDirectHandlerRequest(t, f, http.MethodPut, switchPath, req, nh.bot, map[string]string{"id": id}, true)
	}
	beforeTrial := len(push.targets)
	if result := keyedSwitch("migrate"); result.Code != 400 {
		t.Fatalf("queue write failure = %d %s", result.Code, result.Body)
	}
	afterFailure, err := f.s.NotificationBot(id)
	if err != nil || afterFailure.Target == nil || afterFailure.Target.ID != "staff-1" || afterFailure.ConfigVersion != beforeSwitch.ConfigVersion {
		t.Fatalf("queue write failure committed the new recipient or version: %+v (%v)", afterFailure.Target, err)
	}
	if item, err := f.s.NotificationDelivery("queued"); err != nil || item.TargetID != "staff-1" || item.Status != "pending" {
		t.Fatalf("queue write failure changed the original notice: %+v (%v)", item, err)
	}
	if err := f.s.DB.Exec("DROP TRIGGER fail_target_switch").Error; err != nil {
		t.Fatal(err)
	}
	accepted := keyedSwitch("migrate")
	if accepted.Code != 200 || len(push.targets) != beforeTrial+1 {
		t.Fatalf("migrate = %d %s, trial sends = %d", accepted.Code, accepted.Body, len(push.targets)-beforeTrial)
	}
	if item, _ := f.s.NotificationDelivery("queued"); item.TargetID != "staff-2" || item.Status != "pending" || item.DeliveryGeneration != 2 {
		t.Fatalf("migrated = %+v", item)
	}
	if out := put(map[string]any{"name": "之后的新名称"}); out["_code"].(float64) != 200 {
		t.Fatalf("later update = %v", out)
	}
	if replay := keyedSwitch("migrate"); replay.Code != 200 || replay.Body.String() != accepted.Body.String() {
		t.Fatalf("replay = %d %s, original = %s", replay.Code, replay.Body, accepted.Body)
	}
	if conflict := keyedSwitch("cancel"); conflict.Code != 409 || !strings.Contains(conflict.Body.String(), `"code":"CONFLICT"`) {
		t.Fatalf("changed policy = %d %s", conflict.Code, conflict.Body)
	}
	if b, _ := f.s.NotificationBot(id); b.Name != "之后的新名称" || b.ConfigVersion != beforeSwitch.ConfigVersion+2 {
		t.Fatalf("replay changed later configuration: %+v", b)
	}
	if item, _ := f.s.NotificationDelivery("queued"); item.DeliveryGeneration != 2 || len(push.targets) != beforeTrial+1 {
		t.Fatalf("replay changed delivery generation to %d or made %d sends", item.DeliveryGeneration, len(push.targets)-beforeTrial)
	}
	// Manual confirmation of an unknown outcome.
	unknown := domain.NotificationDelivery{ID: "unknown", ProjectID: "platform", BotID: id, EventType: "failed", TargetID: "staff-2", Content: "x", Status: "send_unknown", CreatedAt: now, NextAttemptAt: now}
	if err := f.s.CreateNotificationDelivery(unknown); err != nil {
		t.Fatal(err)
	}
	rec = cvBDirectHandlerRequest(t, f, http.MethodPost, "/api/notification-deliveries/unknown/confirm?projectId=platform", nil, nh.confirm, map[string]string{"deliveryId": "unknown"}, true)
	if rec.Code >= 300 {
		t.Fatalf("confirm = %d %s", rec.Code, rec.Body.String())
	}
	if item, _ := f.s.NotificationDelivery("unknown"); item.Status != "sent" || item.ReceiptSource != "manual" || item.ConfirmedBy != f.user.ID {
		t.Fatalf("confirmed = %+v", item)
	}
	rec = cvBDirectHandlerRequest(t, f, http.MethodPost, "/api/notification-deliveries/queued/confirm?projectId=platform", nil, nh.confirm, map[string]string{"deliveryId": "queued"}, true)
	if rec.Code != 409 {
		t.Fatalf("confirm pending = %d", rec.Code)
	}
	// The test button re-runs the trial.
	rec = cvBDirectHandlerRequest(t, f, http.MethodPost, "/api/notification-bots/"+id+"/test", nil, nh.test, map[string]string{"id": id}, true)
	if rec.Code != 200 || push.targets[len(push.targets)-1] != "staff-2" {
		t.Fatalf("test = %d %s", rec.Code, rec.Body.String())
	}
	keyedTest := "/api/notification-bots/" + id + "/test?requestId=lost-trial-response"
	before := len(push.targets)
	first := cvBDirectHandlerRequest(t, f, http.MethodPost, keyedTest, nil, nh.test, map[string]string{"id": id}, true)
	replay := cvBDirectHandlerRequest(t, f, http.MethodPost, keyedTest, nil, nh.test, map[string]string{"id": id}, true)
	if first.Code != 200 || replay.Code != 200 || first.Body.String() != replay.Body.String() || len(push.targets) != before+1 {
		t.Fatalf("trial replay called provider %d times: %d %s, %d %s", len(push.targets)-before, first.Code, first.Body, replay.Code, replay.Body)
	}
	if err := f.s.DB.Model(&domain.NotificationDelivery{}).Where("id = ?", "queued").Update("status", "cancelled").Error; err != nil {
		t.Fatal(err)
	}
	bot, err = f.s.NotificationBot(id)
	if err != nil {
		t.Fatal(err)
	}
	bindBotTestUser(t, f.s, bot, "staff-3", f.user.ID)
	event := domain.HubEventNotice{Source: "trial-hub", Project: "trial-project", Cursor: 1, Kind: "task_handoff", Status: "review"}
	push.onPush = func(msg botinteraction.OutboundMessage) {
		if msg.ChatID != "staff-3" {
			t.Fatalf("trial selected an unexpected target: %q", msg.ChatID)
		}
		if _, err := f.s.QueueHubEventNotice(t.Context(), bot.ProjectID, id, event); err != nil {
			t.Fatal(err)
		}
	}
	lateSwitch := func(action string) *httptest.ResponseRecorder {
		t.Helper()
		req := map[string]any{"projectId": "platform", "name": bot.Name, "channel": "dingtalk", "botId": bot.BotID,
			"enabled": true, "configVersion": bot.ConfigVersion, "targetId": "staff-3", "pendingTargetAction": action}
		path := "/api/notification-bots/" + id + "?requestId=target-switch-late-queue"
		return cvBDirectHandlerRequest(t, f, http.MethodPut, path, req, nh.bot, map[string]string{"id": id}, true)
	}
	beforeTrial = len(push.targets)
	result := lateSwitch("")
	out := decode(result.Code, result.Body.Bytes())
	if out["code"] != "pending_deliveries" || out["pending"] != float64(1) {
		t.Fatalf("queued during trial = %v", out)
	}
	push.onPush = nil
	queuedDuringTrial, err := f.s.QueueHubEventNotice(t.Context(), bot.ProjectID, id, event)
	if err != nil || queuedDuringTrial.Status != "pending" || queuedDuringTrial.TargetID != "staff-2" {
		t.Fatalf("notice queued during trial moved without approval: %q (%v)", queuedDuringTrial.TargetID, err)
	}
	if result := lateSwitch("cancel"); result.Code != 200 || len(push.targets) != beforeTrial+1 {
		t.Fatalf("approved late queue cancellation = %d %s, trial sends = %d", result.Code, result.Body, len(push.targets)-beforeTrial)
	}
	if delivery, err := f.s.NotificationDelivery(queuedDuringTrial.ID); err != nil || delivery.Status != "cancelled" {
		t.Fatalf("approved cancellation = %q (%v)", delivery.Status, err)
	}
}

func TestPushResendEndpointRequiresVerifiedOriginalSender(t *testing.T) {
	f := cvBNewHTTPFixture(t)
	nh := &notificationHandlers{deps: &deps{repo: f.s, engine: f.e}, service: notification.New(f.s)}
	push := &stubPushChannel{stubChannel: stubChannel{botinteraction.ChannelDingTalk}}
	nh.service.Interactions.RegisterChannel(push)
	bh := &botInteractionHandlers{deps: nh.deps, notifications: nh}
	rec := cvBDirectHandlerRequest(t, f, http.MethodPost, "/api/notification-bots", map[string]any{"projectId": "platform", "name": "钉钉", "channel": "dingtalk", "botId": "ding-app", "secret": "good", "enabled": true, "interactionEnabled": true, "tenantKey": "ding-corp"}, nh.bots, nil, true)
	if rec.Code != 200 {
		t.Fatal(rec.Body.String())
	}
	var created domain.NotificationBot
	json.Unmarshal(rec.Body.Bytes(), &created)
	if _, err := f.s.RecordBotTenantCandidate(created.ID, "ding-corp", "e1", created.CredentialVersion); err != nil {
		t.Fatal(err)
	}
	bot, _ := f.s.NotificationBot(created.ID)
	bindBotTestUser(t, f.s, bot, "staff-1", f.user.ID)
	item := domain.BotInteraction{ID: "expired-1", BotID: bot.ID, ProjectID: "platform", SenderID: "staff-1", Content: "进度", Reply: "答复", Status: domain.BotReplyFailed, TerminalReason: "route_expired", DeliveryGeneration: 1, SendKey: "old", CreatedAt: time.Now().UTC()}
	if err := f.s.DB.Create(&item).Error; err != nil {
		t.Fatal(err)
	}
	act := func(path string) (int, map[string]any) {
		raw, _ := json.Marshal(map[string]any{"actionKey": "key-" + path, "reason": "过期"})
		req := httptest.NewRequest(http.MethodPost, "/api/bot-interactions/expired-1/"+path, bytes.NewReader(raw))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Origin", "http://"+req.Host)
		req = authedRequest(t, req, f.user)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = req
		c.Params = gin.Params{{Key: "interactionId", Value: "expired-1"}}
		bh.act(c)
		out := map[string]any{}
		json.Unmarshal(w.Body.Bytes(), &out)
		return w.Code, out
	}
	records := func() domain.BotInteraction {
		w := cvBDirectHandlerRequest(t, f, http.MethodGet, "/api/notification-bots/"+bot.ID+"/interactions", nil, bh.records, map[string]string{"id": bot.ID}, true)
		var out struct {
			Messages []domain.BotInteraction `json:"messages"`
		}
		json.Unmarshal(w.Body.Bytes(), &out)
		return out.Messages[0]
	}
	if records().PushResendAvailable {
		t.Fatal("unverified sender offered push resend")
	}
	if code, out := act("push-resend"); code != 409 || out["code"] != "push_target_unverified" {
		t.Fatalf("unverified = %d %v", code, out)
	}
	bindBotTestUser(t, f.s, bot, "staff-2", f.user.ID)
	verifySender := func(sender string) *httptest.ResponseRecorder {
		t.Helper()
		path := "/api/notification-bots/" + bot.ID + "/targets/verify?requestId=verify-after-route-expired"
		return cvBDirectHandlerRequest(t, f, http.MethodPost, path, map[string]any{"targetId": sender}, nh.verifyTarget, map[string]string{"id": bot.ID}, true)
	}
	before := len(push.targets)
	first, replay := verifySender("staff-1"), verifySender("staff-1")
	if first.Code != 200 || replay.Code != 200 || first.Body.String() != replay.Body.String() {
		t.Fatalf("verify = %d %s, replay = %d %s", first.Code, first.Body, replay.Code, replay.Body)
	}
	if conflict := verifySender("staff-2"); conflict.Code != 409 || !strings.Contains(conflict.Body.String(), `"code":"CONFLICT"`) {
		t.Fatalf("same request for another sender = %d %s", conflict.Code, conflict.Body)
	}
	if len(push.targets) != before+1 || push.targets[before] != "staff-1" {
		t.Fatalf("unexpected trial sends = %v", push.targets[before:])
	}
	if stored, err := f.s.NotificationBot(bot.ID); err != nil || stored.Target != nil {
		t.Fatalf("verify changed the configured notification target: %+v (%v)", stored.Target, err)
	}
	if !records().PushResendAvailable {
		t.Fatal("verified sender not offered push resend")
	}
	if code, out := act("resend"); code != 409 || out["code"] != "route_expired" {
		t.Fatalf("plain resend = %d %v", code, out)
	}
	code, out := act("push-resend")
	if code != 200 || out["sendRoute"] != "push" || out["status"] != domain.BotReady {
		t.Fatalf("push resend = %d %v", code, out)
	}
	stored, _ := f.s.BotInteraction("expired-1")
	if stored.DeliveryGeneration != 2 || stored.SendKey == "old" || stored.ResentBy != f.user.ID {
		t.Fatalf("stored = %+v", stored)
	}
}

// A Feishu action card click by the notification recipient approves the
// waiting node with the recipient's platform identity; a second click on the
// same card reports it as handled.
func TestFeishuCardClickApprovesWaitingNode(t *testing.T) {
	s, h, bot := botFixture(t)
	bot.ID, bot.BotID, bot.Channel, bot.TenantKey, bot.TenantState = "b-feishu-card", "cli_card", domain.BotChannelFeishu, "tk", domain.BotTenantLocked
	if err := s.SaveNotificationBot(bot, "secret"); err != nil {
		t.Fatal(err)
	}
	bot, _ = s.NotificationBot(bot.ID)
	bindBotTestUser(t, s, bot, "ou-member", 43)
	run := domain.Run{ID: "feishu-card-run", Status: "waiting", WorkflowID: "wf", ExecutionContext: domain.TelemetryContext{ProjectID: "p"}, WorkflowSnapshot: domain.WorkflowDefinition{ID: "wf", ProjectID: "p", Nodes: []domain.WorkflowNode{{ID: "gate", Type: "human", Name: "人工确认"}}}, Nodes: map[string]*domain.NodeRun{"gate": {NodeID: "gate", Status: "waiting_approval", Attempt: 1}}}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	delivery := domain.NotificationDelivery{ID: "d-feishu", BotID: bot.ID, ProjectID: "p", RunID: run.ID, NodeID: "gate", SourceName: "人工确认", EventType: "waiting", Attempt: 1, TargetID: "ou-member", TargetType: "single", Status: "sent", CreatedAt: time.Now().UTC()}
	if err := s.CreateNotificationDelivery(delivery); err != nil {
		t.Fatal(err)
	}
	card := h.notifications.service.Interactions.PushCardFor(delivery, "需求：登录优化\nLOOP：交付", "https://platform.example/#/runs/"+run.ID)
	if card == nil || card.Title != "登录优化" || len(card.Actions) == 0 || card.Actions[0].Key != "approve" {
		t.Fatalf("card = %+v", card)
	}
	item := domain.BotInteraction{DeliveryID: delivery.ID, Action: "approve", SenderID: "ou-member"}
	conv := domain.BotConversation{ChatID: "ou-member", ChatType: "single"}
	reply, err := h.handleBotCardAction(context.Background(), bot, item, conv)
	if err != nil || !strings.Contains(reply, "操作已完成") {
		t.Fatal(reply, err)
	}
	updated, _ := s.RunState(run.ID)
	if updated.Nodes["gate"].Status != "succeeded" {
		t.Fatalf("node = %s", updated.Nodes["gate"].Status)
	}
	if reply, _ := h.handleBotCardAction(context.Background(), bot, item, conv); !strings.Contains(reply, "过期") {
		t.Fatalf("second click = %q", reply)
	}
	if h.notifications.service.Interactions.PushCardFor(delivery, "", "") != nil {
		t.Fatal("card offered after the node moved on")
	}
}
