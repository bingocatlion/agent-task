// SPDX-License-Identifier: GPL-3.0-only

package notification

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
)

type executionWorkerOutbox struct {
	item           domain.NotificationDelivery
	bot            domain.NotificationBot
	claimed        bool
	begun          bool
	finished       bool
	stopBeforeSend bool
	changeIntent   func(*notificationstore.ExecutionSendIntent)
	result         notificationstore.ExecutionSendResult
}

func newExecutionWorkerOutbox(id, channel string) *executionWorkerOutbox {
	now := time.Now().UTC()
	lease := now.Add(time.Minute)
	item := domain.NotificationDelivery{
		ID: id, ProjectID: "fixture-project", RunID: "fixture-run", BotID: id + "-cfg",
		SourceType: "run", SourceID: "fixture-run", NodeID: "approval", EventType: "waiting",
		TargetType: "single", TargetID: "fixture-recipient", Content: "### Gate waiting\n\n" + domain.NotificationURLMarker,
		Status: notificationstore.DeliverySending, Attempts: 1, DeliveryGeneration: 1, LeaseUntil: &lease,
	}
	return &executionWorkerOutbox{item: item, bot: domain.NotificationBot{
		ID: item.BotID, ProjectID: item.ProjectID, BotID: id + "-app", Channel: channel,
		Enabled: true, TenantState: domain.BotTenantLocked, TenantKey: "fixture-enterprise", CredentialVersion: 1,
		Target: &domain.BotChat{ID: item.TargetID, Type: "single", VerifiedAt: &now},
	}}
}

func (s *executionWorkerOutbox) ClaimExecutionDelivery(_ context.Context, token string) (*domain.NotificationDelivery, error) {
	if s.claimed {
		return nil, nil
	}
	s.claimed = true
	s.item.LeaseToken = token
	item := s.item
	return &item, nil
}

func (s *executionWorkerOutbox) BeginExecutionDelivery(_ context.Context, claim domain.NotificationDelivery) (*notificationstore.ExecutionSendIntent, error) {
	if !s.claimed || s.begun || claim.ID != s.item.ID || claim.LeaseToken != s.item.LeaseToken {
		return nil, errors.New("begin did not hold the current fixture claim")
	}
	s.begun = true
	if s.stopBeforeSend {
		return nil, nil
	}
	claim.SendKey = "stable-fixture-send-key"
	claim.SendStartedAtUS = time.Now().UTC().UnixMicro()
	intent := &notificationstore.ExecutionSendIntent{Delivery: claim, Bot: s.bot, Secret: "fixture-channel-secret"}
	if s.changeIntent != nil {
		s.changeIntent(intent)
	}
	return intent, nil
}

func (s *executionWorkerOutbox) FinishExecutionDelivery(ctx context.Context, intent notificationstore.ExecutionSendIntent, result notificationstore.ExecutionSendResult) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.begun || s.finished || intent.Delivery.ID != s.item.ID ||
		intent.Delivery.LeaseToken != s.item.LeaseToken || intent.Delivery.SendKey != "stable-fixture-send-key" {
		return errors.New("receipt did not match the committed send intent")
	}
	s.finished = true
	s.result = result
	return nil
}

type executionPushTransport func(*http.Request) (*http.Response, error)

func (f executionPushTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type executionPushFunc func(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.OutboundMessage) botinteraction.SendResult

func (f executionPushFunc) Push(ctx context.Context, bot domain.NotificationBot, credential botinteraction.Credential, message botinteraction.OutboundMessage) botinteraction.SendResult {
	return f(ctx, bot, credential, message)
}

func TestExecutionWorkerProviderReceiptsAndSafeRetries(t *testing.T) {
	t.Setenv("AGENTFLOW_PUBLIC_URL", "https://mantis.example.invalid/")
	const link = "https://mantis.example.invalid/execution/#/runs/fixture-run?project=fixture-project"
	for n, tc := range []struct {
		name, channel string
		status        int
		answer        string
		want, receipt string
		attempts      int
	}{
		{"DingTalk accepted", domain.BotChannelDingTalk, http.StatusOK, `{"processQueryKey":"ding-receipt"}`, notificationstore.DeliverySent, "ding-receipt", 1},
		{"DingTalk throttled", domain.BotChannelDingTalk, http.StatusTooManyRequests, `{}`, notificationstore.DeliveryPending, "", 1},
		{"DingTalk exhausted", domain.BotChannelDingTalk, http.StatusTooManyRequests, `{}`, notificationstore.DeliveryFailed, "", 5},
		{"DingTalk refused recipient", domain.BotChannelDingTalk, http.StatusOK, `{"processQueryKey":"irrelevant","invalidStaffIdList":["fixture-recipient"]}`, notificationstore.DeliveryTargetUnavailable, "", 1},
		{"DingTalk uncertain", domain.BotChannelDingTalk, http.StatusBadGateway, `{"message":"fixture-channel-secret"}`, notificationstore.DeliveryUnknown, "", 1},
		{"Feishu accepted", domain.BotChannelFeishu, http.StatusOK, `{"code":0,"data":{"message_id":"feishu-receipt"}}`, notificationstore.DeliverySent, "feishu-receipt", 1},
		{"Feishu throttled", domain.BotChannelFeishu, http.StatusOK, `{"code":99991400,"msg":"throttled"}`, notificationstore.DeliveryPending, "", 1},
		{"Feishu uncertain", domain.BotChannelFeishu, http.StatusOK, `{"code":502,"msg":"fixture-channel-secret"}`, notificationstore.DeliveryUnknown, "", 1},
		{"Feishu accepted without receipt", domain.BotChannelFeishu, http.StatusOK, `{"code":0,"data":{}}`, notificationstore.DeliveryUnknown, "", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outbox := newExecutionWorkerOutbox("execution-worker-"+strconv.Itoa(n), tc.channel)
			outbox.item.Attempts = tc.attempts
			pushes := 0
			transport := executionPushTransport(func(req *http.Request) (*http.Response, error) {
				if !outbox.begun || req.Method != http.MethodPost || req.URL.Scheme != "https" {
					t.Fatal("provider request did not follow the durable intent or use HTTPS")
				}
				status, answer := http.StatusOK, "{}"
				reply := func() (*http.Response, error) {
					return &http.Response{
						StatusCode: status, Request: req, Header: http.Header{"Content-Type": {"application/json"}},
						Body: io.NopCloser(strings.NewReader(answer)),
					}, nil
				}
				switch req.URL.Hostname() + req.URL.Path {
				case "api.dingtalk.com/v1.0/oauth2/accessToken", "open.feishu.cn/open-apis/auth/v3/tenant_access_token/internal":
					var body map[string]string
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
						t.Fatal(err)
					}
					app, secret := body["appKey"], body["appSecret"]
					answer = `{"accessToken":"fixture-provider-token","expireIn":7200}`
					if tc.channel == domain.BotChannelFeishu {
						app, secret = body["app_id"], body["app_secret"]
						answer = `{"code":0,"tenant_access_token":"fixture-provider-token","expire":7200}`
					}
					if app != outbox.bot.BotID || secret != "fixture-channel-secret" {
						t.Fatal("provider login did not use the committed bot credential")
					}
					return reply()
				case "api.dingtalk.com/v1.0/robot/oToMessages/batchSend":
					var body struct {
						RobotCode string   `json:"robotCode"`
						UserIDs   []string `json:"userIds"`
						MsgKey    string   `json:"msgKey"`
						MsgParam  string   `json:"msgParam"`
					}
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
						t.Fatal(err)
					}
					if len(body.UserIDs) != 1 || body.UserIDs[0] != outbox.item.TargetID || body.RobotCode != outbox.bot.BotID ||
						body.MsgKey != "sampleText" || !strings.Contains(body.MsgParam, link) || !strings.Contains(body.MsgParam, "Gate waiting") ||
						req.Header.Get("x-acs-dingtalk-access-token") != "fixture-provider-token" {
						t.Fatal("DingTalk sent an unexpected target, message or token")
					}
				case "open.feishu.cn/open-apis/im/v1/messages":
					var body struct {
						ReceiveID string `json:"receive_id"`
						UUID      string `json:"uuid"`
						MsgType   string `json:"msg_type"`
						Content   string `json:"content"`
					}
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
						t.Fatal(err)
					}
					if body.ReceiveID != outbox.item.TargetID || body.UUID != "stable-fixture-send-key" || body.MsgType != "text" ||
						req.URL.Query().Get("receive_id_type") != "open_id" || !strings.Contains(body.Content, link) {
						t.Fatal("Feishu did not send the persisted UUID and scoped private message")
					}
				default:
					t.Fatalf("unexpected provider request path %s", req.URL.Path)
				}
				pushes++
				status, answer = tc.status, tc.answer
				return reply()
			})
			channels := botinteraction.NewExecutionChannelsWithHTTPClient(&http.Client{Transport: transport})
			worker, err := NewExecutionWorker(outbox, channels)
			if err != nil {
				t.Fatal(err)
			}
			if processed, err := worker.ProcessOne(t.Context()); err != nil || !processed {
				t.Fatalf("outbox processing failed: processed=%v error=%v", processed, err)
			}
			result := outbox.result
			if pushes != 1 || !outbox.finished || result.Status != tc.want || result.ProviderMessageID != tc.receipt ||
				strings.Contains(result.Detail, "fixture-channel-secret") ||
				(result.RetryAfter > 0) != (tc.want == notificationstore.DeliveryPending) {
				t.Fatalf("wrong send evidence for this outcome: sends=%d status=%q", pushes, result.Status)
			}
			if processed, err := worker.ProcessOne(t.Context()); err != nil || processed || pushes != 1 {
				t.Fatalf("worker sent without a new claim: processed=%v error=%v", processed, err)
			}
		})
	}
}

func TestExecutionWorkerSettlesOnlyMatchingIntent(t *testing.T) {
	for _, tc := range []struct {
		name         string
		configure    func(*executionWorkerOutbox)
		shouldFinish bool
		wantStatus   string
		wantError    bool
	}{
		{"expired before intent", func(s *executionWorkerOutbox) { s.stopBeforeSend = true }, false, "", false},
		{"mismatched generation", func(s *executionWorkerOutbox) {
			s.changeIntent = func(intent *notificationstore.ExecutionSendIntent) { intent.Delivery.DeliveryGeneration++ }
		}, false, "", true},
		{"wrong project", func(s *executionWorkerOutbox) { s.bot.ProjectID = "foreign-project" }, true, notificationstore.DeliveryTargetUnavailable, false},
		{"different target", func(s *executionWorkerOutbox) { s.bot.Target.ID = "foreign-recipient" }, true, notificationstore.DeliveryTargetUnavailable, false},
		{"unsupported channel", func(s *executionWorkerOutbox) { s.bot.Channel = domain.BotChannelWeCom }, true, notificationstore.DeliveryFailed, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outbox := newExecutionWorkerOutbox("execution-worker-scope", domain.BotChannelDingTalk)
			tc.configure(outbox)
			worker, err := NewExecutionWorker(outbox, executionPushFunc(func(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.OutboundMessage) botinteraction.SendResult {
				t.Fatal("invalid intent reached a notification provider")
				return botinteraction.SendResult{}
			}))
			if err != nil {
				t.Fatal(err)
			}
			processed, err := worker.ProcessOne(t.Context())
			if !processed || (err != nil) != tc.wantError || outbox.finished != tc.shouldFinish || outbox.result.Status != tc.wantStatus {
				t.Fatalf("intent result: processed=%v status=%q finished=%v error=%v", processed, outbox.result.Status, outbox.finished, err)
			}
		})
	}
}

func TestExecutionWorkerFinishesConfirmedReceiptAfterShutdown(t *testing.T) {
	outbox := newExecutionWorkerOutbox("execution-worker-receipt", domain.BotChannelDingTalk)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	worker, err := NewExecutionWorker(outbox, executionPushFunc(func(ctx context.Context, _ domain.NotificationBot, _ botinteraction.Credential, _ botinteraction.OutboundMessage) botinteraction.SendResult {
		if deadline, ok := ctx.Deadline(); !ok || !outbox.begun || deadline.After(*outbox.item.LeaseUntil) {
			t.Fatal("provider deadline was not bounded by the committed send lease")
		}
		stop()
		return botinteraction.SendResult{Outcome: botinteraction.Delivered, PlatformMessageID: "receipt-before-shutdown"}
	}))
	if err != nil {
		t.Fatal(err)
	}
	if processed, err := worker.ProcessOne(ctx); !processed || err != nil || !outbox.finished ||
		outbox.result.Status != notificationstore.DeliverySent || outbox.result.ProviderMessageID != "receipt-before-shutdown" {
		t.Fatalf("shutdown lost the positive provider receipt: processed=%v error=%v", processed, err)
	}
}
