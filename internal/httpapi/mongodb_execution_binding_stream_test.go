// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"

	"github.com/gorilla/websocket"
	dingtalkpayload "github.com/open-dingtalk/dingtalk-stream-sdk-go/payload"
)

const dingExecutionOtherSender = "fixture-ding-other"

type dingExecutionStream struct {
	socket *websocket.Conn
	acks   chan dingtalkpayload.DataFrameResponse
}

func hasDingTalkMessageSubscription(values []dingtalkpayload.SubscriptionModel) bool {
	for _, subscription := range values {
		if subscription.Type == "CALLBACK" && subscription.Topic == dingtalkpayload.BotMessageCallbackTopic {
			return true
		}
	}
	return false
}

func (f *dingExecutionFixture) openStream(w http.ResponseWriter, request *http.Request) {
	if request.URL.Query().Get("ticket") != "binding-fixture-stream-ticket" {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	upgrader := websocket.Upgrader{}
	socket, err := upgrader.Upgrade(w, request, nil)
	if err != nil {
		return
	}
	defer socket.Close()
	stream := &dingExecutionStream{socket: socket, acks: make(chan dingtalkpayload.DataFrameResponse, 16)}
	f.mu.Lock()
	f.streamsOpened++
	f.mu.Unlock()
	f.streams <- stream
	for {
		var ack dingtalkpayload.DataFrameResponse
		if err := socket.ReadJSON(&ack); err != nil {
			return
		}
		stream.acks <- ack
	}
}

func (stream *dingExecutionStream) send(t *testing.T, ctx context.Context, frameID, messageID, sender, chatType, text string) {
	t.Helper()
	body, err := json.Marshal(map[string]any{
		"robotCode": dingExecutionFixtureApp, "senderStaffId": sender, "senderNick": "Fixture member",
		"senderCorpId": "fixture-corp", "chatbotCorpId": "fixture-corp", "msgId": messageID,
		"conversationId": "fixture-private-chat", "conversationType": chatType, "msgtype": "text",
		"text": map[string]string{"content": text},
	})
	if err != nil {
		t.Fatal(err)
	}
	frame := dingtalkpayload.DataFrame{
		SpecVersion: "1.0", Type: "CALLBACK", Time: time.Now().UnixMilli(),
		Headers: dingtalkpayload.DataFrameHeader{"topic": dingtalkpayload.BotMessageCallbackTopic, "messageId": frameID, "contentType": "application/json"},
		Data:    string(body),
	}
	if err := stream.socket.WriteMessage(websocket.TextMessage, frame.Encode()); err != nil {
		t.Fatal(err)
	}
	select {
	case ack := <-stream.acks:
		if ack.Code != http.StatusOK || ack.Headers["messageId"] != frameID {
			t.Fatalf("Stream callback %q was not acknowledged: %d", frameID, ack.Code)
		}
	case <-ctx.Done():
		t.Fatalf("Stream callback %q timed out", frameID)
	case <-time.After(6 * time.Second):
		t.Fatalf("Stream callback %q was not acknowledged", frameID)
	}
}

func (f *dingExecutionFixture) reply(t *testing.T, ctx context.Context) string {
	t.Helper()
	select {
	case text := <-f.replies:
		return text
	case <-ctx.Done():
		t.Fatal("notification receiver closed before sending a reply")
	case <-time.After(6 * time.Second):
		t.Fatal("notification receiver did not send a reply")
	}
	return ""
}

func testDingTalkExecutionBinding(t *testing.T, ctx context.Context, f *dingExecutionFixture, server, botPath string,
	owner, member, viewer, outsider *http.Cookie,
) string {
	t.Helper()
	var stream *dingExecutionStream
	select {
	case stream = <-f.streams:
	case <-ctx.Done():
		t.Fatal("DingTalk Stream did not connect")
	case <-time.After(12 * time.Second):
		t.Fatal("DingTalk Stream registration was not accepted")
	}
	stream.send(t, ctx, "binding-group-frame", "binding-group", dingExecutionFixtureTarget, "2", "绑定账号")
	stream.send(t, ctx, "binding-link-frame", "binding-link", dingExecutionFixtureTarget, "1", "绑定账号")
	message := f.reply(t, ctx)
	_, after, ok := strings.Cut(message, "https://mantis.example.invalid/bot-bind.html#request=")
	token, _, _ := strings.Cut(after, "\n")
	if !ok || len(token) != 64 {
		t.Fatal("the private Stream command did not return an opaque binding link")
	}
	call := mongoExecutionHTTPCall(t, ctx)
	challengeBody := map[string]string{"token": token}
	call(server, http.MethodPost, "/api/bot-bindings/claim", challengeBody, outsider, http.StatusForbidden, nil)
	var proof struct {
		Command string
		Status  string
	}
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
		browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-notification-binding.mjs")
		browser.Env = append(os.Environ(),
			"MANTIS_TEST_BINDING_PAGE="+server+"/bot-bind.html#request="+url.QueryEscape(token),
			"MANTIS_TEST_BINDING_LOGIN=startup-reviewer",
			"MANTIS_TEST_BINDING_PASSWORD=notification-e2e-fixture-password")
		output, err := browser.Output()
		if err != nil || json.Unmarshal(output, &proof) != nil {
			if exit, ok := err.(*exec.ExitError); ok {
				t.Fatalf("binding page sign-in/claim did not complete: %v\n%s", err, exit.Stderr)
			}
			t.Fatalf("binding page produced no browser proof: %v", err)
		}
	} else {
		call(server, http.MethodPost, "/api/bot-bindings/claim", challengeBody, member, http.StatusOK, &proof)
	}
	if proof.Status != "claimed" || !strings.HasPrefix(proof.Command, "/bind ") {
		t.Fatal("the signed browser did not receive a one-time confirmation command")
	}
	var pending struct{ Status, Command string }
	call(server, http.MethodPost, "/api/bot-bindings/status", challengeBody, member, http.StatusOK, &pending)
	if pending.Status != "claimed" || pending.Command != "" {
		t.Fatal("status exposed the browser claim command or skipped sender confirmation")
	}
	stream.send(t, ctx, "wrong-sender-frame", "wrong-sender", dingExecutionOtherSender, "1", proof.Command)
	if text := f.reply(t, ctx); !strings.Contains(text, "确认码无效") {
		t.Fatal("a different chat sender received a valid binding reply")
	}
	stream.send(t, ctx, "right-sender-frame", "right-sender", dingExecutionFixtureTarget, "1", proof.Command)
	if text := f.reply(t, ctx); !strings.Contains(text, "平台账号已绑定") {
		t.Fatal("the original private sender did not complete the account binding")
	}
	stream.send(t, ctx, "duplicate-sender-frame", "right-sender", dingExecutionFixtureTarget, "1", proof.Command)
	call(server, http.MethodPost, "/api/bot-bindings/status", challengeBody, member, http.StatusOK, &pending)
	if pending.Status != "confirmed" || pending.Command != "" {
		t.Fatal("the browser did not observe the confirmed account binding")
	}
	var rows []domain.BotUserBinding
	call(server, http.MethodGet, "/api/bot-bindings", nil, member, http.StatusOK, &rows)
	if len(rows) != 1 || rows[0].ID == "" || rows[0].TargetVerifiedAt != nil {
		t.Fatal("a newly linked account must appear once and require a trial")
	}
	var sessions struct{ Sessions []domain.BotChat }
	call(server, http.MethodGet, botPath+"/sessions", nil, owner, http.StatusOK, &sessions)
	if len(sessions.Sessions) != 1 || sessions.Sessions[0].ID != dingExecutionFixtureTarget || sessions.Sessions[0].VerifiedAt != nil {
		t.Fatal("a manager should see the current unverified private recipient")
	}
	var result, replay domain.BotChat
	path := botPath + "/targets/verify"
	input := map[string]string{"targetId": dingExecutionFixtureTarget}
	call(server, http.MethodPost, path+"?requestId=fixture-ui-trial", input, viewer, http.StatusForbidden, nil)
	trialKey := "fixture-ui-trial"
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
		browser := exec.CommandContext(ctx, "node", "../../e2e/mantis/mongodb-execution-notification-binding.mjs")
		browser.Env = append(os.Environ(), "MANTIS_TEST_BINDING_TRIAL_PAGE="+server+"/execution/#/admin/bots?project=notify-project",
			"MANTIS_TEST_BINDING_OWNER="+owner.Value)
		output, err := browser.Output()
		var trial struct {
			RequestID string
			Target    domain.BotChat
		}
		if err != nil || json.Unmarshal(output, &trial) != nil || trial.RequestID == "" {
			if exit, ok := err.(*exec.ExitError); ok {
				t.Fatalf("MUI recipient trial did not complete: %v\n%s", err, exit.Stderr)
			}
			t.Fatalf("MUI recipient trial produced no browser receipt: %v", err)
		}
		trialKey, result = trial.RequestID, trial.Target
	} else {
		call(server, http.MethodPost, path+"?requestId="+trialKey, input, owner, http.StatusOK, &result)
	}
	call(server, http.MethodPost, path+"?requestId="+url.QueryEscape(trialKey), input, owner, http.StatusOK, &replay)
	if result.VerifiedAt == nil || replay.VerifiedAt == nil || !result.VerifiedAt.Equal(*replay.VerifiedAt) {
		t.Fatal("the trial receipt did not verify the original recipient on replay")
	}
	call(server, http.MethodGet, "/api/bot-bindings", nil, member, http.StatusOK, &rows)
	if len(rows) != 1 || rows[0].TargetVerifiedAt == nil {
		t.Fatal("the account binding did not preserve the trial receipt")
	}
	f.mu.Lock()
	streams := f.streamsOpened
	f.mu.Unlock()
	if streams != 1 || len(f.replies) != 0 {
		t.Fatalf("competing receivers or duplicate Stream frame produced multiple side effects: %d sockets", streams)
	}
	t.Log("DingTalk TLS Stream, signed browser claim, original sender, trial receipt and replay verified")
	return rows[0].ID
}
