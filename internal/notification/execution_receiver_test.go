// SPDX-License-Identifier: GPL-3.0-only

package notification

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
)

func receiverFixtureBot() domain.NotificationBot {
	return domain.NotificationBot{ID: "bot-config-fixture", ProjectID: "project-fixture", BotID: "app-fixture",
		Channel: domain.BotChannelDingTalk, Enabled: true, InteractionEnabled: true, SecretConfigured: true,
		CredentialVersion: 1, TenantState: domain.BotTenantLocked, TenantKey: "tenant-fixture"}
}

func receiverFixtureEvent(bot domain.NotificationBot) botinteraction.InboundEvent {
	return botinteraction.InboundEvent{
		Channel: bot.ChannelKind(), AppID: bot.BotID, TenantKey: bot.TenantKey,
		EventID: "event-fixture", MessageID: "message-fixture", SenderID: "staff-fixture", ChatID: "chat-fixture",
		ChatType: "single", MsgType: "text", Text: "绑定账号", Route: botinteraction.ReplyRoute{Webhook: "fixture-unused-secret-route"},
	}
}

func TestExecutionReceiverOnlyRecognizesPrivateBindingCommands(t *testing.T) {
	bot := receiverFixtureBot()
	for _, row := range []struct {
		input, action, code string
	}{
		{"绑定账号", "begin", ""}, {"/bind", "begin", ""},
		{" /bind  Aa19_B-4 ", "confirm", "Aa19_B-4"},
		{"/unbind", "revoke", ""}, {"解除绑定", "revoke", ""},
		{"/bind abcd trailing text", "discover", ""}, {"/bind untrusted:token", "discover", ""},
		{"ordinary conversation", "discover", ""}, {strings.Repeat("a", 700), "discover", ""},
	} {
		ev := receiverFixtureEvent(bot)
		ev.Text = row.input
		parsed, ok := executionBindingEvent(bot, ev)
		if !ok || parsed.Operation != row.action || parsed.Code != row.code || parsed.SenderID != ev.SenderID ||
			parsed.TenantKey != ev.TenantKey || parsed.MessageID != ev.MessageID {
			t.Fatal("private callback was not reduced to the requested binding operation")
		}
	}
	for _, change := range []func(*botinteraction.InboundEvent){
		func(ev *botinteraction.InboundEvent) { ev.ChatType = "group" },
		func(ev *botinteraction.InboundEvent) { ev.MsgType = "image" },
		func(ev *botinteraction.InboundEvent) { ev.AppID = "foreign-app" },
		func(ev *botinteraction.InboundEvent) { ev.Channel = domain.BotChannelWeCom },
		func(ev *botinteraction.InboundEvent) { ev.TenantKey = "" },
		func(ev *botinteraction.InboundEvent) { ev.SenderID = "staff\nfixture" },
		func(ev *botinteraction.InboundEvent) { ev.Action = "approval" },
	} {
		ev := receiverFixtureEvent(bot)
		change(&ev)
		if parsed, ok := executionBindingEvent(bot, ev); ok || parsed.Operation != "" {
			t.Fatal("out-of-scope callback reached the binding store")
		}
	}
}

type testExecutionReceiverStore struct {
	bot       domain.NotificationBot
	changes   []string
	mu        sync.Mutex
	reply     notificationstore.ExecutionBindingReply
	denyReply bool
	released  chan struct{}
}

func (s *testExecutionReceiverStore) ListExecutionReceivers(context.Context) ([]domain.NotificationBot, error) {
	return []domain.NotificationBot{s.bot}, nil
}

func (s *testExecutionReceiverStore) ClaimExecutionReceiver(_ context.Context, candidate domain.NotificationBot, owner string) (*notificationstore.ExecutionReceiverLease, error) {
	return &notificationstore.ExecutionReceiverLease{Bot: candidate, Secret: "fixture-private-key", Slot: candidate.ReceiveSlot(),
		Owner: owner, Epoch: 1, Until: time.Now().Add(time.Minute)}, nil
}

func (s *testExecutionReceiverStore) RenewExecutionReceiver(_ context.Context, _ notificationstore.ExecutionReceiverLease, state string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if state != "" {
		s.changes = append(s.changes, state)
	}
	return true, nil
}

func (s *testExecutionReceiverStore) ReleaseExecutionReceiver(context.Context, notificationstore.ExecutionReceiverLease) error {
	close(s.released)
	return nil
}

func (s *testExecutionReceiverStore) CheckExecutionReceiver(_ context.Context, _ notificationstore.ExecutionReceiverLease, remaining time.Duration) error {
	if s.denyReply || remaining <= 0 {
		return notificationstore.ErrReceiverLease
	}
	return nil
}

func (s *testExecutionReceiverStore) ApplyExecutionBindingEvent(_ context.Context, _ notificationstore.ExecutionReceiverLease, ev notificationstore.ExecutionBindingEvent) (notificationstore.ExecutionBindingReply, error) {
	if ev.ApplicationID != s.bot.BotID || ev.TenantKey != s.bot.TenantKey || ev.Operation != "begin" {
		return notificationstore.ExecutionBindingReply{}, errors.New("unexpected binding operation")
	}
	return s.reply, nil
}

type testExecutionBindingChannel struct {
	connect func(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.InboundSink) (botinteraction.Conn, error)
	executionPushFunc
}

func (s testExecutionBindingChannel) Kind() string { return domain.BotChannelDingTalk }
func (s testExecutionBindingChannel) Verify(context.Context, domain.NotificationBot, botinteraction.Credential) (botinteraction.Verification, error) {
	return botinteraction.Verification{}, nil
}
func (s testExecutionBindingChannel) Connect(ctx context.Context, bot domain.NotificationBot, credentials botinteraction.Credential, sink botinteraction.InboundSink) (botinteraction.Conn, error) {
	return s.connect(ctx, bot, credentials, sink)
}
func (s testExecutionBindingChannel) Channel(domain.NotificationBot) (botinteraction.Channel, error) {
	return s, nil
}

type testExecutionBindingConn struct {
	closeOnce sync.Once
	done      chan struct{}
}

func (c *testExecutionBindingConn) Done() <-chan struct{} { return c.done }
func (c *testExecutionBindingConn) Close() error {
	c.closeOnce.Do(func() { close(c.done) })
	return nil
}
func (c *testExecutionBindingConn) Reply(context.Context, botinteraction.OutboundMessage) botinteraction.SendResult {
	panic("execution binding used an inbound reply route")
}

func TestExecutionReceiverReconnectsAndSendsOnlyPrivateFencedReply(t *testing.T) {
	t.Setenv("AGENTFLOW_PUBLIC_URL", "https://mantis.example.invalid")
	token := strings.Repeat("a", 64)
	store := &testExecutionReceiverStore{bot: receiverFixtureBot(), released: make(chan struct{}),
		reply: notificationstore.ExecutionBindingReply{Kind: "link", Token: token}}
	replies := make(chan botinteraction.OutboundMessage, 1)
	attempts := 0
	channels := testExecutionBindingChannel{
		connect: func(ctx context.Context, bot domain.NotificationBot, credential botinteraction.Credential, sink botinteraction.InboundSink) (botinteraction.Conn, error) {
			attempts++
			if credential.Secret != "fixture-private-key" {
				t.Error("receiver did not use the leased credential")
			}
			conn := &testExecutionBindingConn{done: make(chan struct{})}
			if attempts == 1 {
				_ = conn.Close()
				return conn, nil
			}
			ack, err := sink(ctx, receiverFixtureEvent(bot))
			if err != nil || !ack.Accepted {
				t.Error("reconnected private callback was not accepted")
			}
			return conn, nil
		},
		executionPushFunc: func(_ context.Context, _ domain.NotificationBot, credential botinteraction.Credential, message botinteraction.OutboundMessage) botinteraction.SendResult {
			if credential.Secret != "fixture-private-key" {
				t.Error("binding reply did not use the fenced adapter credential")
			}
			replies <- message
			return botinteraction.SendResult{Outcome: botinteraction.Delivered}
		},
	}
	receiver, err := NewExecutionReceiver(store, channels)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithTimeout(t.Context(), 4*time.Second)
	defer stop()
	go receiver.Run(ctx)
	select {
	case reply := <-replies:
		if reply.ChatID != "staff-fixture" || reply.ChatType != "single" || len(reply.SendKey) != 32 ||
			reply.Route != (botinteraction.ReplyRoute{}) || !strings.Contains(reply.Text, "https://mantis.example.invalid/bot-bind.html#request="+token) {
			t.Error("binding link did not stay on the private recipient's scoped push")
		}
	case <-ctx.Done():
		t.Error("receiver did not reconnect with a private binding response")
	}
	stop()
	select {
	case <-store.released:
	case <-time.After(2 * time.Second):
		t.Fatal("receiver shutdown did not release its lease")
	}
	store.mu.Lock()
	defer store.mu.Unlock()
	if !strings.HasPrefix(strings.Join(store.changes, ","), "connecting,connected,reconnecting,connecting") {
		t.Fatalf("unexpected connection state transitions: %v", store.changes)
	}
}

func TestExecutionReceiverLeaseLossDropsBindingReply(t *testing.T) {
	bot := receiverFixtureBot()
	store := &testExecutionReceiverStore{bot: bot, denyReply: true}
	channels := testExecutionBindingChannel{executionPushFunc: func(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.OutboundMessage) botinteraction.SendResult {
		t.Error("lost lease still sent a private link")
		return botinteraction.SendResult{}
	}}
	receiver, err := NewExecutionReceiver(store, channels)
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	reserved := make(chan struct{}, 1)
	replies := make(chan bindingReply, 1)
	reserved <- struct{}{}
	replies <- bindingReply{target: "recipient", text: "private link"}
	done := make(chan struct{})
	go func() {
		defer close(done)
		receiver.sendBindingReplies(ctx, notificationstore.ExecutionReceiverLease{Bot: bot}, replies, reserved)
	}()
	t.Cleanup(func() { stop(); <-done })
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for len(reserved) > 0 {
		select {
		case <-deadline.C:
			t.Fatal("stale reply was not discarded")
		case <-time.After(time.Millisecond):
		}
	}
}

func TestExecutionReceiverWithoutPublicURLRepliesWithSetupHint(t *testing.T) {
	t.Setenv("AGENTFLOW_PUBLIC_URL", "")
	receiver, err := NewExecutionReceiver(&testExecutionReceiverStore{}, testExecutionBindingChannel{})
	if err != nil {
		t.Fatal(err)
	}
	token := strings.Repeat("f", 64)
	hint := receiver.bindingReplyText(notificationstore.ExecutionBindingReply{Kind: "link", Token: token})
	if hint == "" || !strings.Contains(hint, "对外访问地址") || strings.Contains(hint, token) {
		t.Fatal("missing public address exposed a token or omitted the setup advice")
	}
}
