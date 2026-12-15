// SPDX-License-Identifier: GPL-3.0-only

package notification

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
	"unicode"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
)

const (
	executionReceiverScan    = 2 * time.Second
	executionReceiverRenew   = 8 * time.Second
	executionReceiverReply   = 10 * time.Second
	executionReceiverBackoff = 30 * time.Second
	executionReceiverQueue   = 24
)

type ExecutionReceiverChannels interface {
	ExecutionSender
	Channel(domain.NotificationBot) (botinteraction.Channel, error)
}

type ExecutionReceiver struct {
	store     notificationstore.ExecutionReceiverStore
	channels  ExecutionReceiverChannels
	publicURL string
}

func NewExecutionReceiver(store notificationstore.ExecutionReceiverStore, channels ExecutionReceiverChannels) (*ExecutionReceiver, error) {
	if store == nil || channels == nil {
		return nil, errors.New("execution notification receiver requires a store and channel adapters")
	}
	// The normalizer preserves an explicit loopback address for local testing.
	address, _ := domain.NormalizePublicURL(os.Getenv("AGENTFLOW_PUBLIC_URL"))
	return &ExecutionReceiver{store: store, channels: channels, publicURL: address}, nil
}

type activeExecutionReceiver struct {
	config domain.NotificationBot
	stop   context.CancelFunc
	done   <-chan struct{}
}

// Run maintains one local connection attempt for each available app slot.
// The database's epoch and receiver lease arbitrate across processes.
func (r *ExecutionReceiver) Run(ctx context.Context) {
	run, stop := context.WithCancel(ctx)
	ticker := time.NewTicker(executionReceiverScan)
	defer ticker.Stop()
	var receivers sync.WaitGroup
	defer func() {
		stop()
		receivers.Wait()
	}()
	active := map[string]activeExecutionReceiver{}
	for run.Err() == nil {
		configs, err := r.store.ListExecutionReceivers(run)
		if err == nil {
			r.refreshReceivers(run, configs, active, &receivers)
		} else if run.Err() == nil {
			log.Print("MongoDB execution notification receiver could not read available configurations")
		}
		select {
		case <-run.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *ExecutionReceiver) refreshReceivers(ctx context.Context, configs []domain.NotificationBot,
	active map[string]activeExecutionReceiver, receivers *sync.WaitGroup,
) {
	wanted := make(map[string]domain.NotificationBot, len(configs))
	for _, config := range configs {
		if supportedExecutionBindingChannel(config.ChannelKind()) && config.Enabled && config.InteractionEnabled && config.SecretConfigured &&
			config.ID != "" && config.ProjectID != "" && config.BotID != "" && config.CredentialVersion > 0 {
			wanted[config.ReceiveSlot()] = config
		}
	}
	for slot, current := range active {
		select {
		case <-current.done:
			delete(active, slot)
			continue
		default:
		}
		next, present := wanted[slot]
		if !present || !sameExecutionReceiver(current.config, next) {
			current.stop()
		}
		// Wait for the old socket and all replies to stop before trying a
		// replacement for this slot.
		delete(wanted, slot)
	}
	for slot, config := range wanted {
		local, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		active[slot] = activeExecutionReceiver{config: config, stop: cancel, done: done}
		receivers.Go(func() {
			defer close(done)
			defer cancel()
			r.receive(local, config)
		})
	}
}

func sameExecutionReceiver(before, next domain.NotificationBot) bool {
	return before.ID == next.ID && before.ProjectID == next.ProjectID && before.BotID == next.BotID &&
		before.ChannelKind() == next.ChannelKind() && before.CredentialVersion == next.CredentialVersion
}

func supportedExecutionBindingChannel(channel string) bool {
	return channel == domain.BotChannelDingTalk || channel == domain.BotChannelFeishu
}

func (r *ExecutionReceiver) receive(ctx context.Context, config domain.NotificationBot) {
	channel, err := r.channels.Channel(config)
	if err != nil {
		return
	}
	owner := rand.Text()
	lease, err := r.store.ClaimExecutionReceiver(ctx, config, owner)
	if err != nil || lease == nil {
		return
	}
	if lease.Owner != owner || lease.Epoch <= 0 || lease.Slot != config.ReceiveSlot() ||
		!sameExecutionReceiver(config, lease.Bot) || strings.TrimSpace(lease.Secret) == "" {
		return
	}
	run, stop := context.WithCancel(ctx)
	var background sync.WaitGroup
	defer func() {
		stop()
		background.Wait()
		release, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = r.store.ReleaseExecutionReceiver(release, *lease)
	}()
	replies := make(chan bindingReply, executionReceiverQueue)
	reserved := make(chan struct{}, executionReceiverQueue)
	background.Go(func() { r.renewReceiver(run, stop, *lease) })
	background.Go(func() { r.sendBindingReplies(run, *lease, replies, reserved) })
	accept := func(persist context.Context, event botinteraction.InboundEvent) (botinteraction.InboundAck, error) {
		if err := run.Err(); err != nil {
			return botinteraction.InboundAck{}, err
		}
		return r.acceptBindingEvent(persist, *lease, event, replies, reserved)
	}
	credential := botinteraction.Credential{Secret: lease.Secret}
	backoff := time.Second
	for run.Err() == nil {
		if !r.receiverState(run, *lease, "connecting") {
			return
		}
		conn, err := channel.Connect(run, lease.Bot, credential, accept)
		if err == nil && conn != nil {
			connectedAt := time.Now()
			if !r.receiverState(run, *lease, "connected") {
				_ = conn.Close()
				return
			}
			select {
			case <-run.Done():
				_ = conn.Close()
				return
			case <-conn.Done():
				_ = conn.Close()
			}
			if time.Since(connectedAt) >= executionReceiverRenew {
				backoff = time.Second
			}
		}
		if !r.receiverState(run, *lease, "reconnecting") {
			return
		}
		timer := time.NewTimer(backoff)
		select {
		case <-run.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		backoff = min(2*backoff, executionReceiverBackoff)
	}
}

func (r *ExecutionReceiver) renewReceiver(ctx context.Context, stop context.CancelFunc, lease notificationstore.ExecutionReceiverLease) {
	ticker := time.NewTicker(executionReceiverRenew)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if !r.receiverState(ctx, lease, "") {
				stop()
				return
			}
		}
	}
}

func (r *ExecutionReceiver) receiverState(ctx context.Context, lease notificationstore.ExecutionReceiverLease, state string) bool {
	if ctx.Err() != nil {
		return false
	}
	refresh, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	owned, err := r.store.RenewExecutionReceiver(refresh, lease, state)
	return err == nil && owned
}

type bindingReply struct {
	target  string
	sendKey string
	text    string
}

func (r *ExecutionReceiver) acceptBindingEvent(ctx context.Context, lease notificationstore.ExecutionReceiverLease, inbound botinteraction.InboundEvent,
	replies chan<- bindingReply, reserved chan struct{},
) (botinteraction.InboundAck, error) {
	ev, ok := executionBindingEvent(lease.Bot, inbound)
	if !ok {
		return botinteraction.InboundAck{Ignored: "out_of_scope"}, nil
	}
	select {
	case reserved <- struct{}{}:
	case <-ctx.Done():
		return botinteraction.InboundAck{}, ctx.Err()
	default:
		return botinteraction.InboundAck{}, errors.New("notification binding replies are temporarily busy")
	}
	result, err := r.store.ApplyExecutionBindingEvent(ctx, lease, ev)
	if err != nil {
		<-reserved
		return botinteraction.InboundAck{}, err
	}
	if text := r.bindingReplyText(result); text != "" {
		replyKey := sha256.Sum256([]byte(lease.Slot + "\x00" + ev.TenantKey + "\x00" + ev.MessageID))
		replies <- bindingReply{target: ev.SenderID, sendKey: hex.EncodeToString(replyKey[:16]), text: text}
		return botinteraction.InboundAck{Accepted: true}, nil
	}
	<-reserved
	return botinteraction.InboundAck{Ignored: "no_binding_reply"}, nil
}

func executionBindingEvent(bot domain.NotificationBot, inbound botinteraction.InboundEvent) (notificationstore.ExecutionBindingEvent, bool) {
	if inbound.Channel != bot.ChannelKind() || !supportedExecutionBindingChannel(inbound.Channel) ||
		inbound.AppID != bot.BotID || inbound.ChatType != "single" || inbound.MsgType != "text" ||
		inbound.Action != "" || !validBindingIdentity(inbound.EventID) || !validBindingIdentity(inbound.MessageID) ||
		!validBindingIdentity(inbound.SenderID) || !validBindingIdentity(inbound.TenantKey) || !validBindingIdentity(inbound.ChatID) {
		return notificationstore.ExecutionBindingEvent{}, false
	}
	ev := notificationstore.ExecutionBindingEvent{Channel: inbound.Channel, ApplicationID: inbound.AppID,
		TenantKey: inbound.TenantKey, SenderID: inbound.SenderID, SenderName: inbound.SenderName, ChatType: "single",
		EventID: inbound.EventID, MessageID: inbound.MessageID, Operation: "discover"}
	if len(inbound.Text) > 512 {
		return ev, true
	}
	text := strings.TrimSpace(inbound.Text)
	switch text {
	case "绑定账号", "/bind":
		ev.Operation = "begin"
	case "解除绑定", "/unbind":
		ev.Operation = "revoke"
	default:
		parts := strings.Fields(text)
		if len(parts) == 2 && parts[0] == "/bind" && len(parts[1]) <= 64 &&
			strings.IndexFunc(parts[1], func(r rune) bool {
				return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_')
			}) < 0 {
			ev.Operation, ev.Code = "confirm", parts[1]
		}
	}
	return ev, true
}

func validBindingIdentity(value string) bool {
	return value != "" && len(value) <= 191 && strings.IndexFunc(value, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) < 0
}

func (r *ExecutionReceiver) bindingReplyText(reply notificationstore.ExecutionBindingReply) string {
	switch reply.Kind {
	case "tenant_pending":
		return "请让项目管理员在平台确认机器人所属企业，然后重新发送“绑定账号”。"
	case "link":
		if r.publicURL == "" {
			return "管理员尚未配置平台的对外访问地址。请完成配置后重新发送“绑定账号”。"
		}
		if decoded, err := hex.DecodeString(reply.Token); err != nil || len(decoded) != 32 {
			return ""
		}
		link := r.publicURL + "/bot-bind.html#request=" + url.QueryEscape(reply.Token)
		return "请打开绑定链接（15 分钟内有效）：\n" + link + "\n登录后，将页面上的 /bind 确认码发回此私聊。"
	case "bound":
		return "平台账号已绑定。管理员现在可以向此账号试发项目通知。"
	case "revoked":
		return "平台账号绑定已解除，旧确认码和通知接收资格已失效。"
	case "not_bound":
		return "当前账号尚未绑定。需要关联时请发送“绑定账号”。"
	case "already_bound":
		return "当前账号已绑定。需要解除时请发送 /unbind。"
	case "pending":
		return "已有待确认的绑定。请打开之前发来的链接，或过期后重新发送“绑定账号”。"
	case "rate_limited":
		return "绑定操作过于频繁，请稍后重试。"
	case "invalid_code":
		return "确认码无效、已过期或不属于当前账号。请重新开始绑定。"
	}
	return ""
}

func (r *ExecutionReceiver) sendBindingReplies(ctx context.Context, lease notificationstore.ExecutionReceiverLease,
	replies <-chan bindingReply, reserved chan struct{},
) {
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case reply := <-replies:
			send, stop := context.WithTimeout(ctx, executionReceiverReply)
			if r.store.CheckExecutionReceiver(send, lease, executionReceiverReply) == nil && send.Err() == nil {
				// Only this single provider recipient receives the ephemeral
				// link. The raw callback webhook is never used.
				r.channels.Push(send, lease.Bot, botinteraction.Credential{Secret: lease.Secret}, botinteraction.OutboundMessage{
					ChatID: reply.target, ChatType: "single", Text: reply.text, SendKey: reply.sendKey,
				})
			}
			stop()
			<-reserved
		}
	}
}
