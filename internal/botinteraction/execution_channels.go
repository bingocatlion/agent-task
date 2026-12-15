// SPDX-License-Identifier: GPL-3.0-only

package botinteraction

import (
	"context"
	"net/http"

	"agentflow/internal/domain"

	"github.com/gorilla/websocket"
)

// ExecutionChannels provides credential verification and proactive pushes
// without constructing a receiver or a SQL-backed interaction service.
type ExecutionChannels struct {
	dingTalk *dingtalkChannel
	feishu   *feishuChannel
}

func NewExecutionChannels() *ExecutionChannels {
	return NewExecutionChannelsWithHTTPClient(nil)
}

// NewExecutionChannelsWithHTTPClient accepts a process-provided transport for
// isolated tests. Provider origins, redirect handling and deadlines are fixed
// by the channel adapters.
func NewExecutionChannelsWithHTTPClient(client *http.Client) *ExecutionChannels {
	return NewExecutionChannelsWithStreamClient(client, nil)
}

// NewExecutionChannelsWithStreamClient accepts an isolated process-provided
// WSS dialer for DingTalk Stream tests. The adapter still validates the
// provider-issued ticket and runs the normal Stream protocol.
func NewExecutionChannelsWithStreamClient(client *http.Client, dialer *websocket.Dialer) *ExecutionChannels {
	channels := &ExecutionChannels{dingTalk: newDingTalkChannel(), feishu: newFeishuChannel()}
	channels.dingTalk.bindingOnly, channels.feishu.bindingOnly = true, true
	if client != nil {
		channels.dingTalk.http.Transport = client.Transport
		channels.feishu.http.Transport = client.Transport
	}
	if dialer != nil {
		d := *dialer
		channels.dingTalk.dialStream = d.DialContext
	}
	return channels
}

func (c *ExecutionChannels) Channel(bot domain.NotificationBot) (Channel, error) {
	switch bot.ChannelKind() {
	case ChannelDingTalk:
		return c.dingTalk, nil
	case ChannelFeishu:
		return c.feishu, nil
	default:
		return nil, ErrChannelNotReady
	}
}

func (c *ExecutionChannels) Push(ctx context.Context, bot domain.NotificationBot, credential Credential, message OutboundMessage) SendResult {
	channel, err := c.Channel(bot)
	if err != nil {
		return SendResult{Outcome: Rejected, Code: ErrChannelNotReady.Error(), SafeDetail: "该渠道的主动发送未开放"}
	}
	if credential.Secret == "" {
		return SendResult{Outcome: Rejected, Code: "credential_unavailable", SafeDetail: "机器人凭据不可用，请重新填写 Secret"}
	}
	ctx, cancel := context.WithTimeout(ctx, sendTimeout)
	defer cancel()
	if ctx.Err() != nil {
		return SendResult{Outcome: NotDelivered, Code: "send_deadline", Retryable: true, SafeDetail: "发送前已超时"}
	}
	return channel.(PushSender).Push(ctx, bot, credential, message)
}
