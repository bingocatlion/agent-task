// SPDX-License-Identifier: GPL-3.0-only

package notification

import (
	"context"
	"crypto/rand"
	"errors"
	"log"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
)

const (
	executionDeliveryPollInterval  = time.Second
	executionDeliverySendTimeout   = 15 * time.Second
	executionDeliveryFinishTimeout = 5 * time.Second
	executionDeliveryMaxAttempts   = 5
)

type ExecutionSender interface {
	Push(context.Context, domain.NotificationBot, botinteraction.Credential, botinteraction.OutboundMessage) botinteraction.SendResult
}

type ExecutionWorker struct {
	outbox    notificationstore.ExecutionOutbox
	sender    ExecutionSender
	publicURL string
}

func NewExecutionWorker(outbox notificationstore.ExecutionOutbox, sender ExecutionSender) (*ExecutionWorker, error) {
	if outbox == nil || sender == nil {
		return nil, errors.New("execution notification worker requires an outbox and a channel sender")
	}
	address := strings.TrimRight(strings.TrimSpace(os.Getenv("AGENTFLOW_PUBLIC_URL")), "/")
	if !domain.UsablePublicURL(address) {
		address = ""
	}
	return &ExecutionWorker{outbox: outbox, sender: sender, publicURL: address}, nil
}

// Run processes notifications until shutdown. A provider attempt uses its own
// deadline, and its receipt can be written after shutdown cancels the poll.
func (w *ExecutionWorker) Run(ctx context.Context) {
	ticker := time.NewTicker(executionDeliveryPollInterval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		processed, err := w.ProcessOne(ctx)
		if processed && err == nil {
			continue
		}
		if err != nil && ctx.Err() == nil && !errors.Is(err, notificationstore.ErrDeliveryLease) {
			log.Print("MongoDB execution notification worker could not finish an outbox operation")
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// ProcessOne acquires and confirms one durable send intent before attempting
// any provider request. Pending retries always get a new fenced claim.
func (w *ExecutionWorker) ProcessOne(ctx context.Context) (bool, error) {
	token := rand.Text()
	claim, err := w.outbox.ClaimExecutionDelivery(ctx, token)
	if err != nil || claim == nil {
		return false, err
	}
	if claim.ID == "" || claim.LeaseToken != token || claim.Status != notificationstore.DeliverySending {
		return true, errors.New("execution notification claim did not contain its current lease")
	}
	intent, err := w.outbox.BeginExecutionDelivery(ctx, *claim)
	if err != nil || intent == nil {
		return true, err
	}
	if intent.Delivery.ID != claim.ID || intent.Delivery.LeaseToken != token ||
		intent.Delivery.DeliveryGeneration != claim.DeliveryGeneration || intent.Delivery.Attempts != claim.Attempts ||
		intent.Delivery.SendStartedAtUS <= 0 || intent.Delivery.SendKey == "" {
		return true, errors.New("execution notification intent did not match its claim")
	}
	result := w.send(ctx, *intent)
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), executionDeliveryFinishTimeout)
	defer cancel()
	return true, w.outbox.FinishExecutionDelivery(finish, *intent, result)
}

func (w *ExecutionWorker) send(ctx context.Context, intent notificationstore.ExecutionSendIntent) notificationstore.ExecutionSendResult {
	item, bot := intent.Delivery, intent.Bot
	switch bot.ChannelKind() {
	case domain.BotChannelDingTalk, domain.BotChannelFeishu:
	default:
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryFailed, Detail: "该渠道尚不支持执行通知"}
	}
	if !validExecutionDelivery(item) || !bot.Enabled || bot.ID != item.BotID || bot.ProjectID != item.ProjectID ||
		bot.TenantState != domain.BotTenantLocked || strings.TrimSpace(bot.TenantKey) == "" ||
		bot.Target == nil || bot.Target.ID != item.TargetID || bot.Target.VerifiedAt == nil {
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryTargetUnavailable, Detail: "执行通知接收人或项目范围已失效"}
	}
	if strings.TrimSpace(intent.Secret) == "" || strings.TrimSpace(bot.BotID) == "" {
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryAwaitingAuthorization, Detail: "机器人凭据不可用，请重新授权"}
	}
	if item.LeaseUntil == nil {
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryFailed, Detail: "执行通知缺少发送租约"}
	}
	content := w.messageText(item)
	if content == "" {
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryFailed, Detail: "执行通知内容为空"}
	}
	deadline := time.Now().Add(executionDeliverySendTimeout)
	if item.LeaseUntil.Before(deadline) {
		deadline = *item.LeaseUntil
	}
	sending, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	if sending.Err() != nil {
		return executionSendResult(item.Attempts, botinteraction.SendResult{Outcome: botinteraction.NotDelivered, Retryable: true})
	}
	result := w.sender.Push(sending, bot, botinteraction.Credential{Secret: intent.Secret}, botinteraction.OutboundMessage{
		InteractionID: item.ID, ChatID: item.TargetID, ChatType: "single", Text: content, SendKey: item.SendKey,
	})
	return executionSendResult(item.Attempts, result)
}

func validExecutionDelivery(item domain.NotificationDelivery) bool {
	if item.ProjectID == "" || item.RunID == "" || item.SourceType != "run" || item.SourceID != item.RunID ||
		item.Origin != "" || item.TargetType != "single" || strings.TrimSpace(item.TargetID) == "" {
		return false
	}
	switch item.EventType {
	case "waiting":
		return item.NodeID != ""
	case "failed":
		return true
	case "succeeded":
		return item.NodeID == ""
	}
	return false
}

func (w *ExecutionWorker) messageText(item domain.NotificationDelivery) string {
	link := "请在平台运行记录中查看"
	if w.publicURL != "" {
		link = w.publicURL + "/execution/#/runs/" + url.PathEscape(item.RunID) + "?project=" + url.QueryEscape(item.ProjectID)
	}
	return strings.TrimSpace(plainNotificationText(strings.ReplaceAll(item.Content, domain.NotificationURLMarker, link)))
}

func executionSendResult(attempts int, result botinteraction.SendResult) notificationstore.ExecutionSendResult {
	switch result.Outcome {
	case botinteraction.Delivered:
		messageID := result.PlatformMessageID
		if messageID != "" && len(messageID) <= 191 && strings.IndexFunc(messageID, func(r rune) bool {
			return unicode.IsSpace(r) || unicode.IsControl(r)
		}) < 0 {
			return notificationstore.ExecutionSendResult{Status: notificationstore.DeliverySent, ProviderMessageID: messageID}
		}
	case botinteraction.NotDelivered:
		if result.Retryable && attempts < executionDeliveryMaxAttempts {
			return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryPending, Detail: "本次发送未送达，将自动重试",
				RetryAfter: notificationBackoff(max(attempts, 0))}
		}
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryFailed, Detail: "发送未送达，已停止自动重试"}
	case botinteraction.Rejected:
		switch result.Code {
		case "invalid_staff", "filtered_staff", "target_missing":
			return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryTargetUnavailable, Detail: "通知渠道拒绝了当前接收人"}
		case "credential_invalid", "credential_unavailable":
			return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryAwaitingAuthorization, Detail: "机器人凭据不可用，请重新授权"}
		default:
			return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryFailed, Detail: "通知渠道明确拒绝了本次发送"}
		}
	}
	return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryUnknown, Detail: "无法确认是否送达，请先核对平台记录"}
}
