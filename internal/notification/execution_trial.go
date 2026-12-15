// SPDX-License-Identifier: GPL-3.0-only

package notification

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"
)

type ExecutionTrialService struct {
	store  notificationstore.ExecutionTrialStore
	sender ExecutionSender
}

func NewExecutionTrialService(store notificationstore.ExecutionTrialStore, sender ExecutionSender) (*ExecutionTrialService, error) {
	if store == nil || sender == nil {
		return nil, errors.New("execution notification trial requires a store and channel sender")
	}
	return &ExecutionTrialService{store: store, sender: sender}, nil
}

// Send records the intent before calling the provider. Replaying a request
// key reads its receipt, even after a lost HTTP response, with no new send.
func (s *ExecutionTrialService) Send(ctx context.Context, request notificationstore.ExecutionTrialRequest) (notificationstore.ExecutionTrialReceipt, error) {
	intent, receipt, err := s.store.BeginExecutionPushTrial(ctx, request)
	if err != nil {
		return notificationstore.ExecutionTrialReceipt{}, err
	}
	if intent == nil && receipt != nil {
		return *receipt, nil
	}
	if intent == nil || receipt != nil || !validExecutionTrialIntent(*intent, request) {
		return notificationstore.ExecutionTrialReceipt{}, errors.New("execution notification trial intent did not match the request")
	}
	result := s.send(ctx, *intent)
	finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), executionDeliveryFinishTimeout)
	defer cancel()
	return s.store.FinishExecutionPushTrial(finish, *intent, result)
}

func validExecutionTrialIntent(intent notificationstore.ExecutionTrialIntent, request notificationstore.ExecutionTrialRequest) bool {
	return intent.ID != "" && intent.SendKey != "" && !intent.Deadline.IsZero() && intent.Bot.ID == request.BotID &&
		intent.Bot.ProjectID == request.ProjectID && intent.Bot.ConfigVersion == request.ExpectedConfigVersion &&
		intent.Bot.Enabled && intent.Bot.TenantState == domain.BotTenantLocked && strings.TrimSpace(intent.Bot.TenantKey) != "" &&
		intent.Target.ID == request.TargetID && intent.Target.ID != "" && intent.Target.Type == "single" &&
		supportedExecutionBindingChannel(intent.Bot.ChannelKind())
}

func (s *ExecutionTrialService) send(ctx context.Context, intent notificationstore.ExecutionTrialIntent) notificationstore.ExecutionSendResult {
	if strings.TrimSpace(intent.Secret) == "" {
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryAwaitingAuthorization, Detail: "机器人凭据不可用，请重新授权"}
	}
	sending, cancel := context.WithDeadline(ctx, minTime(time.Now().Add(executionDeliverySendTimeout), intent.Deadline))
	defer cancel()
	if sending.Err() != nil {
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryFailed, Detail: "试发已在提交给平台前停止"}
	}
	content := "平台通知试发\n机器人：" + domain.NotificationText(intent.Bot.Name, 190) +
		"\n这条消息用于验证你可以收到项目通知。"
	result := s.sender.Push(sending, intent.Bot, botinteraction.Credential{Secret: intent.Secret}, botinteraction.OutboundMessage{
		InteractionID: intent.ID, ChatID: intent.Target.ID, ChatType: "single", Text: content, SendKey: intent.SendKey,
	})
	if result.Outcome == botinteraction.NotDelivered {
		return notificationstore.ExecutionSendResult{Status: notificationstore.DeliveryFailed, Detail: "试发未送达，可以发起新的试发"}
	}
	// A trial request is never auto-retried, including Feishu requests with UUIDs.
	return executionSendResult(executionDeliveryMaxAttempts, result)
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
