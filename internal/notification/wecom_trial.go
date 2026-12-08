package notification

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

// SendWeComTrial sends only the first committed request. Unlike a push
// verification, a WeCom test records delivery without marking a binding.
func (s *Service) SendWeComTrial(ctx context.Context, bot domain.NotificationBot, content string,
	request repo.PushTrialRequest,
) (repo.PushTrialReceipt, error) {
	if request.RequestID == "" || bot.ChannelKind() != domain.BotChannelWeCom || bot.Target == nil {
		return repo.PushTrialReceipt{}, errors.New("缺少企业微信试发请求或接收会话")
	}
	target := domain.BotChat{ID: bot.Target.ID, Name: bot.Target.Name, Type: bot.Target.Type}
	item, created, err := s.Store.ReservePushTrial(ctx, domain.NotificationDelivery{
		ProjectID: bot.ProjectID, BotID: bot.ID, EventType: "test", Content: content,
		TargetID: target.ID, TargetName: target.Name, TargetType: target.Type,
		Status: "sending", Attempts: 1, LeaseToken: randomToken(),
	}, bot, domain.BotUserBinding{}, request)
	if err != nil {
		return repo.PushTrialReceipt{}, err
	}
	if !created {
		return readPushTrialReceipt(item)
	}
	var began bool
	var intentErr error
	sendErr := s.send(ctx, bot, target.ID, content, func() error {
		intent, _, resumed, err := s.Store.BeginWeComTrial(item, bot.ConfigVersion)
		intentErr = err
		if err != nil {
			return err
		}
		if resumed {
			intentErr = ErrPushTrialPending
			return intentErr
		}
		item, began = intent, true
		return nil
	})
	if intentErr != nil && !errors.Is(intentErr, repo.ErrHubNoticeTarget) {
		return repo.PushTrialReceipt{}, intentErr
	}
	status := "sent"
	receipt := repo.PushTrialReceipt{Outcome: string(botinteraction.Delivered), Target: &target}
	if sendErr != nil {
		status, receipt = weComTrialFailure(sendErr, began)
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return s.Store.FinishPushTrial(finishCtx, item, status, receipt)
}

func weComTrialFailure(err error, began bool) (string, repo.PushTrialReceipt) {
	var provider *ProviderError
	if errors.As(err, &provider) {
		status := "failed"
		if provider.awaitingAuthorization() {
			status = "awaiting_authorization"
		} else if provider.Code == 404 {
			status = "target_unavailable"
		}
		return status, repo.PushTrialReceipt{Outcome: string(botinteraction.Rejected), Detail: provider.Error(), ProviderCode: provider.Code}
	}
	if began && classifyProviderSend(err).Outcome == botinteraction.Unknown {
		return "send_unknown", repo.PushTrialReceipt{Outcome: string(botinteraction.Unknown), Detail: "原试发结果待核对"}
	}
	if errors.Is(err, repo.ErrHubNoticeTarget) {
		return "target_unavailable", repo.PushTrialReceipt{Outcome: string(botinteraction.NotDelivered), Detail: "通知接收配置已变化"}
	}
	return "failed", repo.PushTrialReceipt{Outcome: string(botinteraction.NotDelivered), Detail: "试发未提交，请检查通知配置"}
}
