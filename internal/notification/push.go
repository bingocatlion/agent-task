package notification

import (
	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strings"
	"time"
)

// Feishu and DingTalk notifications are sent through the channel PushSender
// to a bound private-chat sender that passed a trial send. They work for
// notification-only configurations (interaction disabled).

// pushIdempotencyWindow is how long an unknown Feishu send may be retried
// with the same uuid (Feishu de-duplicates for one hour).
const pushIdempotencyWindow = 55 * time.Minute

// ErrPushTargetUnverified: the target is not a bound sender of this
// configuration or no trial send succeeded.
var ErrPushTargetUnverified = repo.ErrNotificationTargetUnverified
var ErrPushTrialPending = errors.New("原试发仍在处理，请使用同一请求 ID 查询结果")

type pushTargetReadError struct{ cause error }

func (e *pushTargetReadError) Error() string { return "暂时无法核对通知接收成员" }
func (e *pushTargetReadError) Unwrap() error { return e.cause }

// PushTargetError is a failed trial send with the classified evidence.
type PushTargetError struct{ Result botinteraction.SendResult }

func (e *PushTargetError) Error() string {
	if e.Result.SafeDetail != "" {
		return e.Result.SafeDetail
	}
	return "试发失败：" + string(e.Result.Outcome)
}

func pushChannel(bot domain.NotificationBot) bool {
	return bot.ChannelKind() != domain.BotChannelWeCom
}

// pushTargets lists bound senders for Feishu/DingTalk configurations.
func (s *Service) pushTargets(bot domain.NotificationBot) ([]domain.BotChat, error) {
	if bot.TenantState != domain.BotTenantLocked {
		return nil, errors.New("企业尚未确认，暂时不能选择通知接收人")
	}
	return s.Store.BotPushTargets(bot)
}

// checkPushTarget re-reads the target binding before every send.
func (s *Service) checkPushTarget(bot domain.NotificationBot, sender string, requireVerified bool) (domain.BotUserBinding, error) {
	if bot.TenantState != domain.BotTenantLocked {
		return domain.BotUserBinding{}, errors.New("企业尚未确认")
	}
	binding, err := s.Store.BotPushTarget(bot, sender)
	if err != nil {
		if errors.Is(err, ErrPushTargetUnverified) {
			return binding, err
		}
		return binding, &pushTargetReadError{cause: err}
	}
	if requireVerified && binding.TargetVerifiedAt == nil {
		return binding, ErrPushTargetUnverified
	}
	if !botinteraction.ProjectVisible(s.Store, bot.ProjectID, binding.UserID) {
		return binding, errors.New("接收成员的平台账号已没有该项目的权限")
	}
	return binding, nil
}

// VerifyPushTarget sends a trial message to a bound sender and, on a
// confirmed delivery, records target_verified_at. The trial is recorded as a
// test delivery. Unknown outcomes do not verify the target.
func (s *Service) VerifyPushTarget(ctx context.Context, bot domain.NotificationBot, sender string) (domain.BotChat, error) {
	return s.VerifyPushTargetForRequest(ctx, bot, sender, repo.PushTrialRequest{})
}

func (s *Service) VerifyPushTargetForRequest(ctx context.Context, bot domain.NotificationBot, sender string,
	request repo.PushTrialRequest,
) (domain.BotChat, error) {
	if !bot.Enabled {
		return domain.BotChat{}, errors.New("机器人已停用")
	}
	binding, err := s.checkPushTarget(bot, sender, false)
	if err != nil {
		return domain.BotChat{}, err
	}
	var target domain.BotChat
	targets, err := s.Store.BotPushTargets(bot)
	if err != nil {
		return target, err
	}
	for _, t := range targets {
		if t.ID == sender {
			target = t
		}
	}
	if target.ID == "" {
		return target, ErrPushTargetUnverified
	}
	content := "平台通知测试\n机器人：" + bot.Name + "\n这是一条试发消息，用于确认可以向你发送项目通知，不代表实际任务状态。"
	item := domain.NotificationDelivery{
		ID: "test-" + randomToken(), ProjectID: bot.ProjectID, BotID: bot.ID, EventType: "test",
		TargetID: target.ID, TargetName: target.Name, TargetType: target.Type, Content: content,
		Status: "sending", Attempts: 1, LeaseToken: randomToken(),
	}
	if request.RequestID != "" {
		var created bool
		item, created, err = s.Store.ReservePushTrial(ctx, item, bot, binding, request)
		if err == nil && !created {
			return replayPushTrial(item)
		}
	} else {
		item, err = s.Store.CreateImmediateNotificationDelivery(item)
	}
	if err != nil {
		return target, err
	}
	now := item.CreatedAt
	begun, _, resumed, err := s.Store.BeginBoundPushTrial(ctx, item, bot, binding)
	if err != nil {
		if errors.Is(err, ErrPushTargetUnverified) {
			if settleErr := s.finishStaleBoundPushTrial(ctx, item, request); settleErr != nil {
				return target, settleErr
			}
		}
		return target, err
	}
	if resumed {
		return target, ErrPushTrialPending
	}
	res := s.Interactions.Push(ctx, bot, botinteraction.OutboundMessage{InteractionID: item.ID, ChatID: target.ID, ChatType: "single", Text: content, SendKey: begun.SendKey})
	// Preserve the provider's reply even if the caller disconnected.
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	if res.Outcome == botinteraction.Delivered {
		verifiedAt, err := s.Store.RecordVerifiedPushTrial(finishCtx, begun, bot, binding, res.PlatformMessageID)
		if err != nil {
			return target, err
		}
		target.VerifiedAt = &verifiedAt
		return target, nil
	}
	finish := repo.NotificationPushResult{Status: "failed", Detail: res.SafeDetail, Next: now}
	if res.Outcome == botinteraction.Unknown {
		finish.Status = "send_unknown"
	}
	if request.RequestID != "" {
		if res.Outcome == "" {
			res.Outcome = botinteraction.Unknown
			finish.Status = "send_unknown"
		}
		var receipt repo.PushTrialReceipt
		receipt, err = s.Store.FinishPushTrial(finishCtx, begun, finish.Status, repo.PushTrialReceipt{
			Outcome: string(res.Outcome), Detail: res.SafeDetail,
		})
		res.SafeDetail = receipt.Detail
	} else {
		err = s.Store.FinishNotificationPush(item, finish)
	}
	if err != nil {
		return target, err
	}
	return target, &PushTargetError{Result: res}
}

func (s *Service) finishStaleBoundPushTrial(ctx context.Context, item domain.NotificationDelivery, request repo.PushTrialRequest) error {
	detail := "试发前接收配置或权限已变化"
	if request.RequestID == "" {
		return s.Store.FinishNotificationPush(item, repo.NotificationPushResult{
			Status: "target_unavailable", Detail: detail, Next: item.CreatedAt,
		})
	}
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	err := s.Store.FinishUnverifiedPushTrial(finishCtx, item, "target_unavailable", "target_changed", detail)
	if errors.Is(err, repo.ErrNotificationTrialSuperseded) {
		return nil
	}
	return err
}

func replayPushTrial(item domain.NotificationDelivery) (domain.BotChat, error) {
	receipt, err := readPushTrialReceipt(item)
	if err != nil {
		return domain.BotChat{}, err
	}
	switch receipt.Outcome {
	case "delivered":
		if receipt.Target == nil || receipt.Target.VerifiedAt == nil {
			return domain.BotChat{}, errors.New("试发回执缺少接收人验证")
		}
		return *receipt.Target, nil
	case "target_changed":
		return domain.BotChat{}, ErrPushTargetUnverified
	default:
		return domain.BotChat{}, &PushTargetError{Result: botinteraction.SendResult{
			Outcome: botinteraction.SendOutcome(receipt.Outcome), SafeDetail: receipt.Detail,
		}}
	}
}

func readPushTrialReceipt(item domain.NotificationDelivery) (repo.PushTrialReceipt, error) {
	if item.TrialReceipt == "" {
		if item.Status == "sending" && item.DeliveryGeneration == 1 {
			return repo.PushTrialReceipt{}, ErrPushTrialPending
		}
		return repo.PushTrialReceipt{Outcome: string(botinteraction.Unknown), Detail: "原试发结果待核对"}, nil
	}
	var receipt repo.PushTrialReceipt
	err := json.Unmarshal([]byte(item.TrialReceipt), &receipt)
	return receipt, err
}

// processPush sends one claimed Feishu/DingTalk delivery.
func (s *Service) processPush(ctx context.Context, item *domain.NotificationDelivery, bot domain.NotificationBot, content string, beforeSend func() error) (bool, error) {
	now := time.Now().UTC()
	done := func(res repo.NotificationPushResult) (bool, error) {
		if res.Next.IsZero() {
			res.Next = now
		}
		return true, s.Store.FinishNotificationPush(*item, res)
	}
	stop := func(status, detail string) (bool, error) {
		if item.SendStartedAtUS > 0 {
			return done(repo.NotificationPushResult{Status: "send_unknown", Detail: "原发送结果待核对，已停止重试"})
		}
		return done(repo.NotificationPushResult{Status: status, Detail: detail})
	}
	if item.SourceType == domain.NotificationSourceHub && !hasHubNotificationTarget(bot, *item) {
		return stop("target_unavailable", errHubNotificationTargetChanged.Error())
	}
	// Hub deliveries check the verified binding and current project access in
	// the same transaction as the durable send intent.
	if item.SourceType != domain.NotificationSourceHub {
		if _, err := s.checkDeliveryTarget(bot, *item); err != nil {
			return stop("target_unavailable", err.Error())
		}
	}
	if beforeSend != nil {
		if err := beforeSend(); err != nil {
			return stop("expired", err.Error())
		}
	}
	if item.SourceType == domain.NotificationSourceHub {
		// Start the provider budget before extending the lease in storage.
		sendContext, cancel := context.WithTimeout(ctx, notificationSendTimeout)
		defer cancel()
		ctx = sendContext
	}
	begun, elapsed, resumed, err := s.Store.BeginNotificationPush(*item)
	if errors.Is(err, repo.ErrHubNoticeTarget) {
		return stop("target_unavailable", errHubNotificationTargetChanged.Error())
	}
	if err != nil {
		return true, err
	}
	idempotent := botinteraction.PushIdempotent(bot)
	if resumed && (!idempotent || time.Duration(elapsed)*time.Microsecond > pushIdempotencyWindow) {
		// An earlier attempt of this generation may have reached the
		// platform and cannot be de-duplicated: stop for manual review.
		return done(repo.NotificationPushResult{Status: "send_unknown", Detail: "上一次发送中断，无法确认是否送达，请核对后确认收到或再次发送"})
	}
	msg := botinteraction.OutboundMessage{InteractionID: item.ID, ChatID: item.TargetID, ChatType: "single", Text: plainNotificationText(content), SendKey: begun.SendKey}
	if item.TargetType == "group" {
		msg.ChatType = "group"
	}
	// Waiting and failed nodes get an action card when the Bot receives
	// messages (the click comes back on its connection).
	if bot.InteractionEnabled && item.NodeID != "" && (item.EventType == "waiting" || item.EventType == "failed") {
		msg.Card = s.Interactions.PushCardFor(*item, content, s.runURL(item.RunID))
	}
	res := s.Interactions.Push(ctx, bot, msg)
	retryAt := now.Add(notificationBackoff(item.Attempts))
	switch res.Outcome {
	case botinteraction.Delivered:
		if item.SourceType == domain.NotificationSourceHub {
			return s.recordHubNotificationReceipt(ctx, begun, res.PlatformMessageID)
		}
		return done(repo.NotificationPushResult{Status: "sent", PlatformMessageID: res.PlatformMessageID})
	case botinteraction.NotDelivered:
		// Nothing was sent this time, but an earlier attempt of this
		// generation (resumed) may have been: keep its start time.
		if item.Attempts >= 5 {
			if resumed {
				return done(repo.NotificationPushResult{Status: "send_unknown", Detail: "首次发送结果未知，后续重试未成功，请核对后确认收到或再次发送"})
			}
			return done(repo.NotificationPushResult{Status: "failed", Detail: "多次发送未成功：" + res.SafeDetail})
		}
		return done(repo.NotificationPushResult{Status: "pending", Detail: res.SafeDetail, Next: retryAt, KeepStarted: resumed})
	case botinteraction.Rejected:
		if resumed {
			return done(repo.NotificationPushResult{Status: "send_unknown", Detail: "此前发送结果未知，重试请求被拒绝，请核对后确认收到或再次发送"})
		}
		status := "failed"
		if res.Code == "invalid_staff" || res.Code == "target_missing" {
			status = "target_unavailable"
		}
		return done(repo.NotificationPushResult{Status: status, Detail: res.SafeDetail})
	default:
		if idempotent && item.Attempts < 5 && time.Duration(elapsed)*time.Microsecond < pushIdempotencyWindow {
			return done(repo.NotificationPushResult{Status: "pending", Detail: res.SafeDetail + "，将用同一发送 key 重试", Next: now.Add(5 * time.Second), KeepStarted: true})
		}
		return done(repo.NotificationPushResult{Status: "send_unknown", Detail: res.SafeDetail})
	}
}

// checkDeliveryTarget checks the receiver of a delivery before each send.
// LOOP notifications go to the configured, trial-verified member. Messages
// back to the chat a run was started from need no trial send: a private
// origin must still be a bound sender with access to the project; a group
// origin needs the confirmed enterprise.
func (s *Service) checkDeliveryTarget(bot domain.NotificationBot, item domain.NotificationDelivery) (domain.BotUserBinding, error) {
	if item.Origin != domain.NotificationOriginChat {
		return s.checkPushTarget(bot, item.TargetID, true)
	}
	if item.TargetType == "group" {
		if bot.TenantState != domain.BotTenantLocked {
			return domain.BotUserBinding{}, errors.New("企业尚未确认")
		}
		return domain.BotUserBinding{}, nil
	}
	return s.checkPushTarget(bot, item.TargetID, false)
}

func notificationBackoff(attempts int) time.Duration {
	delay := time.Duration(1<<min(attempts, 6)) * 10 * time.Second
	jitter := make([]byte, 1)
	_, _ = rand.Read(jitter)
	return delay + time.Duration(jitter[0]%10)*time.Second
}

var (
	plainLinkPattern    = regexp.MustCompile(`\[([^\]\n]*)\]\((https?://[^)\s]+)\)`)
	plainHeadingPattern = regexp.MustCompile(`(?m)^#{1,6}[ \t]+`)
	plainQuotePattern   = regexp.MustCompile(`(?m)^>[ \t]?`)
	plainFontPattern    = regexp.MustCompile(`</?font[^>]*>`)
)

// plainNotificationText turns the WeCom Markdown of rendered notifications
// into plain text for Feishu and DingTalk text messages. Links keep the URL
// on its own line so chat clients do not swallow surrounding characters.
func plainNotificationText(content string) string {
	out := plainLinkPattern.ReplaceAllStringFunc(content, func(m string) string {
		parts := plainLinkPattern.FindStringSubmatch(m)
		label := strings.TrimSpace(parts[1])
		if label == "" || label == parts[2] {
			return "\n" + parts[2] + "\n"
		}
		return label + "：\n" + parts[2] + "\n"
	})
	out = plainHeadingPattern.ReplaceAllString(out, "")
	out = plainQuotePattern.ReplaceAllString(out, "")
	out = plainFontPattern.ReplaceAllString(out, "")
	out = strings.ReplaceAll(out, "**", "")
	for strings.Contains(out, "\n\n\n") {
		out = strings.ReplaceAll(out, "\n\n\n", "\n\n")
	}
	return strings.TrimSpace(out)
}

// runURL is the run page on the platform, or empty without a public URL.
func (s *Service) runURL(runID string) string {
	address := s.PublicAddress()
	if runID == "" || !domain.UsablePublicURL(address) {
		return ""
	}
	return address + "/#/runs/" + url.PathEscape(runID)
}
