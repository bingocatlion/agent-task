package httpapi

import (
	"agentflow/internal/botinteraction"
	"agentflow/internal/domain"
	"agentflow/internal/notification"
	"agentflow/internal/notificationstore"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type notificationHandlers struct {
	*deps
	service     *notification.Service
	catalog     notificationstore.Catalog
	hubNotices  notificationstore.HubNotices
	hubProjects projectstore.TeamStore
	fixedStore  FixedExecutionNotifications
	bindings    notificationstore.ExecutionBindingStore
	trial       FixedExecutionTrial
	channels    interface {
		Channel(domain.NotificationBot) (botinteraction.Channel, error)
	}
}

func (h *notificationHandlers) notificationCatalog() notificationstore.Catalog {
	if h.catalog != nil {
		return h.catalog
	}
	return h.repo
}

func (h *notificationHandlers) requireNotificationWorkers(c *gin.Context) bool {
	if h.catalog == nil {
		return true
	}
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "当前通知存储尚未接入通知发送服务", "code": "notification_worker_unavailable"})
	return false
}

func (h *notificationHandlers) access(c *gin.Context, projectID string, write bool) bool {
	return h.notificationProjectAccess(c, projectID, write, nil)
}

func (h *notificationHandlers) managed(c *gin.Context, bot domain.NotificationBot) bool {
	return h.notificationProjectAccess(c, bot.ProjectID, true, &bot)
}

func (h *notificationHandlers) notificationProjectAccess(c *gin.Context, projectID string, write bool, bot *domain.NotificationBot) bool {
	project, ok, err := h.projectAccessStore().ProjectMembership(projectID)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "项目权限暂不可用"})
		return false
	}
	if !ok {
		c.JSON(404, gin.H{"error": "项目不存在"})
		return false
	}
	user, authenticated := h.requestUser(c.Request, true)
	if !authenticated || user == nil {
		if !h.authRequired() {
			return true
		}
		c.JSON(401, gin.H{"error": "请先登录"})
		return false
	}
	if h.isPlatformAdmin(c.Request) {
		return true
	}
	if (write && !project.HasWritableMember(user.ID)) || (!write && !project.HasMember(user.ID)) {
		c.JSON(403, gin.H{"error": "你没有该项目的通知管理权限"})
		return false
	}
	if bot != nil && h.authRequired() && !canManageNotificationBot(project, *bot, user.ID) {
		c.JSON(403, gin.H{"error": "只有创建者或项目管理员可以修改机器人和发送测试通知"})
		return false
	}
	return true
}

func canManageNotificationBot(project domain.Project, bot domain.NotificationBot, userID int64) bool {
	if bot.OwnerID == userID || project.OwnerID == userID {
		return true
	}
	for _, member := range project.Members {
		if member.UserID == userID && strings.EqualFold(strings.TrimSpace(member.Role), "maintainer") {
			return true
		}
	}
	return false
}

func respondNotificationCatalogUnavailable(c *gin.Context) {
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "通知配置暂不可用，请稍后重试", "code": "notification_catalog_unavailable"})
}

func (h *notificationHandlers) readNotificationBot(c *gin.Context, id, missingMessage string) (domain.NotificationBot, bool) {
	bot, err := h.notificationCatalog().NotificationBot(id)
	switch {
	case errors.Is(err, notificationstore.ErrBotNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": missingMessage})
	case err != nil:
		respondNotificationCatalogUnavailable(c)
	default:
		return bot, true
	}
	return domain.NotificationBot{}, false
}

func (h *notificationHandlers) find(c *gin.Context, write bool) (domain.NotificationBot, bool) {
	bot, ok := h.readNotificationBot(c, c.Param("id"), "机器人不存在")
	if !ok {
		return bot, false
	}
	if write {
		return bot, h.managed(c, bot)
	}
	return bot, h.access(c, bot.ProjectID, false)
}
func (h *notificationHandlers) bots(c *gin.Context) {
	switch c.Request.Method {
	case http.MethodGet:
		projectID := strings.TrimSpace(c.Query("projectId"))
		if !h.access(c, projectID, false) {
			return
		}
		bots, err := h.notificationCatalog().NotificationBots(projectID)
		if err != nil {
			respondNotificationCatalogUnavailable(c)
			return
		}
		c.JSON(200, bots)
	case http.MethodPost:
		h.save(c, nil)
	default:
		c.JSON(405, gin.H{"error": "method not allowed"})
	}
}
func (h *notificationHandlers) bot(c *gin.Context) {
	switch c.Request.Method {
	case http.MethodPut:
		bot, ok := h.find(c, true)
		if ok {
			h.save(c, &bot)
		}
	case http.MethodDelete:
		bot, ok := h.find(c, true)
		if !ok {
			return
		}
		if !notification.BotWorkersEnabled() {
			c.JSON(503, gin.H{"error": "机器人配置维护中，请稍后再试", "code": "bot_maintenance"})
			return
		}
		catalog := h.notificationCatalog()
		if checked, ok := catalog.(interface{ DeleteNotificationBotChecked(string, int64) error }); ok {
			if err := checked.DeleteNotificationBotChecked(bot.ID, bot.ConfigVersion); err != nil {
				botSaveError(c, err)
				return
			}
			respond(c, nil)
			return
		}
		respond(c, catalog.DeleteNotificationBot(bot.ID))
	default:
		c.JSON(405, gin.H{"error": "method not allowed"})
	}
}
func (h *notificationHandlers) save(c *gin.Context, old *domain.NotificationBot) {
	if !notification.BotWorkersEnabled() {
		c.JSON(503, gin.H{"error": "机器人配置维护中，请稍后再试", "code": "bot_maintenance"})
		return
	}
	var req struct {
		ProjectID          string  `json:"projectId"`
		Name               string  `json:"name"`
		Channel            string  `json:"channel"`
		BotID              string  `json:"botId"`
		Secret             string  `json:"secret"`
		Enabled            bool    `json:"enabled"`
		Model              *string `json:"model"`
		InteractionEnabled *bool   `json:"interactionEnabled"`
		TargetID           *string `json:"targetId"`
		WriteApproval      *string `json:"writeApproval"`
		ConfigVersion      *int64  `json:"configVersion"`
		// TenantKey is the DingTalk CorpId entered by the administrator.
		TenantKey *string `json:"tenantKey"`
		// CardTemplateID is the DingTalk interactive card template for
		// action cards; empty sends plain-text notifications.
		CardTemplateID *string `json:"cardTemplateId"`
		// PendingTargetAction decides what happens to queued Feishu/DingTalk
		// notifications of the previous target: "cancel" or "migrate".
		PendingTargetAction string `json:"pendingTargetAction"`
	}
	if !decode(c, &req) {
		return
	}
	req.Name = strings.TrimSpace(req.Name)
	req.BotID = strings.TrimSpace(req.BotID)
	req.Secret = strings.TrimSpace(req.Secret)
	trialRequest, ok := h.pushTrialRequest(c, "save-target")
	if !ok {
		return
	}
	var targetSaveFingerprint string
	if trialRequest.RequestID != "" {
		if !h.requireNotificationWorkers(c) {
			return
		}
		if old == nil || req.ConfigVersion == nil || req.Secret != "" || req.TargetID == nil ||
			(req.PendingTargetAction != "" && req.PendingTargetAction != "cancel" && req.PendingTargetAction != "migrate") {
			c.JSON(400, gin.H{"error": "使用请求 ID 保存接收人时需要配置版本，且不能同时修改凭据", "code": "trial_request_invalid"})
			return
		}
		input, _ := json.Marshal(req)
		targetSaveFingerprint = fmt.Sprintf("%x", sha256.Sum256(input))
		prior, found, err := h.repo.NotificationTargetReceipt(c.Request.Context(), *old, trialRequest, targetSaveFingerprint)
		if err != nil {
			botSaveError(c, err)
			return
		}
		if found {
			c.JSON(200, prior)
			return
		}
		if *req.ConfigVersion != old.ConfigVersion {
			botSaveError(c, repo.ErrBotConfigChanged)
			return
		}
		// A queued delivery can arrive during a successful trial. If the
		// administrator then approves a queue policy, reuse that trial.
		trialInput := req
		trialInput.PendingTargetAction = ""
		input, _ = json.Marshal(trialInput)
		trialRequest.Action += fmt.Sprintf(":%x", sha256.Sum256(input))
	}
	if req.Name == "" || len([]rune(req.Name)) > 80 || req.BotID == "" || len(req.BotID) > 191 || len(req.Secret) > 512 {
		c.JSON(400, gin.H{"error": "请填写有效的名称、应用标识和 Secret"})
		return
	}
	// Clients without a channel field only ever managed WeCom Bots.
	channel := domain.NotificationBot{Channel: strings.TrimSpace(req.Channel)}.ChannelKind()
	if req.Channel != "" && req.Channel != channel {
		c.JSON(400, gin.H{"error": "不支持的渠道"})
		return
	}
	bot := domain.NotificationBot{ID: "bot-" + randomID(), ProjectID: strings.TrimSpace(req.ProjectID), Name: req.Name, Channel: channel, BotID: req.BotID, Enabled: req.Enabled, Health: "unchecked", WriteApproval: domain.BotWriteReadOnly}
	if old != nil {
		bot = *old
		bot.Name = req.Name
		bot.Enabled = req.Enabled
		if req.Channel != "" && channel != old.ChannelKind() {
			c.JSON(400, gin.H{"error": repo.ErrBotImmutableField.Error(), "code": "immutable_field"})
			return
		}
		channel = old.ChannelKind()
		if old.BotID != req.BotID {
			if channel != domain.BotChannelWeCom {
				c.JSON(400, gin.H{"error": repo.ErrBotImmutableField.Error(), "code": "immutable_field"})
				return
			}
			if req.Secret == "" {
				c.JSON(400, gin.H{"error": "修改 Bot ID 时必须同时填写新 Secret"})
				return
			}
			bot.BotID = req.BotID
			bot.Target = nil
			bot.Health = "unchecked"
			bot.LastCheckedAt = nil
		}
	}
	if !botChannelOpen(channel) {
		c.JSON(409, gin.H{"error": "该渠道尚未开放", "code": "channel_not_ready"})
		return
	}
	if req.WriteApproval != nil {
		switch mode := strings.TrimSpace(*req.WriteApproval); {
		case mode == domain.BotWriteReadOnly, mode == domain.BotWriteConfirm:
			// Web confirmation works on every channel: drafts run only
			// after the bound user confirms them on the platform page.
			bot.WriteApproval = mode
		case mode == domain.BotWriteAuto && channel == domain.BotChannelWeCom:
			bot.WriteApproval = mode
		default:
			c.JSON(400, gin.H{"error": "该渠道只支持只读查询或网页确认"})
			return
		}
	}
	if req.InteractionEnabled != nil {
		bot.InteractionEnabled = *req.InteractionEnabled
	}
	if h.fixedStore != nil && (channel == domain.BotChannelWeCom || bot.InteractionEnabled && h.bindings == nil) {
		c.JSON(http.StatusNotImplemented, gin.H{"error": "当前执行模式支持钉钉和飞书的工作流通知", "code": "fixed_execution_unsupported"})
		return
	}
	if channel == domain.BotChannelDingTalk {
		corp := ""
		if req.TenantKey != nil {
			corp = strings.TrimSpace(*req.TenantKey)
		}
		switch {
		case corp == "" && old == nil:
			c.JSON(400, gin.H{"error": "请填写钉钉企业 CorpId", "code": "tenant_required"})
			return
		case len(corp) > 191 || strings.ContainsAny(corp, " \t\r\n"):
			c.JSON(400, gin.H{"error": "钉钉企业 CorpId 格式无效"})
			return
		case corp != "" && old != nil && old.TenantState == domain.BotTenantLocked && corp != old.TenantKey:
			c.JSON(400, gin.H{"error": "企业已确认，更换企业请新建配置", "code": "immutable_field"})
			return
		case corp != "":
			bot.TenantExpected = corp
			if user, ok := h.requestUser(c.Request, true); ok && user != nil {
				bot.TenantExpectedBy = user.ID
			}
		}
		if req.CardTemplateID != nil {
			tpl := strings.TrimSpace(*req.CardTemplateID)
			if len(tpl) > 128 || strings.ContainsAny(tpl, " \t\r\n/?#") {
				c.JSON(400, gin.H{"error": "钉钉互动卡片模板 ID 格式无效"})
				return
			}
			bot.CardTemplateID = tpl
		}
	}
	if req.Model != nil {
		model, err := normalizeFeatureModel(*req.Model)
		if err != nil {
			c.JSON(400, gin.H{"error": err.Error()})
			return
		}
		// Preserve validation on the legacy, unqualified CodeBuddy field.
		// Explicit CLI IDs are checked by their own model service at runtime.
		if !assistantModelHasEnginePrefix(model) && !codeBuddyIsDefaultModel(model) &&
			(old == nil || old.Model != model) && !assistantCatalogLists(assistantKnownCatalog(), model) {
			c.JSON(400, gin.H{"error": errFeatureModel.Error()})
			return
		}
		bot.Model = model
	}
	if bot.Model == "" {
		bot.Model = domain.DefaultNotificationReportModel
	}
	if !h.access(c, bot.ProjectID, true) {
		return
	}
	if old == nil {
		if user, ok := h.requestUser(c.Request, true); ok && user != nil {
			bot.OwnerID = user.ID
		}
		if req.Secret == "" {
			c.JSON(400, gin.H{"error": "新建机器人需要 Secret"})
			return
		}
	}
	recheckProjectAccess := false
	if req.Secret != "" {
		bot.SecretConfigured = true
		bot.Health = "unchecked"
		bot.LastCheckedAt = nil
		// New channels verify the credential before anything is stored, outside
		// the database transaction; a failure keeps the previous configuration.
		if channel != domain.BotChannelWeCom {
			channels := h.channels
			if channels == nil && h.service != nil && h.service.Interactions != nil {
				channels = h.service.Interactions
			}
			if channels == nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "机器人凭据验证服务暂不可用", "code": "notification_worker_unavailable"})
				return
			}
			adapter, err := channels.Channel(bot)
			if err != nil {
				c.JSON(409, gin.H{"error": "该渠道尚未开放", "code": "channel_not_ready"})
				return
			}
			recheckProjectAccess = true
			verified, err := adapter.Verify(c.Request.Context(), bot, botinteraction.Credential{Secret: req.Secret})
			if err != nil {
				c.JSON(400, gin.H{"error": "凭据校验失败：" + err.Error(), "code": "credential_invalid"})
				return
			}
			bot.Health = "ready"
			now := time.Now().UTC()
			bot.LastCheckedAt = &now
			if verified.TenantName != "" {
				bot.TenantName = verified.TenantName
			}
		}
	}
	// A target is accepted only after refreshing the real provider list. Never trust a posted name/type.
	if bot.InteractionEnabled {
		if bot.OwnerID == 0 {
			c.JSON(400, gin.H{"error": "请登录后创建支持对话的 Bot，平台需要记录创建者的执行身份"})
			return
		}
	}
	var switchedTarget bool
	if req.TargetID != nil {
		if *req.TargetID == "" {
			bot.Target = nil
		} else if h.catalog != nil {
			if old == nil || req.Secret != "" || req.PendingTargetAction != "" {
				c.JSON(400, gin.H{"error": "请先保存凭据，再选择已试发验证的接收人"})
				return
			}
			bot.Target = &domain.BotChat{ID: *req.TargetID}
		} else if channel != domain.BotChannelWeCom {
			// Feishu/DingTalk: a bound private-chat sender of this
			// configuration, accepted only after a trial send succeeded.
			if old == nil || req.Secret != "" {
				c.JSON(400, gin.H{"error": "请先保存凭据，再选择通知接收人"})
				return
			}
			unchanged := old.Target != nil && old.Target.ID == *req.TargetID && old.Target.VerifiedAt != nil
			if !unchanged {
				if !bot.Enabled {
					c.JSON(409, gin.H{"error": "请先启用此 Bot，再试发并选择通知接收人"})
					return
				}
				if pending, err := h.repo.PendingNotificationsForOtherTargets(bot.ID, *req.TargetID); err != nil {
					respond(c, err)
					return
				} else if pending > 0 && req.PendingTargetAction != "cancel" && req.PendingTargetAction != "migrate" {
					pendingNotificationTargetChange(c, pending)
					return
				}
				recheckProjectAccess = true
				target, err := h.service.VerifyPushTargetForRequest(c.Request.Context(), bot, *req.TargetID, trialRequest)
				if respondPushTrialReconciliation(c, err) {
					return
				}
				if err != nil {
					var failed *notification.PushTargetError
					switch {
					case errors.As(err, &failed):
						c.JSON(502, gin.H{"error": "试发未成功，接收人未保存：" + failed.Error(), "code": "push_trial_failed", "outcome": failed.Result.Outcome})
					case errors.Is(err, notification.ErrPushTargetUnverified):
						c.JSON(409, gin.H{"error": "只能选择已在本 Bot 单聊中绑定平台账号的成员", "code": "push_target_unverified"})
					default:
						c.JSON(409, gin.H{"error": err.Error(), "code": "push_target_unavailable"})
					}
					return
				}
				bot.Target = &target
				switchedTarget = true
			}
		} else {
			if old == nil || req.Secret != "" || old.BotID != req.BotID {
				c.JSON(400, gin.H{"error": "请先保存凭据，再刷新并选择接收会话"})
				return
			}
			recheckProjectAccess = true
			chats, err := h.service.Sessions(c.Request.Context(), bot)
			if err != nil {
				h.providerError(c, err)
				return
			}
			found := false
			for _, chat := range chats {
				if chat.ID == *req.TargetID {
					target := chat
					bot.Target = &target
					found = true
					break
				}
			}
			if !found {
				c.JSON(409, gin.H{"error": "目标会话已不可用，请刷新列表"})
				return
			}
			bot.Health = "ready"
			now := time.Now().UTC()
			bot.LastCheckedAt = &now
		}
	}
	// A channel call can outlive the project grant that authorized it.
	if recheckProjectAccess && !h.notificationProjectAccess(c, bot.ProjectID, true, old) {
		return
	}
	var saved domain.NotificationBot
	var err error
	var switchAction *string
	if switchedTarget {
		action := req.PendingTargetAction
		if action != "cancel" && action != "migrate" {
			action = ""
		}
		switchAction = &action
	}
	if trialRequest.RequestID != "" {
		saved, err = h.repo.SaveNotificationTargetWithReceipt(c.Request.Context(), bot, *req.ConfigVersion, switchAction, trialRequest, targetSaveFingerprint)
		if err != nil {
			botSaveError(c, err)
			return
		}
		c.JSON(200, saved)
		return
	}
	if switchAction != nil {
		saved, err = h.repo.SaveNotificationBotWithTargetChange(bot, req.Secret, req.ConfigVersion, *switchAction)
	} else {
		saved, err = h.notificationCatalog().SaveNotificationBotChecked(bot, req.Secret, req.ConfigVersion)
	}
	if err != nil {
		botSaveError(c, err)
		return
	}
	stored, err := h.notificationCatalog().NotificationBot(saved.ID)
	if err != nil {
		respond(c, err)
		return
	}
	c.JSON(200, stored)
}

// botChannelOpen reports the channels configurable in this release.
func botChannelOpen(channel string) bool {
	return channel == domain.BotChannelWeCom || channel == domain.BotChannelFeishu || channel == domain.BotChannelDingTalk
}

func botSaveError(c *gin.Context, err error) {
	var pending *repo.PendingNotificationTargetChange
	switch {
	case errors.Is(err, repo.ErrNotificationActionConflict):
		c.JSON(409, gin.H{"error": err.Error(), "code": "CONFLICT"})
	case errors.Is(err, repo.ErrNotificationActionUnknown):
		c.JSON(503, gin.H{"error": "配置提交结果待核对，请使用原请求 ID 重试", "code": "COMMIT_UNKNOWN"})
	case errors.Is(err, repo.ErrNotificationTargetUnverified):
		c.JSON(409, gin.H{"error": err.Error(), "code": "push_target_unverified"})
	case errors.As(err, &pending):
		pendingNotificationTargetChange(c, pending.Count)
	case errors.Is(err, repo.ErrInteractiveBotAlreadyExists):
		c.JSON(409, gin.H{"error": "这个应用已在另一个配置中启用对话，请复用原配置", "code": "receive_slot_taken"})
	case errors.Is(err, repo.ErrBotConfigChanged):
		c.JSON(409, gin.H{"error": "配置已被其他人修改，请刷新后重试", "code": "config_changed"})
	case errors.Is(err, repo.ErrBotImmutableField):
		c.JSON(400, gin.H{"error": err.Error(), "code": "immutable_field"})
	case errors.Is(err, repo.ErrCredentialKeyMissing):
		c.JSON(503, gin.H{"error": "平台未配置凭据加密密钥，暂时无法保存 Secret，请联系管理员", "code": "credential_key_missing"})
	default:
		respond(c, err)
	}
}

func pendingNotificationTargetChange(c *gin.Context, count int64) {
	c.JSON(409, gin.H{"error": fmt.Sprintf("原接收人还有 %d 条待发通知，请选择取消或改发到新接收人", count), "code": "pending_deliveries", "pending": count})
}

// tenant reads the enterprise information the channel reports for the
// stored credential, shown next to the candidate on the confirmation page.
func (h *notificationHandlers) tenant(c *gin.Context) {
	bot, ok := h.find(c, true)
	if !ok {
		return
	}
	if h.catalog != nil && bot.ChannelKind() != domain.BotChannelWeCom {
		c.JSON(200, gin.H{"tenantState": bot.TenantState, "candidate": bot.TenantCandidate, "tenantKey": bot.TenantKey, "configVersion": bot.ConfigVersion})
		return
	}
	if h.service == nil || h.service.Interactions == nil {
		c.JSON(409, gin.H{"error": "该渠道没有企业确认", "code": "channel_not_ready"})
		return
	}
	adapter, err := h.service.Interactions.Channel(bot)
	if err != nil || bot.ChannelKind() == domain.BotChannelWeCom {
		c.JSON(409, gin.H{"error": "该渠道没有企业确认", "code": "channel_not_ready"})
		return
	}
	secret, err := h.notificationCatalog().BotCredential(bot.ID)
	if err != nil {
		c.JSON(409, gin.H{"error": "机器人凭据不可用"})
		return
	}
	verified, verifyErr := adapter.Verify(c.Request.Context(), bot, botinteraction.Credential{Secret: secret})
	current, ok := h.find(c, true)
	if !ok {
		return
	}
	if current.ConfigVersion != bot.ConfigVersion {
		botSaveError(c, notificationstore.ErrBotConfigChanged)
		return
	}
	info := gin.H{"tenantState": current.TenantState, "candidate": current.TenantCandidate, "tenantKey": current.TenantKey, "configVersion": current.ConfigVersion}
	if verifyErr == nil {
		if verified.TenantName != "" && verified.TenantName != current.TenantName {
			if err := h.notificationCatalog().SetBotTenantName(current.ID, verified.TenantName, current.ConfigVersion); err != nil {
				if errors.Is(err, notificationstore.ErrBotConfigChanged) {
					botSaveError(c, err)
				} else {
					respondNotificationCatalogUnavailable(c)
				}
				return
			}
		}
		info["queried"] = gin.H{"tenantKey": verified.TenantKey, "tenantName": verified.TenantName}
	} else {
		info["queryError"] = verifyErr.Error()
	}
	c.JSON(200, info)
}

// tenantConfirm locks the candidate enterprise scope (Bot managers only).
func (h *notificationHandlers) tenantConfirm(c *gin.Context) {
	bot, ok := h.find(c, true)
	if !ok {
		return
	}
	if h.fixedStore != nil {
		if !requireWriteOrigin(c) {
			return
		}
	} else if !botBindingSameOrigin(c) {
		c.JSON(403, gin.H{"error": "请从平台页面操作"})
		return
	}
	var req struct {
		TenantKey     string `json:"tenantKey"`
		ConfigVersion int64  `json:"configVersion"`
		Rediscover    bool   `json:"rediscover"`
	}
	if !decode(c, &req) {
		return
	}
	var saved domain.NotificationBot
	var err error
	if req.Rediscover {
		saved, err = h.notificationCatalog().RediscoverBotTenant(bot.ID, req.ConfigVersion)
	} else {
		actor := int64(0)
		if user, ok := h.requestUser(c.Request, true); ok && user != nil {
			actor = user.ID
		}
		saved, err = h.notificationCatalog().ConfirmBotTenant(bot.ID, strings.TrimSpace(req.TenantKey), req.ConfigVersion, actor)
	}
	switch {
	case errors.Is(err, repo.ErrBotTenantCandidate):
		c.JSON(409, gin.H{"error": "企业候选已变化或与当前凭据不一致，请刷新后重新确认", "code": "tenant_candidate_mismatch"})
		return
	case err != nil:
		botSaveError(c, err)
		return
	}
	stored, err := h.notificationCatalog().NotificationBot(saved.ID)
	if err != nil {
		respond(c, err)
		return
	}
	c.JSON(200, stored)
}

func (h *notificationHandlers) sessions(c *gin.Context) {
	if h.fixedStore == nil && !h.requireNotificationWorkers(c) {
		return
	}
	bot, ok := h.find(c, true)
	if !ok {
		return
	}
	var chats []domain.BotChat
	var err error
	if h.bindings != nil {
		chats, err = h.bindings.ListExecutionBindingRecipients(c.Request.Context(), bot.ProjectID, bot.ID)
	} else if h.fixedStore != nil {
		chats, err = h.fixedStore.ListVerifiedNotificationRecipients(c.Request.Context(), bot)
	} else {
		chats, err = h.service.Sessions(c.Request.Context(), bot)
	}
	if err != nil && bot.ChannelKind() != domain.BotChannelWeCom {
		c.JSON(409, gin.H{"error": err.Error(), "code": "push_target_unavailable"})
		return
	}
	if err != nil {
		h.providerError(c, err)
		return
	}
	query := strings.ToLower(strings.TrimSpace(c.Query("q")))
	filtered := make([]domain.BotChat, 0, len(chats))
	for _, chat := range chats {
		if query == "" || strings.Contains(strings.ToLower(chat.Name), query) {
			filtered = append(filtered, chat)
		}
	}
	c.JSON(200, gin.H{"sessions": filtered, "total": len(chats), "checkedAt": time.Now().UTC()})
}
func (h *notificationHandlers) pushTrialRequest(c *gin.Context, action string) (repo.PushTrialRequest, bool) {
	key, exists := c.GetQuery("requestId")
	if !exists {
		return repo.PushTrialRequest{}, true
	}
	if key == "" || len(key) > 128 || strings.TrimSpace(key) != key {
		c.JSON(400, gin.H{"error": "requestId 无效", "code": "trial_request_invalid"})
		return repo.PushTrialRequest{}, false
	}
	request := repo.PushTrialRequest{RequestID: key, Action: action}
	if user, ok := h.requestUser(c.Request, true); ok && user != nil {
		request.ActorID = user.ID
	}
	return request, true
}

func respondPushTrialReconciliation(c *gin.Context, err error) bool {
	switch {
	case errors.Is(err, repo.ErrNotificationTrialConflict):
		c.JSON(409, gin.H{"error": err.Error(), "code": "CONFLICT"})
	case errors.Is(err, notification.ErrPushTrialPending):
		c.JSON(409, gin.H{"error": err.Error(), "code": "trial_pending"})
	default:
		return false
	}
	return true
}

func (h *notificationHandlers) test(c *gin.Context) {
	if !h.requireNotificationWorkers(c) {
		return
	}
	bot, ok := h.find(c, true)
	if !ok {
		return
	}
	if bot.Target == nil {
		c.JSON(400, gin.H{"error": "请先选择并保存接收会话"})
		return
	}
	request, ok := h.pushTrialRequest(c, "test")
	if !ok {
		return
	}
	if bot.ChannelKind() != domain.BotChannelWeCom {
		target, err := h.service.VerifyPushTargetForRequest(c.Request.Context(), bot, bot.Target.ID, request)
		if respondPushTrialReconciliation(c, err) {
			return
		}
		var failed *notification.PushTargetError
		switch {
		case errors.As(err, &failed):
			c.JSON(502, gin.H{"error": failed.Error(), "code": "push_trial_failed", "outcome": failed.Result.Outcome})
		case err != nil:
			c.JSON(409, gin.H{"error": err.Error(), "code": "push_target_unavailable"})
		default:
			c.JSON(200, gin.H{"success": true, "targetName": target.Name})
		}
		return
	}
	content := "### 平台通知测试\n机器人：" + bot.Name + "\n这是一条测试通知，不代表实际任务状态。"
	if request.RequestID != "" {
		receipt, err := h.service.SendWeComTrial(c.Request.Context(), bot, content, request)
		if respondPushTrialReconciliation(c, err) {
			return
		}
		switch {
		case err != nil:
			c.JSON(503, gin.H{"error": "试发结果待核对，请使用原请求 ID 重试", "code": "COMMIT_UNKNOWN"})
		case receipt.Target != nil:
			c.JSON(200, gin.H{"success": true, "targetName": receipt.Target.Name})
		default:
			c.JSON(502, gin.H{"error": receipt.Detail, "code": "push_trial_failed", "outcome": receipt.Outcome, "providerCode": receipt.ProviderCode})
		}
		return
	}
	item, err := h.repo.CreateImmediateNotificationDelivery(domain.NotificationDelivery{
		ID: "test-" + randomID(), ProjectID: bot.ProjectID, BotID: bot.ID, EventType: "test",
		TargetID: bot.Target.ID, TargetName: bot.Target.Name, Content: content,
		Status: "sending", Attempts: 1, LeaseToken: randomID(),
	})
	if err != nil {
		respond(c, err)
		return
	}
	now := item.CreatedAt
	if err := h.service.Send(c.Request.Context(), bot, bot.Target.ID, content); err != nil {
		status := "failed"
		var pe *notification.ProviderError
		if errors.As(err, &pe) {
			switch pe.Code {
			case 850003, 853004:
				status = "awaiting_authorization"
			case 404:
				status = "target_unavailable"
			}
		}
		_ = h.repo.FinishNotification(item, status, err.Error(), now)
		h.providerError(c, err)
		return
	}
	if err := h.repo.FinishNotification(item, "sent", "", now); err != nil {
		respond(c, err)
		return
	}
	c.JSON(200, gin.H{"success": true, "targetName": bot.Target.Name})
}

// verifyTarget sends a trial proactive message to a bound member without
// changing the notification target, so the member becomes a verified push
// target (for example before switching an expired DingTalk reply).
func (h *notificationHandlers) verifyTarget(c *gin.Context) {
	if !h.requireNotificationWorkers(c) {
		return
	}
	bot, ok := h.find(c, true)
	if !ok {
		return
	}
	if bot.ChannelKind() == domain.BotChannelWeCom {
		c.JSON(409, gin.H{"error": "企业微信不需要试发验证", "code": "state_conflict"})
		return
	}
	if !botBindingSameOrigin(c) {
		c.JSON(403, gin.H{"error": "请从平台页面操作"})
		return
	}
	var req struct {
		TargetID string `json:"targetId"`
	}
	if !decode(c, &req) {
		return
	}
	request, ok := h.pushTrialRequest(c, "verify-target")
	if !ok {
		return
	}
	target, err := h.service.VerifyPushTargetForRequest(c.Request.Context(), bot, strings.TrimSpace(req.TargetID), request)
	if respondPushTrialReconciliation(c, err) {
		return
	}
	var failed *notification.PushTargetError
	switch {
	case errors.As(err, &failed):
		c.JSON(502, gin.H{"error": "试发未成功：" + failed.Error(), "code": "push_trial_failed", "outcome": failed.Result.Outcome})
	case errors.Is(err, notification.ErrPushTargetUnverified):
		c.JSON(409, gin.H{"error": "只能试发给已在本 Bot 单聊中绑定平台账号的成员", "code": "push_target_unverified"})
	case err != nil:
		c.JSON(409, gin.H{"error": err.Error(), "code": "push_target_unavailable"})
	default:
		c.JSON(200, target)
	}
}

func (h *notificationHandlers) providerError(c *gin.Context, err error) {
	code := 0
	var pe *notification.ProviderError
	if errors.As(err, &pe) {
		code = pe.Code
	}
	c.JSON(502, gin.H{"error": err.Error(), "code": code})
}
func (h *notificationHandlers) deliveries(c *gin.Context) {
	if h.fixedStore == nil && !h.requireNotificationWorkers(c) {
		return
	}
	projectID := strings.TrimSpace(c.Query("projectId"))
	if !h.access(c, projectID, false) {
		return
	}
	var items []domain.NotificationDelivery
	var err error
	if h.fixedStore != nil {
		items, err = h.fixedStore.ListExecutionDeliveries(c.Request.Context(), projectID)
	} else {
		items, err = h.repo.NotificationDeliveries(projectID)
	}
	if err != nil {
		respond(c, err)
		return
	}
	c.JSON(200, items)
}
func (h *notificationHandlers) retry(c *gin.Context) { h.deliveryAction(c, false) }

func (h *notificationHandlers) confirm(c *gin.Context) { h.deliveryAction(c, true) }

func (h *notificationHandlers) deliveryAction(c *gin.Context, confirm bool) {
	if h.fixedStore != nil {
		h.fixedDeliveryAction(c, confirm)
		return
	}
	if !h.requireNotificationWorkers(c) {
		return
	}
	projectID := strings.TrimSpace(c.Query("projectId"))
	if !h.access(c, projectID, true) {
		return
	}
	// Only a Bot manager may resend to its configured recipient.
	item, err := h.repo.NotificationDelivery(c.Param("deliveryId"))
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && item.ProjectID != projectID) {
		c.JSON(404, gin.H{"error": "发送记录不存在"})
		return
	}
	if err != nil {
		respond(c, err)
		return
	}
	bot, ok := h.readNotificationBot(c, item.BotID, "机器人已删除")
	if !ok || !h.managed(c, bot) {
		return
	}
	actor := int64(0)
	if user, ok := h.requestUser(c.Request, true); ok && user != nil {
		actor = user.ID
	}
	requestID, keyed := c.GetQuery("requestId")
	generation, fenced := c.GetQuery("expectedGeneration")
	if keyed || fenced {
		version, parseErr := strconv.ParseInt(generation, 10, 32)
		if parseErr != nil || version < 0 || requestID == "" || len(requestID) > 128 || strings.TrimSpace(requestID) != requestID {
			c.JSON(400, gin.H{"error": "请同时提供有效的 requestId 和 expectedGeneration"})
			return
		}
		if confirm {
			err = h.repo.ConfirmNotificationReceivedWithReceipt(c.Request.Context(), projectID, item.ID, actor, requestID, int(version))
		} else {
			err = h.repo.RetryNotificationWithReceipt(c.Request.Context(), projectID, item.ID, actor, requestID, int(version))
		}
	} else if confirm {
		err = h.repo.ConfirmNotificationReceived(projectID, item.ID, actor)
	} else {
		err = h.repo.RetryNotification(projectID, item.ID)
	}
	switch {
	case errors.Is(err, gorm.ErrRecordNotFound):
		if confirm {
			c.JSON(409, gin.H{"error": "当前发送代次不可确认收到"})
			return
		}
		c.JSON(409, gin.H{"error": "当前记录不可重试"})
	case errors.Is(err, repo.ErrNotificationActionConflict):
		c.JSON(409, gin.H{"error": "该请求 ID 已用于其他发送记录操作", "code": "CONFLICT"})
	case errors.Is(err, repo.ErrNotificationActionUnknown):
		c.JSON(503, gin.H{"error": "提交结果未知，请使用原请求 ID 重试", "code": "COMMIT_UNKNOWN"})
	default:
		respond(c, err)
	}
}

func (h *notificationHandlers) preview(c *gin.Context) {
	var req struct {
		ProjectID  string                     `json:"projectId"`
		Binding    domain.NotificationBinding `json:"binding"`
		SourceType string                     `json:"sourceType"`
	}
	if !decode(c, &req) {
		return
	}
	if !h.access(c, req.ProjectID, false) {
		return
	}
	project, _ := h.executionProject(req.ProjectID)
	values := map[string]string{"project": project.Name, "workflow": "需求交付流程", "node": "实现功能", "status": "节点已完成", "issue.title": "登录校验优化", "issue.id": "示例需求", "task.name": "每日进度汇总", "input": "优化登录校验并完成验证", "error": "示例错误（仅失败时可用）"}
	if req.Binding.Scope == "run" {
		values["status"] = "LOOP 已完成"
		values["node"] = "全部节点"
	}
	if req.SourceType == "schedule_job" || req.SourceType == "assistant_task" {
		values["status"] = "任务已完成"
	}
	result := "已完成登录校验优化，并通过相关测试。\n\n```notification\n{\"title\":\"登录校验优化进展\",\"summary\":\"已完成校验优化，相关测试通过。\",\"body\":\"已完成校验优化，相关测试通过。后续可进行人工验收。\"}\n```"
	if req.Binding.Scope == "run" {
		result = domain.BuildWorkflowNotificationResult(domain.Run{WorkflowSnapshot: domain.WorkflowDefinition{Name: "需求交付流程", Nodes: []domain.WorkflowNode{{ID: "plan", Name: "需求分析"}, {ID: "impl", Name: "实现与验证"}}}, Nodes: map[string]*domain.NodeRun{"plan": {Status: "succeeded", Output: "已明确验收标准"}, "impl": {Status: "succeeded", Output: result}}})
	}
	content, source, err := domain.RenderNotification(req.Binding, domain.NotificationContext{Values: values, Result: result, Fallback: "示例执行已完成", SourceType: req.SourceType})
	if err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	link := h.service.PublicAddress() + "/#/runs/example"
	content = strings.ReplaceAll(content, domain.NotificationURLMarker, link)
	c.JSON(200, gin.H{"content": content, "contentSource": source, "note": "示例预览，不发送消息；AI 内容在实际执行时生成"})
}
