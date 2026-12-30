// SPDX-License-Identifier: GPL-3.0-only

// Package notificationstore defines the persistence boundary for notification
// configuration and workflow references.
package notificationstore

import (
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
)

type Catalog interface {
	NotificationBots(projectID string) ([]domain.NotificationBot, error)
	NotificationBot(id string) (domain.NotificationBot, error)
	SaveNotificationBotChecked(bot domain.NotificationBot, secret string, expectedVersion *int64) (domain.NotificationBot, error)
	DeleteNotificationBot(id string) error
	BotCredential(botID string) (string, error)
	ConfirmBotTenant(id, tenantKey string, expectedVersion int64, actor int64) (domain.NotificationBot, error)
	RediscoverBotTenant(id string, expectedVersion int64) (domain.NotificationBot, error)
	SetBotTenantName(id, name string, expectedVersion int64) error
}

var (
	ErrBotNotFound                 = errors.New("notification bot not found")
	ErrBotConfigChanged            = errors.New("config_changed")
	ErrBotImmutableField           = errors.New("机器人渠道、项目和应用标识创建后不可修改，请新建配置")
	ErrBotTenantCandidate          = errors.New("tenant_candidate_mismatch")
	ErrInteractiveBotAlreadyExists = errors.New("同一企业微信 Bot 只能有一个启用的对话配置")
	ErrTargetUnverified            = errors.New("接收成员未绑定或未完成试发验证")
)

type storedBotCredential struct {
	Secret string `json:"secret"`
}

func credentialAAD(id, channel string) string {
	return "bot-credential|" + id + "|" + (domain.NotificationBot{Channel: channel}).ChannelKind()
}

// SealBotSecret uses the SQL credential envelope, which binds it to the
// immutable configuration ID and provider channel.
func SealBotSecret(keys *credcrypt.Keyring, id, channel, secret string) (string, error) {
	plain, err := json.Marshal(storedBotCredential{Secret: secret})
	if err != nil {
		return "", err
	}
	return keys.Seal(plain, credentialAAD(id, channel))
}

func OpenBotSecret(keys *credcrypt.Keyring, id, channel, sealed string) (string, error) {
	plain, err := keys.Open(sealed, credentialAAD(id, channel))
	if err != nil {
		return "", err
	}
	var value storedBotCredential
	if err := json.Unmarshal(plain, &value); err != nil {
		return "", credcrypt.ErrDecrypt
	}
	return value.Secret, nil
}

// ValidateBindings checks the portable binding rules before looking up
// project-specific channel and recipient state in the selected datastore.
func ValidateBindings(bindings []domain.NotificationBinding, task bool, checkBot func(string) error) error {
	if len(bindings) > 3 {
		return errors.New("最多配置 3 个通知 Bot")
	}
	seen := make(map[string]bool, len(bindings))
	for _, binding := range bindings {
		if binding.BotID == "" || seen[binding.BotID] {
			return errors.New("通知 Bot 不能为空或重复")
		}
		seen[binding.BotID] = true
		if err := domain.ValidateNotificationBinding(binding); err != nil {
			return err
		}
		if task && (binding.Scope == "run" || slices.Contains(binding.Events, "waiting")) {
			return errors.New("定时任务通知仅支持成功或失败")
		}
		if err := checkBot(binding.BotID); err != nil {
			return err
		}
	}
	return nil
}
