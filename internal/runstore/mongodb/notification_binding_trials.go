// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	notificationTrials = "execution_notification_trials"
	trialSendDuration  = 45 * time.Second
)

var _ notificationstore.ExecutionTrialStore = (*NotificationsRepo)(nil)

type notificationTrialDoc struct {
	ID                string          `bson:"_id"`
	Fingerprint       string          `bson:"fingerprint"`
	ProjectID         string          `bson:"project_id"`
	BotID             string          `bson:"bot_id"`
	TargetID          string          `bson:"target_id"`
	ActorID           int64           `bson:"actor_id"`
	ConfigVersion     int64           `bson:"config_version"`
	CredentialVersion int64           `bson:"credential_version"`
	BindingRevision   string          `bson:"binding_revision"`
	UserID            int64           `bson:"user_id"`
	Tenant            string          `bson:"tenant"`
	State             string          `bson:"state"`
	Detail            string          `bson:"detail,omitempty"`
	SendKey           string          `bson:"send_key"`
	StartedAt         time.Time       `bson:"started_at"`
	Deadline          time.Time       `bson:"deadline"`
	FinishedAt        time.Time       `bson:"finished_at,omitempty"`
	ProviderMessageID string          `bson:"provider_message_id,omitempty"`
	Target            *domain.BotChat `bson:"target,omitempty"`
}

func (d notificationTrialDoc) receipt() *notificationstore.ExecutionTrialReceipt {
	return &notificationstore.ExecutionTrialReceipt{ID: d.ID, Status: d.State, Detail: d.Detail, Target: d.Target}
}

type executionTrialBegin struct {
	intent  *notificationstore.ExecutionTrialIntent
	receipt *notificationstore.ExecutionTrialReceipt
}

func (r *NotificationsRepo) BeginExecutionPushTrial(ctx context.Context, request notificationstore.ExecutionTrialRequest,
) (*notificationstore.ExecutionTrialIntent, *notificationstore.ExecutionTrialReceipt, error) {
	if request.BotID == "" || request.ProjectID == "" || !validIncomingNotificationIdentity(request.TargetID) || request.ActorID <= 0 ||
		request.ExpectedConfigVersion <= 0 || request.RequestID == "" || len(request.RequestID) > 128 || !validIncomingNotificationIdentity(request.RequestID) {
		return nil, nil, apperr.New(apperr.Invalid, "请提供试发请求 ID、接收人和当前机器人配置版本")
	}
	// The transport reads the current configuration before every request. A
	// later rename/selection must not turn an exact receipt replay into a new
	// provider call. The version still fences the first attempt below.
	fingerprint, err := json.Marshal([]any{request.BotID, request.TargetID})
	if err != nil {
		return nil, nil, err
	}
	id := executionNotificationID(fmt.Sprintf("trial\x00%s\x00%d\x00%s", request.ProjectID, request.ActorID, request.RequestID))
	fingerprintHash := executionNotificationID(string(fingerprint))
	started, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (executionTrialBegin, error) {
		var zero executionTrialBegin
		if err := r.lockExecutionDeliveryManager(ctx, domain.NotificationDelivery{BotID: request.BotID, ProjectID: request.ProjectID},
			notificationstore.DeliveryAction{ActorID: request.ActorID, AllowlistedAdmin: request.AllowlistedAdmin}); err != nil {
			return zero, err
		}
		now, err := notificationServerNow(ctx, r.db)
		if err != nil {
			return zero, err
		}
		collection := r.db.Collection(notificationTrials)
		var prior notificationTrialDoc
		err = collection.FindOne(ctx, idFilter(id)).Decode(&prior)
		if err == nil {
			if prior.Fingerprint != fingerprintHash {
				return zero, notificationstore.ErrTrialConflict
			}
			if err := settleExpiredNotificationTrial(ctx, collection, &prior, now); err != nil {
				return zero, err
			}
			return executionTrialBegin{receipt: prior.receipt()}, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return zero, err
		}
		doc, err := r.readBot(ctx, request.BotID, false)
		if err != nil {
			return zero, err
		}
		bot, err := doc.bot()
		if err != nil {
			return zero, err
		}
		if bot.ConfigVersion != request.ExpectedConfigVersion {
			return zero, notificationstore.ErrBotConfigChanged
		}
		target, err := r.currentExecutionTrialRecipient(ctx, bot, request.TargetID)
		if err != nil {
			return zero, err
		}
		if target.ActiveTrialID != "" {
			var active notificationTrialDoc
			if err := collection.FindOne(ctx, idFilter(target.ActiveTrialID)).Decode(&active); err != nil {
				return zero, err
			}
			if err := settleExpiredNotificationTrial(ctx, collection, &active, now); err != nil {
				return zero, err
			}
			if active.State == notificationstore.DeliverySending {
				return zero, notificationstore.ErrTrialSuperseded
			}
		}
		secret, err := notificationstore.OpenBotSecret(r.keys, bot.ID, bot.ChannelKind(), doc.Credential)
		if err != nil {
			return zero, err
		}
		trial := notificationTrialDoc{ID: id, Fingerprint: fingerprintHash, ProjectID: bot.ProjectID, BotID: bot.ID,
			TargetID: request.TargetID, ActorID: request.ActorID, ConfigVersion: bot.ConfigVersion, CredentialVersion: bot.CredentialVersion,
			BindingRevision: target.BindingRevision, UserID: target.UserID, Tenant: bot.TenantKey, State: notificationstore.DeliverySending,
			SendKey: executionNotificationID("trial-send:" + id)[:32], StartedAt: now, Deadline: now.Add(trialSendDuration)}
		if _, err := collection.InsertOne(ctx, trial); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				err = errWriteRace
			}
			return zero, err
		}
		target.ActiveTrialID = trial.ID
		if _, err := r.db.Collection(notificationTargets).ReplaceOne(ctx, notificationTargetFilter(bot.ID, request.TargetID), target); err != nil {
			return zero, err
		}
		chat := domain.BotChat{ID: request.TargetID, Name: target.Name, Type: "single"}
		return executionTrialBegin{intent: &notificationstore.ExecutionTrialIntent{ID: trial.ID, Bot: bot, Target: chat, Secret: secret,
			SendKey: trial.SendKey, Deadline: trial.Deadline}}, nil
	})
	return started.intent, started.receipt, err
}

func settleExpiredNotificationTrial(ctx context.Context, collection *mongo.Collection, trial *notificationTrialDoc, now time.Time) error {
	if trial.State == notificationstore.DeliverySending && !trial.Deadline.After(now) {
		trial.State, trial.Detail, trial.FinishedAt = notificationstore.DeliveryUnknown, "试发结果待核实", now
		_, err := collection.ReplaceOne(ctx, idFilter(trial.ID), *trial)
		return err
	}
	return nil
}

func (r *NotificationsRepo) currentExecutionTrialRecipient(ctx context.Context, bot domain.NotificationBot, targetID string) (notificationTargetDoc, error) {
	if !bot.Enabled || !bot.SecretConfigured || !incomingNotificationProvider(bot.ChannelKind()) || bot.TenantState != domain.BotTenantLocked || bot.TenantKey == "" {
		return notificationTargetDoc{}, notificationstore.ErrTargetUnverified
	}
	var target notificationTargetDoc
	err := r.db.Collection(notificationTargets).FindOne(ctx, notificationTargetFilter(bot.ID, targetID)).Decode(&target)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (target.Revoked || target.ProjectID != bot.ProjectID ||
		target.TenantKey != bot.TenantKey || target.CredentialVersion != bot.CredentialVersion || target.BindingRevision == "" || target.IdentityBindingID == "") {
		return notificationTargetDoc{}, notificationstore.ErrTargetUnverified
	}
	if err != nil {
		return notificationTargetDoc{}, err
	}
	eligible, err := r.notificationRecipientEligible(ctx, bot.ProjectID, target.UserID)
	if err == nil && !eligible {
		err = notificationstore.ErrTargetUnverified
	}
	return target, err
}

func (r *NotificationsRepo) FinishExecutionPushTrial(ctx context.Context, intent notificationstore.ExecutionTrialIntent,
	result notificationstore.ExecutionSendResult,
) (notificationstore.ExecutionTrialReceipt, error) {
	var zero notificationstore.ExecutionTrialReceipt
	if intent.ID == "" || intent.SendKey == "" {
		return zero, notificationstore.ErrTrialSuperseded
	}
	if err := rejectInvalidExecutionResult(result.Status); err != nil || result.Status == notificationstore.DeliveryPending {
		return zero, apperr.New(apperr.Invalid, "不支持该试发结果")
	}
	if result.Status == notificationstore.DeliverySent && (strings.TrimSpace(result.ProviderMessageID) == "" || len(result.ProviderMessageID) > 191) {
		result.Status, result.Detail = notificationstore.DeliveryUnknown, "试发没有提供可核对的回执"
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (notificationstore.ExecutionTrialReceipt, error) {
		collection := r.db.Collection(notificationTrials)
		var trial notificationTrialDoc
		err := collection.FindOne(ctx, idFilter(intent.ID)).Decode(&trial)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (trial.SendKey != intent.SendKey || trial.BotID != intent.Bot.ID || trial.TargetID != intent.Target.ID) {
			return zero, notificationstore.ErrTrialSuperseded
		}
		if err != nil {
			return zero, err
		}
		if trial.State != notificationstore.DeliverySending && !(trial.State == notificationstore.DeliveryUnknown && result.Status == notificationstore.DeliverySent) {
			return *trial.receipt(), nil
		}
		now, err := notificationServerNow(ctx, r.db)
		if err != nil {
			return zero, err
		}
		trial.State, trial.Detail, trial.FinishedAt = result.Status, truncateNotificationMetadata(result.Detail), now
		if result.Status == notificationstore.DeliverySent {
			trial.ProviderMessageID = strings.TrimSpace(result.ProviderMessageID)
			trial.Target, err = r.verifyExecutionTrialReceipt(ctx, trial)
			if errors.Is(err, notificationstore.ErrTargetUnverified) || errors.Is(err, mongo.ErrNoDocuments) {
				trial.State, trial.Detail, err = notificationstore.DeliveryTargetUnavailable, "试发已返回回执，接收绑定或配置已变更", nil
			}
			if err != nil {
				return zero, err
			}
		}
		if _, err := collection.ReplaceOne(ctx, idFilter(trial.ID), trial); err != nil {
			return zero, err
		}
		return *trial.receipt(), nil
	})
}

func (r *NotificationsRepo) verifyExecutionTrialReceipt(ctx context.Context, trial notificationTrialDoc) (*domain.BotChat, error) {
	project, err := r.readBindingProject(ctx, trial.ProjectID, true)
	if err != nil {
		return nil, err
	}
	if project.ArchivedAtNS != nil || !project.membership().HasMember(trial.UserID) {
		return nil, notificationstore.ErrTargetUnverified
	}
	doc, err := r.readBot(ctx, trial.BotID, true)
	if err != nil {
		return nil, err
	}
	bot, err := doc.bot()
	if err != nil {
		return nil, err
	}
	if bot.ProjectID != trial.ProjectID || bot.ConfigVersion != trial.ConfigVersion || bot.CredentialVersion != trial.CredentialVersion || bot.TenantKey != trial.Tenant {
		return nil, notificationstore.ErrTargetUnverified
	}
	target, err := r.currentExecutionTrialRecipient(ctx, bot, trial.TargetID)
	if err != nil {
		return nil, err
	}
	if target.BindingRevision != trial.BindingRevision || target.UserID != trial.UserID || target.ActiveTrialID != trial.ID {
		return nil, notificationstore.ErrTargetUnverified
	}
	target.VerifiedAtNS, target.TrialID, target.ProviderMessageID = trial.FinishedAt.UnixNano(), trial.ID, trial.ProviderMessageID
	if _, err := r.db.Collection(notificationTargets).ReplaceOne(ctx, notificationTargetFilter(bot.ID, trial.TargetID), target); err != nil {
		return nil, err
	}
	return &domain.BotChat{ID: trial.TargetID, Name: target.Name, Type: "single", VerifiedAt: &trial.FinishedAt}, nil
}
