// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const notificationTargets = "execution_notification_targets"

type notificationTargetID struct {
	BotID    string `bson:"bot_id"`
	TargetID string `bson:"target_id"`
}

type notificationTargetDoc struct {
	ID                notificationTargetID `bson:"_id"`
	ProjectID         string               `bson:"project_id"`
	TenantKey         string               `bson:"tenant_key"`
	UserID            int64                `bson:"user_id"`
	IdentityBindingID string               `bson:"identity_binding_id"`
	BindingRevision   string               `bson:"binding_revision"`
	BindingUpdatedNS  int64                `bson:"binding_updated_ns"`
	Name              string               `bson:"name"`
	CredentialVersion int64                `bson:"credential_version"`
	VerifiedAtNS      int64                `bson:"verified_at_ns,omitempty"`
	TrialID           string               `bson:"trial_id,omitempty"`
	ProviderMessageID string               `bson:"provider_message_id,omitempty"`
	ActiveTrialID     string               `bson:"active_trial_id,omitempty"`
	Revoked           bool                 `bson:"revoked,omitempty"`
}

func notificationTargetFilter(botID, targetID string) bson.D {
	return bson.D{{Key: "_id", Value: notificationTargetID{BotID: botID, TargetID: targetID}}}
}

func (r *NotificationsRepo) notificationRecipientEligible(ctx context.Context, projectID string, userID int64) (bool, error) {
	if userID <= 0 {
		return false, nil
	}
	var project projectDoc
	err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(projectID)).Decode(&project)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return project.ArchivedAtNS == nil && project.membership().HasMember(userID), nil
}

func (r *NotificationsRepo) verifiedTarget(ctx context.Context, bot domain.NotificationBot, targetID string) (domain.BotChat, error) {
	target, err := r.notificationTargetSnapshot(ctx, bot, targetID)
	if err != nil {
		return domain.BotChat{}, err
	}
	eligible, err := r.notificationRecipientEligible(ctx, bot.ProjectID, target.UserID)
	if err != nil {
		return domain.BotChat{}, err
	}
	if !eligible {
		return domain.BotChat{}, notificationstore.ErrTargetUnverified
	}
	verifiedAt := time.Unix(0, target.VerifiedAtNS).UTC()
	return domain.BotChat{ID: target.ID.TargetID, Name: target.Name, Type: "single", VerifiedAt: &verifiedAt}, nil
}

func (r *NotificationsRepo) notificationTargetSnapshot(ctx context.Context, bot domain.NotificationBot, targetID string) (notificationTargetDoc, error) {
	if !bot.Enabled || targetID == "" || bot.TenantState != domain.BotTenantLocked || bot.TenantKey == "" ||
		bot.CredentialVersion <= 0 || bot.ChannelKind() == domain.BotChannelWeCom {
		return notificationTargetDoc{}, notificationstore.ErrTargetUnverified
	}
	var target notificationTargetDoc
	err := r.db.Collection(notificationTargets).FindOne(ctx, notificationTargetFilter(bot.ID, targetID)).Decode(&target)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil &&
		(target.Revoked || target.ProjectID != bot.ProjectID || target.TenantKey != bot.TenantKey || target.CredentialVersion != bot.CredentialVersion ||
			target.VerifiedAtNS <= 0 || target.TrialID == "" || target.ProviderMessageID == "" || target.BindingRevision == "") {
		return notificationTargetDoc{}, notificationstore.ErrTargetUnverified
	}
	return target, err
}

// RecordNotificationRecipient accepts a confirmed identity from the trusted
// private-chat binding handler. It never marks a recipient verified.
func (r *NotificationsRepo) RecordNotificationRecipient(ctx context.Context, snapshot domain.NotificationBot, binding domain.BotUserBinding) (string, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (string, error) {
		bot, err := r.notificationBotForRecipientEvent(ctx, snapshot)
		if err != nil {
			return "", err
		}
		if binding.ID == "" || binding.ConfigID != bot.ID || binding.BotID != bot.IdentityScope() ||
			binding.Channel != bot.ChannelKind() || strings.TrimSpace(binding.SenderID) == "" || len(binding.SenderID) > 191 || binding.UpdatedAt.IsZero() {
			return "", notificationstore.ErrTargetUnverified
		}
		ok, err := r.notificationRecipientEligible(ctx, bot.ProjectID, binding.UserID)
		if err != nil {
			return "", err
		}
		if !ok {
			return "", notificationstore.ErrTargetUnverified
		}
		var old notificationTargetDoc
		filter := notificationTargetFilter(bot.ID, binding.SenderID)
		collection := r.db.Collection(notificationTargets)
		err = collection.FindOne(ctx, filter).Decode(&old)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return "", err
		}
		boundAt := binding.UpdatedAt.UnixNano()
		if old.BindingUpdatedNS > boundAt || old.BindingUpdatedNS == boundAt &&
			(old.Revoked || old.IdentityBindingID != binding.ID || old.UserID != binding.UserID) {
			return "", notificationstore.ErrTargetUnverified
		}
		if !old.Revoked && old.IdentityBindingID == binding.ID && old.UserID == binding.UserID && old.CredentialVersion == bot.CredentialVersion &&
			old.ProjectID == bot.ProjectID && old.TenantKey == bot.TenantKey && old.BindingUpdatedNS == boundAt {
			return old.BindingRevision, nil
		}
		stored := notificationTargetDoc{
			ID: notificationTargetID{BotID: bot.ID, TargetID: binding.SenderID}, ProjectID: bot.ProjectID,
			TenantKey: bot.TenantKey, UserID: binding.UserID, IdentityBindingID: binding.ID,
			BindingRevision: bson.NewObjectID().Hex(), BindingUpdatedNS: boundAt,
			Name: truncateNotificationMetadata(binding.SenderName), CredentialVersion: bot.CredentialVersion,
		}
		_, err = collection.ReplaceOne(ctx, filter, stored, options.Replace().SetUpsert(true))
		return stored.BindingRevision, err
	})
}

// RecordVerifiedNotificationTrial is the storage boundary for a trusted
// delivery worker's successful trial receipt. It is not an HTTP setter.
func (r *NotificationsRepo) RecordVerifiedNotificationTrial(ctx context.Context, snapshot domain.NotificationBot, bindingRevision string, receipt domain.NotificationDelivery) error {
	if bindingRevision == "" || receipt.ID == "" || receipt.EventType != "test" || receipt.TargetType != "single" ||
		receipt.TargetID == "" || receipt.Status != "sent" || receipt.PlatformMessageID == "" ||
		receipt.SendKey == "" || receipt.SendStartedAtUS <= 0 ||
		receipt.DeliveryGeneration <= 0 || receipt.SentAt == nil || receipt.SentAt.UnixMicro() < receipt.SendStartedAtUS {
		return notificationstore.ErrTargetUnverified
	}
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		bot, err := r.notificationBotForRecipientEvent(ctx, snapshot)
		if err != nil {
			return struct{}{}, err
		}
		if receipt.BotID != bot.ID || receipt.ProjectID != bot.ProjectID {
			return struct{}{}, notificationstore.ErrTargetUnverified
		}
		var target notificationTargetDoc
		filter := notificationTargetFilter(bot.ID, receipt.TargetID)
		collection := r.db.Collection(notificationTargets)
		err = collection.FindOne(ctx, filter).Decode(&target)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (target.Revoked || target.BindingRevision != bindingRevision ||
			receipt.SendStartedAtUS < time.Unix(0, target.BindingUpdatedNS).UnixMicro() ||
			target.CredentialVersion != bot.CredentialVersion || target.ProjectID != bot.ProjectID || target.TenantKey != bot.TenantKey) {
			return struct{}{}, notificationstore.ErrTargetUnverified
		}
		if err != nil {
			return struct{}{}, err
		}
		ok, err := r.notificationRecipientEligible(ctx, bot.ProjectID, target.UserID)
		if err != nil {
			return struct{}{}, err
		}
		if !ok {
			return struct{}{}, notificationstore.ErrTargetUnverified
		}
		if target.VerifiedAtNS >= receipt.SentAt.UnixNano() {
			return struct{}{}, nil
		}
		target.VerifiedAtNS, target.TrialID, target.ProviderMessageID = receipt.SentAt.UnixNano(), receipt.ID, receipt.PlatformMessageID
		_, err = collection.ReplaceOne(ctx, filter, target)
		return struct{}{}, err
	})
	return err
}

func (r *NotificationsRepo) RevokeNotificationRecipient(ctx context.Context, botID, targetID, bindingRevision string, userID int64) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		doc, err := r.readBot(ctx, botID, true)
		if err != nil {
			return struct{}{}, err
		}
		if doc.Deleted || bindingRevision == "" || userID <= 0 {
			return struct{}{}, notificationstore.ErrTargetUnverified
		}
		filter := append(notificationTargetFilter(botID, targetID), bson.E{Key: "binding_revision", Value: bindingRevision}, bson.E{Key: "user_id", Value: userID})
		update := bson.D{
			{Key: "$set", Value: bson.D{{Key: "revoked", Value: true}}},
			{Key: "$unset", Value: bson.D{{Key: "verified_at_ns", Value: ""}, {Key: "trial_id", Value: ""}, {Key: "provider_message_id", Value: ""}}},
		}
		_, err = r.db.Collection(notificationTargets).UpdateOne(ctx, filter, update)
		return struct{}{}, err
	})
	return err
}

func (r *NotificationsRepo) notificationBotForRecipientEvent(ctx context.Context, snapshot domain.NotificationBot) (domain.NotificationBot, error) {
	doc, err := r.readBot(ctx, snapshot.ID, true)
	if err != nil {
		return domain.NotificationBot{}, err
	}
	bot, err := doc.bot()
	if err != nil {
		return domain.NotificationBot{}, err
	}
	if !bot.Enabled || !bot.SecretConfigured || bot.ProjectID != snapshot.ProjectID || bot.ConfigVersion != snapshot.ConfigVersion ||
		bot.CredentialVersion != snapshot.CredentialVersion || bot.TenantKey != snapshot.TenantKey ||
		bot.TenantState != domain.BotTenantLocked || bot.TenantKey == "" || bot.ChannelKind() == domain.BotChannelWeCom {
		return domain.NotificationBot{}, notificationstore.ErrTargetUnverified
	}
	return bot, nil
}

func (r *NotificationsRepo) ValidateWorkflowNotificationBindings(ctx context.Context, projectID string, bindings []domain.NotificationBinding) error {
	validate := func(ctx context.Context) error {
		return notificationstore.ValidateBindings(bindings, false, func(botID string) error {
			doc, err := r.readBot(ctx, botID, true)
			if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (doc.Deleted || doc.ProjectID != projectID) {
				return errors.New("通知 Bot 不属于当前项目")
			}
			if err != nil {
				return err
			}
			bot, err := r.publicBot(ctx, doc)
			if err != nil {
				return err
			}
			if bot.Target == nil || !bot.Enabled || !bot.SecretConfigured {
				return notificationstore.ErrTargetUnverified
			}
			return nil
		})
	}
	if mongo.SessionFromContext(ctx) != nil {
		return validate(ctx)
	}
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		return struct{}{}, validate(ctx)
	})
	return err
}
