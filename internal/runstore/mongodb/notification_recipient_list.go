// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (r *NotificationsRepo) ListVerifiedNotificationRecipients(ctx context.Context, snapshot domain.NotificationBot) ([]domain.BotChat, error) {
	return r.listExecutionNotificationRecipients(ctx, snapshot.ProjectID, snapshot.ID, snapshot.ConfigVersion, false)
}

func (r *NotificationsRepo) ListExecutionBindingRecipients(ctx context.Context, projectID, botID string) ([]domain.BotChat, error) {
	return r.listExecutionNotificationRecipients(ctx, projectID, botID, 0, true)
}

func (r *NotificationsRepo) listExecutionNotificationRecipients(ctx context.Context, projectID, botID string,
	expectedConfigVersion int64, includeUnverified bool,
) ([]domain.BotChat, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.BotChat, error) {
		doc, err := r.readBot(ctx, botID, false)
		if err != nil {
			return nil, err
		}
		bot, err := doc.bot()
		if err != nil {
			return nil, err
		}
		if !bot.Enabled || !bot.SecretConfigured || bot.ProjectID != projectID || expectedConfigVersion != 0 && bot.ConfigVersion != expectedConfigVersion ||
			bot.TenantState != domain.BotTenantLocked || bot.TenantKey == "" || bot.ChannelKind() == domain.BotChannelWeCom {
			return nil, notificationstore.ErrTargetUnverified
		}
		var project projectDoc
		if err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(bot.ProjectID)).Decode(&project); err != nil {
			return nil, err
		}
		if project.ArchivedAtNS != nil {
			return []domain.BotChat{}, nil
		}
		membership := project.membership()
		filter := bson.D{{Key: "project_id", Value: bot.ProjectID}, {Key: "_id.bot_id", Value: bot.ID},
			{Key: "tenant_key", Value: bot.TenantKey}, {Key: "credential_version", Value: bot.CredentialVersion},
			{Key: "revoked", Value: bson.D{{Key: "$ne", Value: true}}}}
		if !includeUnverified {
			filter = append(filter, bson.E{Key: "verified_at_ns", Value: bson.D{{Key: "$gt", Value: int64(0)}}})
		}
		order := options.Find().SetSort(bson.D{{Key: "name", Value: 1}, {Key: "_id", Value: 1}}).SetLimit(500)
		rows, err := r.db.Collection(notificationTargets).Find(ctx, filter, order)
		if err != nil {
			return nil, err
		}
		var targets []notificationTargetDoc
		if err := rows.All(ctx, &targets); err != nil {
			return nil, err
		}
		out := make([]domain.BotChat, 0, len(targets))
		for _, target := range targets {
			if target.BindingRevision == "" || !membership.HasMember(target.UserID) {
				continue
			}
			chat := domain.BotChat{ID: target.ID.TargetID, Name: target.Name, Type: "single"}
			if target.VerifiedAtNS > 0 && target.TrialID != "" && target.ProviderMessageID != "" {
				verified := time.Unix(0, target.VerifiedAtNS).UTC()
				chat.VerifiedAt = &verified
			}
			if includeUnverified || chat.VerifiedAt != nil {
				out = append(out, chat)
			}
		}
		return out, nil
	})
}
