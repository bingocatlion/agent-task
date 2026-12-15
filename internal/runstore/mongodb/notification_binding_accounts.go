// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (r *NotificationsRepo) RevokeExecutionBinding(ctx context.Context, userID int64, bindingID string) error {
	if userID <= 0 || bindingID == "" {
		return notificationstore.ErrBindingNotFound
	}
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		bindings := r.db.Collection(notificationBindings)
		filter := bson.D{{Key: "public_id", Value: bindingID}, {Key: "user_id", Value: userID}}
		var current notificationBindingDoc
		if err := bindings.FindOne(ctx, filter).Decode(&current); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				err = notificationstore.ErrBindingNotFound
			}
			return struct{}{}, err
		}
		if _, err := r.readBot(ctx, current.BotID, true); err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return struct{}{}, err
		}
		locked, err := lockCatalogDoc[notificationBindingDoc](ctx, bindings, current.ID)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (locked.PublicID != bindingID || locked.UserID != userID) {
			return struct{}{}, notificationstore.ErrBindingNotFound
		}
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, r.revokeNotificationSender(ctx, locked)
	})
	return err
}

func (r *NotificationsRepo) revokeNotificationSender(ctx context.Context, binding notificationBindingDoc) error {
	if err := r.expireNotificationChallenge(ctx, binding.ActiveChallenge); err != nil {
		return err
	}
	filter := append(notificationTargetFilter(binding.BotID, binding.SenderID),
		bson.E{Key: "identity_binding_id", Value: binding.PublicID}, bson.E{Key: "user_id", Value: binding.UserID})
	fields := bson.D{{Key: "revoked", Value: true}}
	clear := bson.D{{Key: "verified_at_ns", Value: ""}, {Key: "trial_id", Value: ""}, {Key: "provider_message_id", Value: ""}}
	_, err := r.db.Collection(notificationTargets).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}, {Key: "$unset", Value: clear}})
	if err != nil {
		return err
	}
	binding.ActiveChallenge, binding.PublicID, binding.UserID, binding.Generation = "", "", 0, binding.Generation+1
	_, err = r.db.Collection(notificationBindings).ReplaceOne(ctx, idFilter(binding.ID), binding)
	return err
}

func (r *NotificationsRepo) ListExecutionBindings(ctx context.Context, userID int64) ([]domain.BotUserBinding, error) {
	if userID <= 0 {
		return nil, notificationstore.ErrBindingForbidden
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.BotUserBinding, error) {
		filter := bson.D{{Key: "user_id", Value: userID}}
		order := options.Find().SetSort(bson.D{{Key: "confirmed_at", Value: -1}, {Key: "_id", Value: -1}}).SetLimit(500)
		rows, err := r.db.Collection(notificationBindings).Find(ctx, filter, order)
		if err != nil {
			return nil, err
		}
		var docs []notificationBindingDoc
		if err := rows.All(ctx, &docs); err != nil {
			return nil, err
		}
		out := make([]domain.BotUserBinding, 0, len(docs))
		for _, binding := range docs {
			botDoc, err := r.readBot(ctx, binding.BotID, false)
			if errors.Is(err, mongo.ErrNoDocuments) || err == nil && botDoc.Deleted {
				continue
			}
			if err != nil {
				return nil, err
			}
			bot, err := botDoc.bot()
			if err != nil {
				return nil, err
			}
			if binding.PublicID == "" || bot.ProjectID != binding.ProjectID {
				return nil, errors.New("inconsistent account notification binding")
			}
			item := domain.BotUserBinding{ID: binding.PublicID, BotID: bot.IdentityScope(), ConfigID: bot.ID, Channel: bot.ChannelKind(),
				BotName: bot.Name, SenderID: maskNotificationSender(binding.SenderID), SenderName: binding.SenderName, UserID: userID,
				CreatedAt: binding.CreatedAt, UpdatedAt: binding.ConfirmedAt}
			eligible, err := r.notificationRecipientEligible(ctx, binding.ProjectID, userID)
			if err != nil {
				return nil, err
			}
			// A former member may still revoke this private link. Its old trial
			// receipt stops being current as soon as project access changes.
			if eligible {
				target, err := r.notificationTargetSnapshot(ctx, bot, binding.SenderID)
				if err != nil && !errors.Is(err, notificationstore.ErrTargetUnverified) {
					return nil, err
				}
				if err == nil && target.IdentityBindingID == binding.PublicID && target.UserID == userID {
					verified := time.Unix(0, target.VerifiedAtNS).UTC()
					item.TargetVerifiedAt = &verified
				}
			}
			out = append(out, item)
		}
		return out, nil
	})
}
