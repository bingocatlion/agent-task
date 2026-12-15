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

const (
	notificationReceivers = "execution_notification_receivers"
	receiverLeaseDuration = 45 * time.Second
)

var _ notificationstore.ExecutionReceiverStore = (*NotificationsRepo)(nil)

type notificationReceiverDoc struct {
	Slot        string    `bson:"_id"`
	BotID       string    `bson:"bot_id"`
	Owner       string    `bson:"owner"`
	Epoch       int64     `bson:"epoch"`
	Generation  int64     `bson:"generation"`
	Until       time.Time `bson:"until"`
	State       string    `bson:"state"`
	UpdatedAt   time.Time `bson:"updated_at"`
	LastEventAt time.Time `bson:"last_event_at,omitempty"`
}

func incomingNotificationProvider(channel string) bool {
	return channel == domain.BotChannelDingTalk || channel == domain.BotChannelFeishu
}

func receivingNotificationBot(doc notificationBotDoc) (domain.NotificationBot, error) {
	bot, err := doc.bot()
	if err != nil {
		return domain.NotificationBot{}, err
	}
	if !bot.Enabled || !bot.InteractionEnabled || !bot.SecretConfigured || !incomingNotificationProvider(bot.ChannelKind()) || doc.ReceiveSlot != bot.ReceiveSlot() {
		return domain.NotificationBot{}, notificationstore.ErrReceiverLease
	}
	return bot, nil
}

func (r *NotificationsRepo) ListExecutionReceivers(ctx context.Context) ([]domain.NotificationBot, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "receive_slot", Value: bson.D{{Key: "$gt", Value: ""}}},
		{Key: "channel", Value: bson.D{{Key: "$in", Value: bson.A{domain.BotChannelDingTalk, domain.BotChannelFeishu}}}}, {Key: "deleted", Value: false}}
	rows, err := r.db.Collection(notificationBots).Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "receive_slot", Value: 1}, {Key: "_id", Value: 1}}))
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	result := []domain.NotificationBot{}
	for rows.Next(ctx) {
		var doc notificationBotDoc
		if err := rows.Decode(&doc); err != nil {
			return nil, err
		}
		bot, err := receivingNotificationBot(doc)
		if err != nil {
			return nil, err
		}
		result = append(result, bot)
	}
	return result, rows.Err()
}

func (r *NotificationsRepo) ClaimExecutionReceiver(ctx context.Context, candidate domain.NotificationBot, owner string) (*notificationstore.ExecutionReceiverLease, error) {
	if candidate.ID == "" || owner == "" || len(owner) > 191 || strings.TrimSpace(owner) != owner {
		return nil, notificationstore.ErrReceiverLease
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (*notificationstore.ExecutionReceiverLease, error) {
		doc, err := r.readBot(ctx, candidate.ID, true)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		bot, err := receivingNotificationBot(doc)
		if errors.Is(err, notificationstore.ErrReceiverLease) || errors.Is(err, mongo.ErrNoDocuments) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if candidate.CredentialVersion != bot.CredentialVersion || candidate.ProjectID != bot.ProjectID || candidate.BotID != bot.BotID {
			return nil, nil
		}
		now, err := notificationServerNow(ctx, r.db)
		if err != nil {
			return nil, err
		}
		collection := r.db.Collection(notificationReceivers)
		key := doc.ReceiveSlot
		existing, err := lockCatalogDoc[notificationReceiverDoc](ctx, collection, key)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return nil, err
		}
		generation := max(1, doc.ReceiveGeneration)
		if existing.Until.After(now) && (existing.Owner != owner || existing.Generation != generation || existing.BotID != bot.ID) {
			return nil, nil
		}
		secret, err := notificationstore.OpenBotSecret(r.keys, bot.ID, bot.ChannelKind(), doc.Credential)
		if err != nil {
			return nil, err
		}
		if !existing.Until.After(now) {
			existing.Epoch++
			existing.State = "connecting"
		}
		existing.Slot, existing.BotID, existing.Owner, existing.Generation = key, bot.ID, owner, generation
		existing.UpdatedAt, existing.Until = now, now.Add(receiverLeaseDuration)
		if _, err := collection.ReplaceOne(ctx, idFilter(key), existing, options.Replace().SetUpsert(true)); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return nil, errWriteRace
			}
			return nil, err
		}
		return &notificationstore.ExecutionReceiverLease{Bot: bot, Secret: secret, Slot: key, Owner: owner, Epoch: existing.Epoch, Until: existing.Until}, nil
	})
}

func receiverOwnerFilter(lease notificationstore.ExecutionReceiverLease) bson.D {
	return bson.D{{Key: "_id", Value: lease.Slot}, {Key: "owner", Value: lease.Owner}, {Key: "epoch", Value: lease.Epoch}, {Key: "bot_id", Value: lease.Bot.ID}}
}

func (r *NotificationsRepo) fenceExecutionReceiver(ctx context.Context, lease notificationstore.ExecutionReceiverLease,
	minimum time.Duration,
) (notificationBotDoc, domain.NotificationBot, time.Time, error) {
	if lease.Bot.ID == "" || lease.Slot == "" || lease.Owner == "" || lease.Epoch <= 0 || minimum < 0 || minimum >= receiverLeaseDuration {
		return notificationBotDoc{}, domain.NotificationBot{}, time.Time{}, notificationstore.ErrReceiverLease
	}
	doc, err := r.readBot(ctx, lease.Bot.ID, true)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = notificationstore.ErrReceiverLease
	}
	if err != nil {
		return notificationBotDoc{}, domain.NotificationBot{}, time.Time{}, err
	}
	bot, err := receivingNotificationBot(doc)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (doc.ReceiveSlot != lease.Slot || bot.CredentialVersion != lease.Bot.CredentialVersion) {
		err = notificationstore.ErrReceiverLease
	}
	if err != nil {
		return notificationBotDoc{}, domain.NotificationBot{}, time.Time{}, err
	}
	filter := append(receiverOwnerFilter(lease), bson.E{Key: "generation", Value: max(1, doc.ReceiveGeneration)})
	threshold := bson.D{{Key: "$add", Value: bson.A{"$$NOW", minimum.Milliseconds()}}}
	filter = append(filter, bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$until", threshold}}}})
	var clock struct {
		Now time.Time `bson:"checked_at"`
	}
	update := mongo.Pipeline{setFields(bson.D{{Key: "checked_at", Value: "$$NOW"}, {Key: "write_fence", Value: bson.NewObjectID()}})}
	err = r.db.Collection(notificationReceivers).FindOneAndUpdate(ctx, filter, update, options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&clock)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = notificationstore.ErrReceiverLease
	}
	return doc, bot, clock.Now.UTC(), err
}

func (r *NotificationsRepo) RenewExecutionReceiver(ctx context.Context, lease notificationstore.ExecutionReceiverLease, state string) (bool, error) {
	switch state {
	case "", "connecting", "online", "connected", "reconnecting", "error":
	default:
		return false, notificationstore.ErrReceiverLease
	}
	valid, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (bool, error) {
		_, _, now, err := r.fenceExecutionReceiver(ctx, lease, 0)
		if err != nil {
			return false, err
		}
		fields := bson.D{{Key: "until", Value: now.Add(receiverLeaseDuration)}, {Key: "updated_at", Value: now}}
		if state != "" {
			fields = append(fields, bson.E{Key: "state", Value: state})
		}
		_, err = r.db.Collection(notificationReceivers).UpdateOne(ctx, receiverOwnerFilter(lease), setFields(fields))
		return err == nil, err
	})
	if errors.Is(err, notificationstore.ErrReceiverLease) {
		return false, nil
	}
	return valid, err
}

func (r *NotificationsRepo) ReleaseExecutionReceiver(ctx context.Context, lease notificationstore.ExecutionReceiverLease) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	fields := bson.D{{Key: "owner", Value: ""}, {Key: "until", Value: "$$NOW"}, {Key: "updated_at", Value: "$$NOW"}, {Key: "state", Value: "offline"}}
	_, err := r.db.Collection(notificationReceivers).UpdateOne(ctx, receiverOwnerFilter(lease), mongo.Pipeline{setFields(fields)})
	return err
}

func (r *NotificationsRepo) CheckExecutionReceiver(ctx context.Context, lease notificationstore.ExecutionReceiverLease, minRemaining time.Duration) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		_, _, _, err := r.fenceExecutionReceiver(ctx, lease, minRemaining)
		return struct{}{}, err
	})
	return err
}
