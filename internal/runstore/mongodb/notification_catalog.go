// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const notificationBots = "execution_notification_bots"

var _ notificationstore.Catalog = (*NotificationsRepo)(nil)

// NotificationsRepo stores notification configuration. Provider receivers,
// interactions and asynchronous delivery workers have separate persistence.
type NotificationsRepo struct {
	db   *mongo.Database
	keys *credcrypt.Keyring
}

func OpenNotificationsRepo(ctx context.Context, db *mongo.Database, keys *credcrypt.Keyring) (*NotificationsRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &NotificationsRepo{db: db, keys: keys}, nil
}

type notificationBotDoc struct {
	ID                string `bson:"_id"`
	ProjectID         string `bson:"project_id"`
	Channel           string `bson:"channel"`
	ApplicationID     string `bson:"external_app_id"`
	ReceiveSlot       string `bson:"receive_slot,omitempty"`
	ReceiveGeneration int64  `bson:"receive_generation,omitempty"`
	Deleted           bool   `bson:"deleted"`
	ConfigVersion     int64  `bson:"config_version"`
	CredentialVersion int64  `bson:"credential_version"`
	Credential        string `bson:"credential,omitempty"`
	Payload           []byte `bson:"payload,omitempty"`
}

func (doc notificationBotDoc) bot() (domain.NotificationBot, error) {
	var bot domain.NotificationBot
	if doc.Deleted {
		return bot, mongo.ErrNoDocuments
	}
	if err := json.Unmarshal(doc.Payload, &bot); err != nil || bot.ID != doc.ID || bot.ProjectID != doc.ProjectID ||
		bot.ChannelKind() != doc.Channel || bot.BotID != doc.ApplicationID ||
		doc.Credential != "" && !credcrypt.IsSealed(doc.Credential) {
		return domain.NotificationBot{}, errors.New("invalid MongoDB notification configuration")
	}
	bot.ConfigVersion, bot.CredentialVersion = doc.ConfigVersion, doc.CredentialVersion
	bot.SecretConfigured, bot.CredentialFormat = doc.Credential != "", ""
	if bot.SecretConfigured {
		bot.CredentialFormat = "encrypted"
	}
	return bot, nil
}

func (r *NotificationsRepo) readBot(ctx context.Context, id string, lock bool) (notificationBotDoc, error) {
	collection := r.db.Collection(notificationBots)
	if lock {
		return lockCatalogDoc[notificationBotDoc](ctx, collection, id)
	}
	var doc notificationBotDoc
	err := collection.FindOne(ctx, idFilter(id)).Decode(&doc)
	return doc, err
}

func (r *NotificationsRepo) publicBot(ctx context.Context, doc notificationBotDoc) (domain.NotificationBot, error) {
	bot, err := doc.bot()
	if err != nil || bot.Target == nil {
		return bot, err
	}
	target, err := r.verifiedTarget(ctx, bot, bot.Target.ID)
	if errors.Is(err, notificationstore.ErrTargetUnverified) {
		bot.Target = nil
		return bot, nil
	}
	if err != nil {
		return domain.NotificationBot{}, err
	}
	bot.Target = &target
	return bot, nil
}

func (r *NotificationsRepo) NotificationBot(id string) (domain.NotificationBot, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.NotificationBot, error) {
		doc, err := r.readBot(ctx, id, false)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && doc.Deleted {
			return domain.NotificationBot{}, errors.Join(notificationstore.ErrBotNotFound, mongo.ErrNoDocuments)
		}
		if err != nil {
			return domain.NotificationBot{}, err
		}
		return r.publicBot(ctx, doc)
	})
}

func (r *NotificationsRepo) NotificationBots(projectID string) ([]domain.NotificationBot, error) {
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) ([]domain.NotificationBot, error) {
		filter := bson.D{{Key: "project_id", Value: projectID}, {Key: "deleted", Value: false}}
		order := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}})
		rows, err := r.db.Collection(notificationBots).Find(ctx, filter, order)
		if err != nil {
			return nil, err
		}
		var docs []notificationBotDoc
		if err := rows.All(ctx, &docs); err != nil {
			return nil, err
		}
		out := make([]domain.NotificationBot, 0, len(docs))
		for _, doc := range docs {
			bot, err := r.publicBot(ctx, doc)
			if err != nil {
				return nil, err
			}
			out = append(out, bot)
		}
		return out, nil
	})
}

func (r *NotificationsRepo) SaveNotificationBotChecked(bot domain.NotificationBot, secret string, expectedVersion *int64) (domain.NotificationBot, error) {
	if err := validateNotificationConfig(bot, secret); err != nil {
		return domain.NotificationBot{}, err
	}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.NotificationBot, error) {
		return r.saveBot(ctx, bot, secret, expectedVersion)
	})
}

func validateNotificationConfig(bot domain.NotificationBot, secret string) error {
	if strings.TrimSpace(bot.ID) == "" || strings.TrimSpace(bot.ProjectID) == "" || strings.TrimSpace(bot.Name) == "" ||
		len([]rune(bot.Name)) > 80 || strings.TrimSpace(bot.BotID) == "" || len(bot.BotID) > 191 || len(secret) > 512 {
		return errors.New("请填写有效的名称、应用标识和 Secret")
	}
	if bot.Channel != "" && bot.Channel != bot.ChannelKind() {
		return errors.New("不支持的渠道")
	}
	return nil
}

func (r *NotificationsRepo) saveBot(ctx context.Context, bot domain.NotificationBot, secret string, expectedVersion *int64) (domain.NotificationBot, error) {
	doc, err := r.readBot(ctx, bot.ID, true)
	create := errors.Is(err, mongo.ErrNoDocuments)
	if err != nil && !create {
		return domain.NotificationBot{}, err
	}
	now := time.Now().UTC()
	var previousTarget string
	if create {
		if expectedVersion != nil && *expectedVersion != 0 {
			return domain.NotificationBot{}, notificationstore.ErrBotConfigChanged
		}
		if secret == "" {
			return domain.NotificationBot{}, errors.New("新建机器人需要 Secret")
		}
		bot.CreatedAt, bot.ConfigVersion, bot.CredentialVersion = now, 1, 0
		bot.TenantKey, bot.TenantCandidate, bot.TenantConfirmedBy, bot.TenantConfirmedAt = "", nil, 0, nil
		bot.TenantState = ""
		if bot.ChannelKind() != domain.BotChannelWeCom {
			bot.TenantState = domain.BotTenantAwaiting
		}
	} else {
		if doc.Deleted || expectedVersion == nil || *expectedVersion != doc.ConfigVersion {
			return domain.NotificationBot{}, notificationstore.ErrBotConfigChanged
		}
		prior, err := doc.bot()
		if err != nil {
			return domain.NotificationBot{}, err
		}
		if prior.ProjectID != bot.ProjectID || prior.ChannelKind() != bot.ChannelKind() ||
			prior.ChannelKind() != domain.BotChannelWeCom && prior.BotID != bot.BotID {
			return domain.NotificationBot{}, notificationstore.ErrBotImmutableField
		}
		if prior.BotID != bot.BotID && secret == "" {
			return domain.NotificationBot{}, errors.New("修改 Bot ID 时必须同时填写新 Secret")
		}
		bot.CreatedAt, bot.OwnerID, bot.Channel = prior.CreatedAt, prior.OwnerID, prior.Channel
		if prior.Target != nil {
			previousTarget = prior.Target.ID
		}
		bot.ConfigVersion, bot.CredentialVersion = prior.ConfigVersion+1, prior.CredentialVersion
		if err := preserveNotificationTenant(&bot, prior); err != nil {
			return domain.NotificationBot{}, err
		}
	}
	if secret != "" {
		doc.Credential, err = notificationstore.SealBotSecret(r.keys, bot.ID, bot.ChannelKind(), secret)
		if err != nil {
			return domain.NotificationBot{}, err
		}
		bot.CredentialVersion++
		if bot.Target != nil && bot.Target.ID == previousTarget {
			bot.Target = nil
		}
	}
	if bot.Target != nil && (bot.Enabled || bot.Target.ID != previousTarget) {
		target, err := r.verifiedTarget(ctx, bot, bot.Target.ID)
		if err != nil {
			return domain.NotificationBot{}, err
		}
		bot.Target = &target
	}
	bot.UpdatedAt = now
	return r.writeNotificationBot(ctx, doc, bot, create)
}

func preserveNotificationTenant(bot *domain.NotificationBot, prior domain.NotificationBot) error {
	expected, expectedBy := bot.TenantExpected, bot.TenantExpectedBy
	bot.TenantKey, bot.TenantState, bot.TenantCandidate = prior.TenantKey, prior.TenantState, prior.TenantCandidate
	bot.TenantConfirmedBy, bot.TenantConfirmedAt = prior.TenantConfirmedBy, prior.TenantConfirmedAt
	bot.TenantExpected, bot.TenantExpectedBy = prior.TenantExpected, prior.TenantExpectedBy
	if expected == "" || expected == prior.TenantExpected {
		return nil
	}
	if prior.TenantState == domain.BotTenantLocked {
		if expected != prior.TenantKey {
			return notificationstore.ErrBotImmutableField
		}
		return nil
	}
	bot.TenantExpected, bot.TenantExpectedBy = expected, expectedBy
	bot.TenantCandidate, bot.TenantState = nil, domain.BotTenantAwaiting
	return nil
}

func (r *NotificationsRepo) writeNotificationBot(ctx context.Context, doc notificationBotDoc, bot domain.NotificationBot, create bool) (domain.NotificationBot, error) {
	bot.SecretConfigured, bot.CredentialFormat = doc.Credential != "", ""
	doc.ID, doc.ProjectID, doc.Channel, doc.ApplicationID = bot.ID, bot.ProjectID, bot.ChannelKind(), bot.BotID
	receiveSlot := ""
	if bot.Enabled && bot.InteractionEnabled {
		receiveSlot = bot.ReceiveSlot()
	}
	doc.ReceiveGeneration = max(1, doc.ReceiveGeneration)
	if !create && (doc.ReceiveSlot != receiveSlot || doc.CredentialVersion != bot.CredentialVersion) {
		doc.ReceiveGeneration++
	}
	doc.ConfigVersion, doc.CredentialVersion, doc.ReceiveSlot = bot.ConfigVersion, bot.CredentialVersion, receiveSlot
	payload := bot
	if bot.Target != nil {
		// Verification is projected from the current recipient binding.
		payload.Target = &domain.BotChat{ID: bot.Target.ID}
	}
	var err error
	doc.Payload, err = json.Marshal(payload)
	if err != nil {
		return domain.NotificationBot{}, err
	}
	collection := r.db.Collection(notificationBots)
	if create {
		_, err = collection.InsertOne(ctx, doc)
	} else {
		_, err = collection.ReplaceOne(ctx, idFilter(doc.ID), doc)
	}
	if mongo.IsDuplicateKeyError(err) {
		if strings.Contains(err.Error(), "notification_unique_receive_slot") {
			return domain.NotificationBot{}, notificationstore.ErrInteractiveBotAlreadyExists
		}
		return domain.NotificationBot{}, errWriteRace
	}
	if err == nil && bot.SecretConfigured {
		bot.CredentialFormat = "encrypted"
	}
	return bot, err
}

func (r *NotificationsRepo) BotCredential(id string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	doc, err := r.readBot(ctx, id, false)
	if err != nil {
		return "", err
	}
	bot, err := doc.bot()
	if err != nil {
		return "", err
	}
	if doc.Credential == "" {
		return "", credcrypt.ErrKeyMissing
	}
	return notificationstore.OpenBotSecret(r.keys, bot.ID, bot.ChannelKind(), doc.Credential)
}

func (r *NotificationsRepo) DeleteNotificationBot(id string) error {
	return r.deleteNotificationBot(id, nil)
}

func (r *NotificationsRepo) DeleteNotificationBotChecked(id string, expectedVersion int64) error {
	return r.deleteNotificationBot(id, &expectedVersion)
}

func (r *NotificationsRepo) deleteNotificationBot(id string, expectedVersion *int64) error {
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		doc, err := r.readBot(ctx, id, true)
		if err != nil {
			return struct{}{}, err
		}
		if doc.Deleted || expectedVersion != nil && *expectedVersion != doc.ConfigVersion {
			return struct{}{}, notificationstore.ErrBotConfigChanged
		}
		// Keep the ID retired so an old target proof cannot become valid
		// if a later configuration were created with the same identity.
		tombstone := notificationBotDoc{ID: id, ProjectID: doc.ProjectID, Deleted: true, ConfigVersion: doc.ConfigVersion + 1}
		_, err = r.db.Collection(notificationBots).ReplaceOne(ctx, idFilter(id), tombstone)
		return struct{}{}, err
	})
	return err
}
