// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	notificationDeliveries = "execution_notification_deliveries"
	notificationActions    = "execution_notification_actions"
	deliveryLeaseDuration  = 2 * time.Minute
)

var _ notificationstore.ExecutionOutbox = (*NotificationsRepo)(nil)

type notificationDeliveryDoc struct {
	ID                string                      `bson:"_id"`
	ProjectID         string                      `bson:"project_id"`
	Message           domain.NotificationDelivery `bson:"message"`
	CreatedAt         time.Time                   `bson:"created_at"`
	State             string                      `bson:"state"`
	NextAttemptAt     time.Time                   `bson:"next_attempt_at"`
	LeaseUntil        *time.Time                  `bson:"lease_until,omitempty"`
	LeaseToken        string                      `bson:"lease_token,omitempty"`
	Attempts          int                         `bson:"attempts"`
	Generation        int                         `bson:"generation"`
	Detail            string                      `bson:"detail,omitempty"`
	SendStartedAt     *time.Time                  `bson:"send_started_at,omitempty"`
	SendKey           string                      `bson:"send_key,omitempty"`
	ProviderMessageID string                      `bson:"provider_message_id,omitempty"`
	SentAt            *time.Time                  `bson:"sent_at,omitempty"`
	ReceiptSource     string                      `bson:"receipt_source,omitempty"`
	ConfirmedBy       int64                       `bson:"confirmed_by,omitempty"`
	ConfirmedAt       *time.Time                  `bson:"confirmed_at,omitempty"`
	Tenant            string                      `bson:"tenant"`
	CredentialVersion int64                       `bson:"credential_version"`
	BindingRevision   string                      `bson:"binding_revision"`
	RecipientUserID   int64                       `bson:"recipient_user_id"`
}

func (d notificationDeliveryDoc) delivery() (domain.NotificationDelivery, error) {
	item := d.Message
	if d.ID == "" || item.ID != d.ID || d.ProjectID != item.ProjectID || item.RunID == "" || item.SourceID != item.RunID || item.SourceType != "run" || d.Generation < 1 {
		return domain.NotificationDelivery{}, errors.New("invalid MongoDB execution notification")
	}
	item.Status, item.Attempts, item.DeliveryGeneration, item.LastError = d.State, d.Attempts, d.Generation, d.Detail
	item.CreatedAt, item.NextAttemptAt, item.LeaseUntil, item.LeaseToken = d.CreatedAt, d.NextAttemptAt, d.LeaseUntil, d.LeaseToken
	item.SendKey, item.PlatformMessageID, item.SentAt, item.ReceiptSource = d.SendKey, d.ProviderMessageID, d.SentAt, d.ReceiptSource
	item.ConfirmedBy, item.ConfirmedAt = d.ConfirmedBy, d.ConfirmedAt
	if d.SendStartedAt != nil {
		item.SendStartedAtUS = d.SendStartedAt.UnixMicro()
	}
	return item, nil
}

func notificationServerNow(ctx context.Context, db *mongo.Database) (time.Time, error) {
	const outboxCatalogVersion = 14
	pipe := mongo.Pipeline{
		{{Key: "$match", Value: idFilter(outboxCatalogVersion)}},
		{{Key: "$project", Value: bson.D{{Key: "clock", Value: "$$NOW"}}}},
	}
	rows, err := db.Collection(schemaHistory).Aggregate(ctx, pipe)
	if err != nil {
		return time.Time{}, err
	}
	defer rows.Close(ctx)
	var records []struct {
		Clock time.Time `bson:"clock"`
	}
	if err := rows.All(ctx, &records); err != nil {
		return time.Time{}, err
	}
	if len(records) != 1 || records[0].Clock.IsZero() {
		return time.Time{}, errors.New("MongoDB execution notification schema is unavailable")
	}
	return records[0].Clock.UTC(), nil
}

func (r *NotificationsRepo) ClaimExecutionDelivery(ctx context.Context, token string) (*domain.NotificationDelivery, error) {
	if token == "" || strings.TrimSpace(token) != token || len(token) > 64 {
		return nil, errors.New("valid notification lease token is required")
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	now, err := notificationServerNow(ctx, r.db)
	if err != nil {
		return nil, err
	}
	collection := r.db.Collection(notificationDeliveries)
	expired := bson.D{{Key: "state", Value: notificationstore.DeliverySending}, {Key: "lease_until", Value: bson.D{{Key: "$lte", Value: now}}}}
	intended := append(slices.Clone(expired), bson.E{Key: "send_started_at", Value: bson.D{{Key: "$exists", Value: true}}})
	// Recover one interrupted intent per poll. DingTalk has no receipt-safe
	// restart, so recovering never puts that generation back on the queue.
	err = collection.FindOneAndUpdate(ctx, intended, setFields(bson.D{
		{Key: "state", Value: notificationstore.DeliveryUnknown}, {Key: "detail", Value: "发送已开始，送达状态待核实"},
	}), options.FindOneAndUpdate().SetSort(bson.D{{Key: "lease_until", Value: 1}, {Key: "_id", Value: 1}})).Err()
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return nil, err
	}
	// Prefer an expired pre-intent lease so a continuous stream of new work
	// does not prevent recovery. Using absolute server time keeps both lookups
	// indexable, while the acquired lease uses time from its write command.
	preIntent := bson.E{Key: "send_started_at", Value: bson.D{{Key: "$exists", Value: false}}}
	filter := append(expired, preIntent)
	pipeline := mongo.Pipeline{{{Key: "$set", Value: bson.D{
		{Key: "state", Value: notificationstore.DeliverySending}, {Key: "lease_token", Value: bson.D{{Key: "$literal", Value: token}}},
		{Key: "lease_until", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", deliveryLeaseDuration.Milliseconds()}}}},
		{Key: "attempts", Value: bson.D{{Key: "$add", Value: bson.A{"$attempts", int64(1)}}}},
	}}}}
	var doc notificationDeliveryDoc
	err = collection.FindOneAndUpdate(ctx, filter, pipeline, options.FindOneAndUpdate().SetReturnDocument(options.After).
		SetSort(bson.D{{Key: "lease_until", Value: 1}, {Key: "_id", Value: 1}})).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		filter = bson.D{{Key: "state", Value: notificationstore.DeliveryPending}, {Key: "next_attempt_at", Value: bson.D{{Key: "$lte", Value: now}}}, preIntent}
		err = collection.FindOneAndUpdate(ctx, filter, pipeline, options.FindOneAndUpdate().SetReturnDocument(options.After).
			SetSort(bson.D{{Key: "next_attempt_at", Value: 1}, {Key: "_id", Value: 1}})).Decode(&doc)
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	item, err := doc.delivery()
	return &item, err
}

func deliveryLeaseFilter(item domain.NotificationDelivery) bson.D {
	return bson.D{{Key: "_id", Value: item.ID}, {Key: "state", Value: notificationstore.DeliverySending},
		{Key: "generation", Value: item.DeliveryGeneration}, {Key: "attempts", Value: item.Attempts}, {Key: "lease_token", Value: item.LeaseToken},
		{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$lease_until", "$$NOW"}}}}}
}

func (r *NotificationsRepo) ListExecutionDeliveries(ctx context.Context, projectID string) ([]domain.NotificationDelivery, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if strings.TrimSpace(projectID) == "" {
		return nil, notificationstore.ErrDeliveryNotFound
	}
	rows, err := r.db.Collection(notificationDeliveries).Find(ctx, bson.D{{Key: "project_id", Value: projectID}},
		options.Find().SetSort(bson.D{{Key: "created_at", Value: -1}, {Key: "_id", Value: -1}}).SetLimit(100))
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	items := []domain.NotificationDelivery{}
	for rows.Next(ctx) {
		var row notificationDeliveryDoc
		if err := rows.Decode(&row); err != nil {
			return nil, err
		}
		item, err := row.delivery()
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (r *NotificationsRepo) ExecutionDelivery(ctx context.Context, projectID, id string) (domain.NotificationDelivery, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return r.executionDelivery(ctx, projectID, id)
}

func (r *NotificationsRepo) executionDelivery(ctx context.Context, projectID, id string) (domain.NotificationDelivery, error) {
	var doc notificationDeliveryDoc
	err := r.db.Collection(notificationDeliveries).FindOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "project_id", Value: projectID}}).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.NotificationDelivery{}, notificationstore.ErrDeliveryNotFound
	}
	if err != nil {
		return domain.NotificationDelivery{}, err
	}
	return doc.delivery()
}

func rejectInvalidExecutionResult(status string) error {
	switch status {
	case notificationstore.DeliverySent, notificationstore.DeliveryPending, notificationstore.DeliveryFailed, notificationstore.DeliveryUnknown,
		notificationstore.DeliveryTargetUnavailable, notificationstore.DeliveryAwaitingAuthorization:
		return nil
	default:
		return fmt.Errorf("unsupported execution delivery result %q", status)
	}
}
