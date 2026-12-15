// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (r *NotificationsRepo) BeginExecutionDelivery(ctx context.Context, claim domain.NotificationDelivery) (*notificationstore.ExecutionSendIntent, error) {
	if claim.ID == "" || claim.LeaseToken == "" || claim.Attempts < 1 || claim.DeliveryGeneration < 1 {
		return nil, notificationstore.ErrDeliveryLease
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (*notificationstore.ExecutionSendIntent, error) {
		filter := append(deliveryLeaseFilter(claim), bson.E{Key: "send_started_at", Value: bson.D{{Key: "$exists", Value: false}}})
		collection := r.db.Collection(notificationDeliveries)
		var doc notificationDeliveryDoc
		if err := collection.FindOne(ctx, filter).Decode(&doc); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil, notificationstore.ErrDeliveryLease
			}
			return nil, err
		}
		item, err := doc.delivery()
		if err != nil {
			return nil, err
		}
		stop := func(state, detail string) (*notificationstore.ExecutionSendIntent, error) {
			update := bson.D{{Key: "$set", Value: bson.D{{Key: "state", Value: state}, {Key: "detail", Value: detail}}},
				{Key: "$unset", Value: bson.D{{Key: "lease_token", Value: ""}, {Key: "lease_until", Value: ""}}}}
			result, err := collection.UpdateOne(ctx, filter, update)
			if err == nil && result.MatchedCount == 0 {
				err = notificationstore.ErrDeliveryLease
			}
			return nil, err
		}
		// Serializing against run decisions, project roster and bot binding
		// changes prevents a stale scope from crossing the intent boundary.
		content, err := r.checkNotificationRun(ctx, item)
		if errors.Is(err, notificationstore.ErrDeliveryNotFound) {
			return stop(notificationstore.DeliveryExpired, "运行已结束、不可见或节点已无需人工处理")
		}
		if err != nil {
			return nil, err
		}
		bot, secret, err := r.lockExecutionRecipient(ctx, doc, item)
		if errors.Is(err, notificationstore.ErrTargetUnverified) || errors.Is(err, mongo.ErrNoDocuments) {
			return stop(notificationstore.DeliveryTargetUnavailable, "接收人、项目权限或通道凭据已变更")
		}
		if errors.Is(err, credcrypt.ErrKeyMissing) || errors.Is(err, credcrypt.ErrDecrypt) {
			return stop(notificationstore.DeliveryAwaitingAuthorization, "通知通道凭据待配置")
		}
		if err != nil {
			return nil, err
		}
		fields := bson.D{{Key: "send_started_at", Value: "$$NOW"}, {Key: "send_key", Value: executionNotificationID(fmt.Sprintf("send:%s:%d", item.ID, item.DeliveryGeneration))[:32]},
			{Key: "lease_until", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", deliveryLeaseDuration.Milliseconds()}}}}}
		if err := collection.FindOneAndUpdate(ctx, filter, mongo.Pipeline{{{Key: "$set", Value: fields}}},
			options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&doc); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return nil, notificationstore.ErrDeliveryLease
			}
			return nil, err
		}
		item, err = doc.delivery()
		if err != nil {
			return nil, err
		}
		item.Content = content
		return &notificationstore.ExecutionSendIntent{Delivery: item, Bot: bot, Secret: secret}, nil
	})
}

func (r *NotificationsRepo) checkNotificationRun(ctx context.Context, item domain.NotificationDelivery) (string, error) {
	runs := RunsRepo{db: r.db}
	var snapshot runSnapshot
	err := runs.lockRun(ctx, item.RunID, nil, &snapshot)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (snapshot.ProjectID != item.ProjectID || !validFixedBucket(snapshot.AdmissionBucket)) {
		return "", notificationstore.ErrDeliveryNotFound
	}
	if err != nil {
		return "", err
	}
	if item.EventType != "waiting" {
		return item.Content, nil
	}
	var entry runEntry
	var node domain.NodeRun
	filter := append(runKindFilter(item.RunID, nodeEntry), bson.E{Key: "key", Value: item.NodeID})
	err = r.db.Collection(runEntries).FindOne(ctx, filter).Decode(&entry)
	if err == nil {
		err = json.Unmarshal(entry.Payload, &node)
	}
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return "", err
	}
	stale := domain.TerminalRunStatus(snapshot.LeaseState.Status) || node.Status != "waiting_approval" || node.Attempt != item.Attempt || node.ReworkCount != item.ReworkCount
	if stale {
		if item.WaitingPolicy == "event" {
			return item.Content + "\n\n此消息记录进入等待的状态；当前该次等待已结束，无需按旧提醒操作。", nil
		}
		return "", notificationstore.ErrDeliveryNotFound
	}
	return item.Content, nil
}

func (r *NotificationsRepo) lockExecutionRecipient(ctx context.Context, frozen notificationDeliveryDoc, item domain.NotificationDelivery) (domain.NotificationBot, string, error) {
	projects := ProjectsRepo{db: r.db}
	project, err := projects.lockProject(ctx, item.ProjectID, bson.D{{Key: "owner_user_id", Value: 1}, {Key: "members", Value: 1}, {Key: "archived_at_ns", Value: 1}})
	if err != nil {
		return domain.NotificationBot{}, "", err
	}
	if frozen.RecipientUserID <= 0 || project.ArchivedAtNS != nil || !project.membership().HasMember(frozen.RecipientUserID) {
		return domain.NotificationBot{}, "", notificationstore.ErrTargetUnverified
	}
	doc, err := r.readBot(ctx, item.BotID, true)
	if err != nil {
		return domain.NotificationBot{}, "", err
	}
	bot, err := doc.bot()
	if err != nil {
		return domain.NotificationBot{}, "", err
	}
	if !bot.Enabled || bot.ProjectID != item.ProjectID || bot.Target == nil || bot.Target.ID != item.TargetID ||
		item.TargetType != "single" || bot.TenantKey != frozen.Tenant || bot.CredentialVersion != frozen.CredentialVersion {
		return domain.NotificationBot{}, "", notificationstore.ErrTargetUnverified
	}
	target, err := r.notificationTargetSnapshot(ctx, bot, item.TargetID)
	if err != nil {
		return domain.NotificationBot{}, "", err
	}
	if target.UserID != frozen.RecipientUserID || target.BindingRevision != frozen.BindingRevision {
		return domain.NotificationBot{}, "", notificationstore.ErrTargetUnverified
	}
	verifiedAt := time.Unix(0, target.VerifiedAtNS).UTC()
	bot.Target = &domain.BotChat{ID: target.ID.TargetID, Name: target.Name, Type: "single", VerifiedAt: &verifiedAt}
	secret, err := notificationstore.OpenBotSecret(r.keys, bot.ID, bot.ChannelKind(), doc.Credential)
	if err == nil && strings.TrimSpace(secret) == "" {
		err = credcrypt.ErrKeyMissing
	}
	return bot, secret, err
}

func (r *NotificationsRepo) FinishExecutionDelivery(ctx context.Context, intent notificationstore.ExecutionSendIntent, result notificationstore.ExecutionSendResult) error {
	if err := rejectInvalidExecutionResult(result.Status); err != nil {
		return err
	}
	item := intent.Delivery
	if item.ID == "" || item.LeaseToken == "" || item.SendKey == "" || item.SendStartedAtUS <= 0 || item.Attempts <= 0 || item.DeliveryGeneration <= 0 {
		return notificationstore.ErrDeliveryLease
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := deliveryLeaseFilter(item)
	change := bson.D{{Key: "state", Value: result.Status}, {Key: "detail", Value: bson.D{{Key: "$literal", Value: truncateNotificationMetadata(result.Detail)}}}}
	clear := bson.A{"lease_token", "lease_until"}
	messageID := strings.TrimSpace(result.ProviderMessageID)
	if result.Status == notificationstore.DeliverySent {
		if messageID == "" || len(messageID) > 191 {
			return errors.New("notification delivery requires the provider receipt ID")
		}
		// A positive provider receipt can settle the original intent even if
		// recovery marked it unknown. A stale attempt cannot settle any other
		// intent because the generation, lease owner and send stamp still match.
		filter = bson.D{{Key: "_id", Value: item.ID}, {Key: "state", Value: bson.D{{Key: "$in", Value: bson.A{notificationstore.DeliverySending, notificationstore.DeliveryUnknown}}}},
			{Key: "generation", Value: item.DeliveryGeneration}, {Key: "attempts", Value: item.Attempts}, {Key: "lease_token", Value: item.LeaseToken}}
		change = append(change, bson.E{Key: "sent_at", Value: "$$NOW"}, bson.E{Key: "receipt_source", Value: "platform"},
			bson.E{Key: "provider_message_id", Value: bson.D{{Key: "$literal", Value: messageID}}})
	}
	if result.Status == notificationstore.DeliveryPending {
		delay := min(max(result.RetryAfter, time.Second), time.Hour)
		change = append(change, bson.E{Key: "next_attempt_at", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", delay.Milliseconds()}}}})
		clear = append(clear, "send_started_at")
	}
	if result.Status == notificationstore.DeliveryUnknown {
		// Keep the intent owner as a fence for a possible late receipt.
		clear = bson.A{"lease_until"}
	}
	filter = append(filter, bson.E{Key: "send_key", Value: item.SendKey}, bson.E{Key: "send_started_at", Value: time.UnixMicro(item.SendStartedAtUS).UTC()})
	collection := r.db.Collection(notificationDeliveries)
	updated, err := collection.UpdateOne(ctx, filter, mongo.Pipeline{{{Key: "$set", Value: change}}, {{Key: "$unset", Value: clear}}})
	if err != nil || updated.MatchedCount == 1 {
		return err
	}
	if result.Status == notificationstore.DeliverySent {
		filter = bson.D{{Key: "_id", Value: item.ID}, {Key: "state", Value: notificationstore.DeliverySent}, {Key: "generation", Value: item.DeliveryGeneration},
			{Key: "send_key", Value: item.SendKey}, {Key: "send_started_at", Value: time.UnixMicro(item.SendStartedAtUS).UTC()}, {Key: "provider_message_id", Value: messageID}}
		err = collection.FindOne(ctx, filter).Err()
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
	}
	return notificationstore.ErrDeliveryLease
}
