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

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type notificationActionDoc struct {
	ID          string    `bson:"_id"`
	Fingerprint string    `bson:"fingerprint"`
	ProjectID   string    `bson:"project_id"`
	ActorID     int64     `bson:"actor_id"`
	DeliveryID  string    `bson:"delivery_id"`
	Kind        string    `bson:"kind"`
	AppliedAt   time.Time `bson:"applied_at"`
}

func (r *NotificationsRepo) ApplyExecutionDeliveryAction(ctx context.Context, projectID, id string, action notificationstore.DeliveryAction) error {
	if strings.TrimSpace(projectID) == "" || strings.TrimSpace(id) == "" || action.ActorID <= 0 {
		return apperr.New(apperr.Invalid, "发送记录操作需要指定有效的项目、记录和操作者")
	}
	if action.Kind != "retry" && action.Kind != "confirm" {
		return apperr.New(apperr.Invalid, "不支持该发送记录操作")
	}
	keyed := action.RequestID != "" || action.ExpectedGeneration != nil
	var receipt notificationActionDoc
	if keyed {
		if action.RequestID == "" || len(action.RequestID) > 128 || strings.TrimSpace(action.RequestID) != action.RequestID ||
			action.ExpectedGeneration == nil || *action.ExpectedGeneration < 1 {
			return apperr.New(apperr.Invalid, "请同时提供有效的请求 ID 和发送代次")
		}
		fingerprint, err := json.Marshal([]any{id, action.Kind, *action.ExpectedGeneration})
		if err != nil {
			return err
		}
		receipt = notificationActionDoc{ID: executionNotificationID(fmt.Sprintf("%s\x00%d\x00%s", projectID, action.ActorID, action.RequestID)),
			Fingerprint: executionNotificationID(string(fingerprint)), ProjectID: projectID, ActorID: action.ActorID, DeliveryID: id, Kind: action.Kind}
	}
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		item, err := r.executionDelivery(ctx, projectID, id)
		if err != nil {
			return struct{}{}, err
		}
		if err := r.lockExecutionDeliveryManager(ctx, item, action); err != nil {
			return struct{}{}, err
		}
		actions := r.db.Collection(notificationActions)
		if keyed {
			var prior notificationActionDoc
			err := actions.FindOne(ctx, idFilter(receipt.ID)).Decode(&prior)
			if err == nil {
				if prior.Fingerprint != receipt.Fingerprint {
					return struct{}{}, notificationstore.ErrDeliveryActionConflict
				}
				return struct{}{}, nil
			}
			if !errors.Is(err, mongo.ErrNoDocuments) {
				return struct{}{}, err
			}
			if item.DeliveryGeneration != *action.ExpectedGeneration {
				return struct{}{}, notificationstore.ErrDeliveryGeneration
			}
		}
		now, err := notificationServerNow(ctx, r.db)
		if err != nil {
			return struct{}{}, err
		}
		if err := r.changeExecutionDelivery(ctx, item, action, now); err != nil {
			return struct{}{}, err
		}
		if keyed {
			receipt.AppliedAt = now
			_, err = actions.InsertOne(ctx, receipt)
			if mongo.IsDuplicateKeyError(err) {
				err = errWriteRace
			}
		}
		return struct{}{}, err
	})
	if keyed && mongoErrorLabel(err, "UnknownTransactionCommitResult") {
		return errors.Join(notificationstore.ErrDeliveryActionUnknown, err)
	}
	return err
}

func (r *NotificationsRepo) lockExecutionDeliveryManager(ctx context.Context, item domain.NotificationDelivery, action notificationstore.DeliveryAction) error {
	projects := ProjectsRepo{db: r.db}
	doc, err := projects.lockProject(ctx, item.ProjectID, bson.D{{Key: "owner_user_id", Value: 1}, {Key: "members", Value: 1}, {Key: "archived_at_ns", Value: 1}})
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && doc.ArchivedAtNS != nil {
		return notificationstore.ErrDeliveryNotFound
	}
	if err != nil {
		return err
	}
	storedBot, err := r.readBot(ctx, item.BotID, true)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (storedBot.Deleted || storedBot.ProjectID != item.ProjectID) {
		return notificationstore.ErrDeliveryNotFound
	}
	if err != nil {
		return err
	}
	bot, err := storedBot.bot()
	if err != nil {
		return err
	}
	if doc.OwnerID == action.ActorID || action.AllowlistedAdmin {
		return nil
	}
	for _, member := range doc.Members {
		if member.UserID == action.ActorID && (member.Role == domain.ProjectRoleMaintainer || member.Role != domain.ProjectRoleViewer && bot.OwnerID == action.ActorID) {
			return nil
		}
	}
	var actor accountDoc
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "write_guard", Value: 1}}}}
	err = r.db.Collection(accountEntries).FindOneAndUpdate(ctx, idFilter(action.ActorID), update).Decode(&actor)
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return err
	}
	if err == nil && domain.IsPlatformAdmin(actor.user()) {
		return nil
	}
	return apperr.New(apperr.Forbidden, "只有机器人创建者、项目管理员或平台管理员可以操作该发送记录")
}

func (r *NotificationsRepo) changeExecutionDelivery(ctx context.Context, item domain.NotificationDelivery, action notificationstore.DeliveryAction, now time.Time) error {
	var fields, clear bson.D
	if action.Kind == "confirm" {
		if item.Status != notificationstore.DeliveryUnknown || item.SendStartedAtUS <= 0 {
			return notificationstore.ErrDeliveryRetryUnsafe
		}
		fields = bson.D{{Key: "state", Value: notificationstore.DeliverySent}, {Key: "sent_at", Value: now}, {Key: "confirmed_at", Value: now},
			{Key: "confirmed_by", Value: action.ActorID}, {Key: "receipt_source", Value: "manual"}, {Key: "detail", Value: "管理员已确认收到"}}
	} else {
		switch item.Status {
		case notificationstore.DeliveryFailed, notificationstore.DeliveryTargetUnavailable, notificationstore.DeliveryAwaitingAuthorization:
			if item.ContentSource == "invalid" || item.ContentSource == "purged" {
				return notificationstore.ErrDeliveryRetryUnsafe
			}
		default:
			return notificationstore.ErrDeliveryRetryUnsafe
		}
		fields = bson.D{{Key: "state", Value: notificationstore.DeliveryPending}, {Key: "next_attempt_at", Value: now},
			{Key: "generation", Value: item.DeliveryGeneration + 1}, {Key: "attempts", Value: 0}}
		clear = bson.D{{Key: "send_started_at", Value: ""}, {Key: "send_key", Value: ""}, {Key: "detail", Value: ""}}
	}
	clear = append(clear, bson.E{Key: "lease_until", Value: ""}, bson.E{Key: "lease_token", Value: ""})
	filter := bson.D{{Key: "_id", Value: item.ID}, {Key: "project_id", Value: item.ProjectID},
		{Key: "state", Value: item.Status}, {Key: "generation", Value: item.DeliveryGeneration}}
	result, err := r.db.Collection(notificationDeliveries).UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}, {Key: "$unset", Value: clear}})
	if err == nil && result.MatchedCount == 0 {
		return notificationstore.ErrDeliveryGeneration
	}
	return err
}
