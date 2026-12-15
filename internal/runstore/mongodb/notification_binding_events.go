// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/subtle"
	"errors"
	"strings"
	"time"
	"unicode"

	"agentflow/internal/domain"
	"agentflow/internal/notificationstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func validIncomingNotificationIdentity(s string) bool {
	return s != "" && len(s) <= 191 && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

func (r *NotificationsRepo) ApplyExecutionBindingEvent(ctx context.Context, lease notificationstore.ExecutionReceiverLease,
	event notificationstore.ExecutionBindingEvent,
) (notificationstore.ExecutionBindingReply, error) {
	ignored := notificationstore.ExecutionBindingReply{Kind: "ignored"}
	if event.ChatType != "single" || !validIncomingNotificationIdentity(event.SenderID) || !validIncomingNotificationIdentity(event.TenantKey) ||
		!incomingNotificationProvider(event.Channel) || !validIncomingNotificationIdentity(event.ApplicationID) {
		return ignored, nil
	}
	switch event.Operation {
	case "discover", "begin", "confirm", "revoke":
	default:
		return ignored, nil
	}
	eventID := event.MessageID
	if eventID == "" {
		eventID = event.EventID
	}
	if !validIncomingNotificationIdentity(eventID) {
		return ignored, nil
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (notificationstore.ExecutionBindingReply, error) {
		project, err := r.readBindingProject(ctx, lease.Bot.ProjectID, true)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && project.ArchivedAtNS != nil {
			return ignored, nil
		}
		if err != nil {
			return ignored, err
		}
		doc, bot, now, err := r.fenceExecutionReceiver(ctx, lease, 0)
		if err != nil {
			return ignored, err
		}
		if bot.ProjectID != project.ID || event.ApplicationID != bot.BotID || event.Channel != bot.ChannelKind() ||
			bot.TenantState == domain.BotTenantLocked && event.TenantKey != bot.TenantKey {
			return ignored, nil
		}
		key := executionNotificationID("incoming\x00" + lease.Slot + "\x00" + event.TenantKey + "\x00" + eventID)
		events := r.db.Collection(notificationEvents)
		if err := events.FindOne(ctx, idFilter(key)).Err(); err == nil {
			return notificationstore.ExecutionBindingReply{Kind: "duplicate"}, nil
		} else if !errors.Is(err, mongo.ErrNoDocuments) {
			return ignored, err
		}
		var reply notificationstore.ExecutionBindingReply
		observing := bot.TenantState != domain.BotTenantLocked && bot.TenantState != domain.BotTenantConflict
		if observing {
			applyNotificationTenantObservation(&bot, event.TenantKey, event.EventID, now)
			bot, err = r.writeNotificationBot(ctx, doc, bot, false)
			if err != nil {
				return ignored, err
			}
		}
		if event.Operation == "discover" {
			reply = ignored
		} else if bot.TenantState != domain.BotTenantLocked || bot.TenantKey != event.TenantKey {
			reply.Kind = "tenant_pending"
		} else {
			reply, err = r.applyNotificationBindingCommand(ctx, doc, bot, project, event, now)
			if err != nil {
				return ignored, err
			}
		}
		if observing || reply.Kind != "ignored" {
			// The provider hash survives reconnects and configuration changes.
			// Neither the bearer link nor a browser code is recorded in inbox data.
			_, err = events.InsertOne(ctx, bson.D{{Key: "_id", Value: key}, {Key: "received_at", Value: now}})
			if mongo.IsDuplicateKeyError(err) {
				err = errWriteRace
			}
		}
		return reply, err
	})
}

func (r *NotificationsRepo) applyNotificationBindingCommand(ctx context.Context, config notificationBotDoc, bot domain.NotificationBot,
	project projectDoc, event notificationstore.ExecutionBindingEvent, now time.Time,
) (notificationstore.ExecutionBindingReply, error) {
	id := executionNotificationID("sender\x00" + bot.ID + "\x00" + event.TenantKey + "\x00" + event.SenderID)
	bindings := r.db.Collection(notificationBindings)
	binding, err := lockCatalogDoc[notificationBindingDoc](ctx, bindings, id)
	if errors.Is(err, mongo.ErrNoDocuments) {
		binding = notificationBindingDoc{ID: id, BotID: bot.ID, ProjectID: bot.ProjectID, Tenant: bot.TenantKey,
			SenderID: event.SenderID, CreatedAt: now, CredentialVersion: bot.CredentialVersion}
	} else if err != nil {
		return notificationstore.ExecutionBindingReply{}, err
	}
	if binding.ProjectID != bot.ProjectID || binding.BotID != bot.ID || binding.SenderID != event.SenderID || binding.Tenant != bot.TenantKey {
		return notificationstore.ExecutionBindingReply{}, errors.New("inconsistent stored notification sender binding")
	}
	if event.SenderName != "" {
		binding.SenderName = truncateNotificationMetadata(event.SenderName)
	}
	if event.Operation == "revoke" {
		if binding.UserID <= 0 {
			if binding.ActiveChallenge != "" {
				return notificationstore.ExecutionBindingReply{Kind: "revoked"}, r.revokeNotificationSender(ctx, binding)
			}
			return notificationstore.ExecutionBindingReply{Kind: "not_bound"}, nil
		}
		return notificationstore.ExecutionBindingReply{Kind: "revoked"}, r.revokeNotificationSender(ctx, binding)
	}
	if binding.UserID > 0 && binding.CredentialVersion == bot.CredentialVersion {
		return notificationstore.ExecutionBindingReply{Kind: "already_bound"}, nil
	}
	if event.Operation == "confirm" {
		return r.confirmNotificationSender(ctx, config, bot, project, binding, event.Code, now)
	}
	return r.issueNotificationLink(ctx, config, bot, binding, event.Operation == "begin", now)
}

func (r *NotificationsRepo) issueNotificationLink(ctx context.Context, config notificationBotDoc, bot domain.NotificationBot,
	binding notificationBindingDoc, explicit bool, now time.Time,
) (notificationstore.ExecutionBindingReply, error) {
	var active notificationChallengeDoc
	challenges := r.db.Collection(notificationChallenges)
	if binding.ActiveChallenge != "" {
		err := challenges.FindOne(ctx, idFilter(binding.ActiveChallenge)).Decode(&active)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return notificationstore.ExecutionBindingReply{}, err
		}
		if !explicit && challengeMatchesBot(active, config, bot, now) && active.Status != notificationstore.BindingConfirmed {
			return notificationstore.ExecutionBindingReply{Kind: "pending"}, nil
		}
	}
	if !binding.LastLinkAt.IsZero() && now.Sub(binding.LastLinkAt) < bindingGuideInterval {
		return notificationstore.ExecutionBindingReply{Kind: "rate_limited"}, nil
	}
	if binding.GuideWindow.IsZero() || now.Sub(binding.GuideWindow) >= bindingGuideWindow {
		binding.GuideWindow, binding.GuideCount = now, 0
	}
	if binding.GuideCount >= 3 {
		return notificationstore.ExecutionBindingReply{Kind: "rate_limited"}, nil
	}
	token, err := notificationNonce(32)
	if err != nil {
		return notificationstore.ExecutionBindingReply{}, err
	}
	expires := now.Add(bindingLinkLifetime)
	challenge := notificationChallengeDoc{ID: executionNotificationID(token), BindingID: binding.ID, BotID: bot.ID,
		ProjectID: bot.ProjectID, Tenant: bot.TenantKey, Generation: binding.Generation + 1,
		CredentialVersion: bot.CredentialVersion, ReceiverGeneration: max(1, config.ReceiveGeneration), Status: notificationstore.BindingPending,
		ExpiresAt: expires, PurgeAt: expires.Add(24 * time.Hour)}
	if active.ID != "" {
		if err := r.expireNotificationChallenge(ctx, active.ID); err != nil {
			return notificationstore.ExecutionBindingReply{}, err
		}
	}
	binding.Generation, binding.ActiveChallenge, binding.CredentialVersion = challenge.Generation, challenge.ID, bot.CredentialVersion
	binding.GuideCount, binding.LastLinkAt = binding.GuideCount+1, now
	binding.UserID, binding.PublicID = 0, ""
	if _, err := r.db.Collection(notificationBindings).ReplaceOne(ctx, idFilter(binding.ID), binding, options.Replace().SetUpsert(true)); err != nil {
		return notificationstore.ExecutionBindingReply{}, err
	}
	if _, err := challenges.InsertOne(ctx, challenge); err != nil {
		return notificationstore.ExecutionBindingReply{}, err
	}
	return notificationstore.ExecutionBindingReply{Kind: "link", Token: token}, nil
}

func (r *NotificationsRepo) expireNotificationChallenge(ctx context.Context, id string) error {
	if id == "" {
		return nil
	}
	fields := bson.D{{Key: "status", Value: "expired"}}
	clear := bson.D{{Key: "code_hash", Value: ""}, {Key: "encrypted_code", Value: ""}}
	_, err := r.db.Collection(notificationChallenges).UpdateOne(ctx, idFilter(id), bson.D{{Key: "$set", Value: fields}, {Key: "$unset", Value: clear}})
	return err
}

func (r *NotificationsRepo) confirmNotificationSender(ctx context.Context, config notificationBotDoc, bot domain.NotificationBot,
	project projectDoc, binding notificationBindingDoc, code string, now time.Time,
) (notificationstore.ExecutionBindingReply, error) {
	invalid := notificationstore.ExecutionBindingReply{Kind: "invalid_code"}
	if binding.ActiveChallenge == "" {
		return invalid, nil
	}
	challenges := r.db.Collection(notificationChallenges)
	var challenge notificationChallengeDoc
	err := challenges.FindOne(ctx, idFilter(binding.ActiveChallenge)).Decode(&challenge)
	if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (!challengeMatchesBot(challenge, config, bot, now) || challenge.Status != notificationstore.BindingClaimed ||
		challenge.BindingID != binding.ID || challenge.Generation != binding.Generation || challenge.Attempts >= bindingMaxGuesses) {
		return invalid, nil
	}
	if err != nil {
		return invalid, err
	}
	if !project.membership().HasMember(challenge.UserID) {
		return invalid, r.expireNotificationChallenge(ctx, challenge.ID)
	}
	known, err := r.bindingAccountExists(ctx, challenge.UserID)
	if err != nil || !known {
		return invalid, err
	}
	code = strings.ToLower(strings.TrimSpace(code))
	if len(code) != 20 || subtle.ConstantTimeCompare([]byte(challenge.CodeHash), []byte(executionNotificationID(code))) != 1 {
		challenge.Attempts++
		if challenge.Attempts >= bindingMaxGuesses {
			challenge.Status, challenge.CodeHash, challenge.EncryptedCode = "expired", "", ""
		}
		_, err := challenges.ReplaceOne(ctx, idFilter(challenge.ID), challenge)
		return invalid, err
	}
	binding.UserID, binding.PublicID, binding.ConfirmedAt = challenge.UserID, bson.NewObjectID().Hex(), now
	binding.GuideCount = 0
	recipient := notificationTargetDoc{ID: notificationTargetID{BotID: bot.ID, TargetID: binding.SenderID}, ProjectID: bot.ProjectID,
		TenantKey: bot.TenantKey, UserID: binding.UserID, IdentityBindingID: binding.PublicID, BindingRevision: bson.NewObjectID().Hex(),
		BindingUpdatedNS: now.UnixNano(), Name: binding.SenderName, CredentialVersion: bot.CredentialVersion}
	if _, err := r.db.Collection(notificationTargets).ReplaceOne(ctx, notificationTargetFilter(bot.ID, binding.SenderID), recipient, options.Replace().SetUpsert(true)); err != nil {
		return invalid, err
	}
	if _, err := r.db.Collection(notificationBindings).ReplaceOne(ctx, idFilter(binding.ID), binding); err != nil {
		return invalid, err
	}
	challenge.Status, challenge.CodeHash, challenge.EncryptedCode = notificationstore.BindingConfirmed, "", ""
	_, err = challenges.ReplaceOne(ctx, idFilter(challenge.ID), challenge)
	return notificationstore.ExecutionBindingReply{Kind: "bound"}, err
}
