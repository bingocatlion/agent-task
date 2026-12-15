// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/rand"
	"encoding/hex"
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
	notificationBindings   = "execution_notification_sender_bindings"
	notificationChallenges = "execution_notification_link_challenges"
	notificationEvents     = "execution_notification_incoming_events"
	bindingLinkLifetime    = 15 * time.Minute
	bindingGuideWindow     = 10 * time.Minute
	bindingGuideInterval   = time.Minute
	bindingMaxGuesses      = 5
)

var _ notificationstore.ExecutionBindingStore = (*NotificationsRepo)(nil)

type notificationBindingDoc struct {
	ID                string    `bson:"_id"`
	PublicID          string    `bson:"public_id,omitempty"`
	BotID             string    `bson:"bot_id"`
	ProjectID         string    `bson:"project_id"`
	SenderID          string    `bson:"sender_id"`
	SenderName        string    `bson:"sender_name"`
	Tenant            string    `bson:"tenant"`
	UserID            int64     `bson:"user_id,omitempty"`
	Generation        int64     `bson:"generation"`
	CredentialVersion int64     `bson:"credential_version"`
	ActiveChallenge   string    `bson:"active_challenge,omitempty"`
	CreatedAt         time.Time `bson:"created_at"`
	ConfirmedAt       time.Time `bson:"confirmed_at,omitempty"`
	GuideWindow       time.Time `bson:"guide_window,omitempty"`
	GuideCount        int       `bson:"guide_count,omitempty"`
	LastLinkAt        time.Time `bson:"last_link_at,omitempty"`
}

type notificationChallengeDoc struct {
	ID                 string    `bson:"_id"`
	BindingID          string    `bson:"binding_id"`
	BotID              string    `bson:"bot_id"`
	ProjectID          string    `bson:"project_id"`
	Tenant             string    `bson:"tenant"`
	Generation         int64     `bson:"generation"`
	CredentialVersion  int64     `bson:"credential_version"`
	ReceiverGeneration int64     `bson:"receiver_generation"`
	UserID             int64     `bson:"user_id,omitempty"`
	Status             string    `bson:"status"`
	Attempts           int       `bson:"attempts,omitempty"`
	CodeHash           string    `bson:"code_hash,omitempty"`
	EncryptedCode      string    `bson:"encrypted_code,omitempty"`
	ExpiresAt          time.Time `bson:"expires_at"`
	PurgeAt            time.Time `bson:"purge_at"`
}

func maskNotificationSender(value string) string {
	name := []rune(value)
	if len(name) <= 4 {
		return "***"
	}
	return string(name[:2]) + "***" + string(name[len(name)-2:])
}

func notificationNonce(length int) (string, error) {
	buffer := make([]byte, length)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return hex.EncodeToString(buffer), nil
}

func bindingProjectProjection() bson.D {
	return bson.D{{Key: "name", Value: 1}, {Key: "archived_at_ns", Value: 1}, {Key: "owner_user_id", Value: 1}, {Key: "members", Value: 1}}
}

func (r *NotificationsRepo) readBindingProject(ctx context.Context, id string, lock bool) (projectDoc, error) {
	projection := bindingProjectProjection()
	if lock {
		projects := ProjectsRepo{db: r.db}
		return projects.lockProject(ctx, id, projection)
	}
	var project projectDoc
	err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(id), options.FindOne().SetProjection(projection)).Decode(&project)
	return project, err
}

func (r *NotificationsRepo) bindingAccountExists(ctx context.Context, id int64) (bool, error) {
	if id <= 0 {
		return false, nil
	}
	projected := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(accountEntries).FindOne(ctx, idFilter(id), projected).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil, err
}

func (r *NotificationsRepo) ExecutionBindingStatus(ctx context.Context, token string, userID int64) (notificationstore.ExecutionBindingView, error) {
	return r.browserNotificationBinding(ctx, token, userID, false)
}

func (r *NotificationsRepo) ClaimExecutionBinding(ctx context.Context, token string, userID int64) (notificationstore.ExecutionBindingView, error) {
	return r.browserNotificationBinding(ctx, token, userID, true)
}

func (r *NotificationsRepo) browserNotificationBinding(ctx context.Context, token string, userID int64, claim bool) (notificationstore.ExecutionBindingView, error) {
	if len(token) != 64 || userID <= 0 {
		return notificationstore.ExecutionBindingView{}, notificationstore.ErrBindingChallenge
	}
	if _, err := hex.DecodeString(token); err != nil {
		return notificationstore.ExecutionBindingView{}, notificationstore.ErrBindingChallenge
	}
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (notificationstore.ExecutionBindingView, error) {
		var view notificationstore.ExecutionBindingView
		var challenge notificationChallengeDoc
		collection := r.db.Collection(notificationChallenges)
		if err := collection.FindOne(ctx, idFilter(executionNotificationID(token))).Decode(&challenge); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				err = notificationstore.ErrBindingChallenge
			}
			return view, err
		}
		project, err := r.readBindingProject(ctx, challenge.ProjectID, claim)
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (project.ArchivedAtNS != nil || !project.membership().HasMember(userID)) {
			return view, notificationstore.ErrBindingForbidden
		}
		if err != nil {
			return view, err
		}
		known, err := r.bindingAccountExists(ctx, userID)
		if err != nil || !known {
			if err == nil {
				err = notificationstore.ErrBindingForbidden
			}
			return view, err
		}
		botDoc, err := r.readBot(ctx, challenge.BotID, claim)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return view, notificationstore.ErrBindingChallenge
		}
		if err != nil {
			return view, err
		}
		bot, err := receivingNotificationBot(botDoc)
		if errors.Is(err, notificationstore.ErrReceiverLease) || errors.Is(err, mongo.ErrNoDocuments) {
			return view, notificationstore.ErrBindingChallenge
		}
		if err != nil {
			return view, err
		}
		now, err := notificationServerNow(ctx, r.db)
		if err != nil {
			return view, err
		}
		if !challengeMatchesBot(challenge, botDoc, bot, now) {
			return view, notificationstore.ErrBindingChallenge
		}
		var binding notificationBindingDoc
		bindings := r.db.Collection(notificationBindings)
		if claim {
			binding, err = lockCatalogDoc[notificationBindingDoc](ctx, bindings, challenge.BindingID)
		} else {
			err = bindings.FindOne(ctx, idFilter(challenge.BindingID)).Decode(&binding)
		}
		if errors.Is(err, mongo.ErrNoDocuments) || err == nil && (binding.ActiveChallenge != challenge.ID || binding.Generation != challenge.Generation) {
			return view, notificationstore.ErrBindingChallenge
		}
		if err != nil {
			return view, err
		}
		if challenge.UserID > 0 && challenge.UserID != userID {
			return view, notificationstore.ErrBindingForbidden
		}
		view = notificationstore.ExecutionBindingView{ConfigID: bot.ID, Channel: bot.ChannelKind(), BotName: bot.Name,
			ProjectName: project.Name, Sender: maskNotificationSender(binding.SenderID), Status: challenge.Status}
		if claim && challenge.Status != notificationstore.BindingConfirmed {
			challenge.UserID = userID
			return r.claimNotificationBrowserCode(ctx, challenge, view)
		}
		return view, nil
	})
}

func challengeMatchesBot(challenge notificationChallengeDoc, doc notificationBotDoc, bot domain.NotificationBot, now time.Time) bool {
	return challenge.ProjectID == bot.ProjectID && challenge.BotID == bot.ID && challenge.Tenant != "" && challenge.Tenant == bot.TenantKey &&
		bot.TenantState == domain.BotTenantLocked && challenge.CredentialVersion == bot.CredentialVersion &&
		challenge.ReceiverGeneration == max(1, doc.ReceiveGeneration) && challenge.ExpiresAt.After(now) &&
		(challenge.Status == notificationstore.BindingPending || challenge.Status == notificationstore.BindingClaimed || challenge.Status == notificationstore.BindingConfirmed)
}

func challengeCodeAAD(challenge notificationChallengeDoc) string {
	return "execution-notification-code|" + challenge.ID + "|" + challenge.BindingID
}

func (r *NotificationsRepo) claimNotificationBrowserCode(ctx context.Context, challenge notificationChallengeDoc,
	view notificationstore.ExecutionBindingView,
) (notificationstore.ExecutionBindingView, error) {
	if challenge.Status == notificationstore.BindingClaimed {
		code, err := r.keys.Open(challenge.EncryptedCode, challengeCodeAAD(challenge))
		if err != nil || executionNotificationID(string(code)) != challenge.CodeHash {
			return view, notificationstore.ErrBindingChallenge
		}
		view.Command = "/bind " + strings.ToUpper(string(code))
		return view, nil
	}
	code, err := notificationNonce(10)
	if err != nil {
		return view, err
	}
	challenge.EncryptedCode, err = r.keys.Seal([]byte(code), challengeCodeAAD(challenge))
	if err != nil {
		return view, err
	}
	challenge.CodeHash, challenge.Status = executionNotificationID(code), notificationstore.BindingClaimed
	if _, err := r.db.Collection(notificationChallenges).ReplaceOne(ctx, idFilter(challenge.ID), challenge); err != nil {
		return view, err
	}
	view.Status, view.Command = challenge.Status, "/bind "+strings.ToUpper(code)
	return view, nil
}
