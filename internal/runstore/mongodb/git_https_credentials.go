// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const gitHTTPSCredentialEntries = "execution_git_https_credentials"

var _ gitcredentialstore.Store = (*GitHTTPSRepo)(nil)

type GitHTTPSRepo struct {
	db   *mongo.Database
	keys *credcrypt.Keyring
}

func OpenGitHTTPSRepo(ctx context.Context, db *mongo.Database, keys *credcrypt.Keyring) (*GitHTTPSRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &GitHTTPSRepo{db: db, keys: keys}, nil
}

type gitHTTPSCredentialDoc struct {
	ID           string `bson:"_id"`
	UserID       int64  `bson:"user_id"`
	CredentialID string `bson:"credential_id"`
	Name         string `bson:"name"`
	Authority    string `bson:"authority"`
	Username     string `bson:"username"`
	Platform     string `bson:"platform"`
	TokenBox     string `bson:"token_box"`
	CreatedAtNS  int64  `bson:"created_at_ns"`
	UpdatedAtNS  int64  `bson:"updated_at_ns"`
}

func gitHTTPSCredentialID(authority string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(authority)))
}

func gitHTTPSCredentialKey(userID int64, credentialID string) string {
	return fmt.Sprintf("%d/%s", userID, credentialID)
}

func gitHTTPSCredentialFilter(userID int64, credentialID string) bson.D {
	return append(idFilter(gitHTTPSCredentialKey(userID, credentialID)), bson.E{Key: "user_id", Value: userID},
		bson.E{Key: "credential_id", Value: credentialID})
}

func (doc gitHTTPSCredentialDoc) metadata() (domain.GitHTTPCredential, error) {
	host, err := domain.HTTPSHostScope(doc.Authority)
	if err != nil || host != doc.Authority || doc.CredentialID != gitHTTPSCredentialID(host) ||
		doc.UserID <= 0 || doc.ID != gitHTTPSCredentialKey(doc.UserID, doc.CredentialID) {
		return domain.GitHTTPCredential{}, gitcredentialstore.ErrStoreUnavailable
	}
	return domain.GitHTTPCredential{ID: doc.CredentialID, Host: host, Name: doc.Name, Platform: doc.Platform, Username: doc.Username}, nil
}

func (doc gitHTTPSCredentialDoc) aad() string {
	return gitHTTPSCredentialEntries + "/" + doc.ID + "/" + doc.Authority
}

func (r *GitHTTPSRepo) secret(doc gitHTTPSCredentialDoc) (domain.GitHTTPCredentialSecret, error) {
	metadata, err := doc.metadata()
	if err != nil || !credcrypt.IsSealed(doc.TokenBox) {
		return domain.GitHTTPCredentialSecret{}, gitcredentialstore.ErrStoreUnavailable
	}
	token, err := r.keys.Open(doc.TokenBox, doc.aad())
	if err != nil || len(token) == 0 {
		return domain.GitHTTPCredentialSecret{}, gitcredentialstore.ErrStoreUnavailable
	}
	return domain.GitHTTPCredentialSecret{GitHTTPCredential: metadata, Token: string(token)}, nil
}

func (r *GitHTTPSRepo) requireOwner(ctx context.Context, userID int64) error {
	if userID <= 0 {
		return gitcredentialstore.ErrCredentialMissing
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err := r.db.Collection(accountEntries).FindOne(ctx, idFilter(userID), opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return gitcredentialstore.ErrCredentialMissing
	}
	return err
}

func (r *GitHTTPSRepo) GitHTTPCredentials(ctx context.Context, userID int64) ([]domain.GitHTTPCredential, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if userID <= 0 {
		return nil, gitcredentialstore.ErrCredentialMissing
	}
	opts := options.Find().SetSort(bson.D{{Key: "name", Value: 1}, {Key: "credential_id", Value: 1}}).
		SetProjection(bson.D{{Key: "token_box", Value: 0}})
	cursor, err := r.db.Collection(gitHTTPSCredentialEntries).Find(ctx, bson.D{{Key: "user_id", Value: userID}}, opts)
	if err != nil {
		return nil, safeGitHTTPSError(ctx, err)
	}
	defer cursor.Close(ctx)
	out := []domain.GitHTTPCredential{}
	for cursor.Next(ctx) {
		var doc gitHTTPSCredentialDoc
		if err := cursor.Decode(&doc); err != nil {
			return nil, safeGitHTTPSError(ctx, err)
		}
		metadata, err := doc.metadata()
		if err != nil {
			return nil, err
		}
		out = append(out, metadata)
	}
	return out, safeGitHTTPSError(ctx, cursor.Err())
}

func (r *GitHTTPSRepo) SaveGitHTTPCredential(ctx context.Context, userID int64, existingID string, input domain.GitHTTPCredentialSecret) error {
	if existingID == domain.ManagedGitHTTPCredentialID || input.Managed {
		return gitcredentialstore.ErrCredentialManaged
	}
	if _, err := domain.HTTPSHostScope(input.Host); err != nil {
		return err
	}
	input, err := gitcredentialstore.NormalizeCredential(input)
	if err != nil {
		return err
	}
	doc := gitHTTPSCredentialDoc{UserID: userID, CredentialID: gitHTTPSCredentialID(input.Host),
		Authority: input.Host, Name: input.Name, Username: input.Username, Platform: input.Platform}
	doc.ID = gitHTTPSCredentialKey(userID, doc.CredentialID)
	doc.UpdatedAtNS = time.Now().UTC().UnixNano()
	if existingID != "" && existingID != doc.CredentialID {
		return gitcredentialstore.ErrCredentialMissing
	}
	if existingID == "" && input.Token == "" {
		return gitcredentialstore.ErrTokenRequired
	}
	if input.Token != "" {
		doc.TokenBox, err = r.keys.Seal([]byte(input.Token), doc.aad())
		if err != nil {
			return err
		}
	}
	_, err = transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		if err := r.requireOwner(ctx, userID); err != nil {
			return struct{}{}, err
		}
		collection := r.db.Collection(gitHTTPSCredentialEntries)
		if existingID == "" {
			doc.CreatedAtNS = doc.UpdatedAtNS
			_, err := collection.InsertOne(ctx, doc)
			if mongo.IsDuplicateKeyError(err) {
				err = gitcredentialstore.ErrCredentialExists
			}
			return struct{}{}, err
		}
		fields := bson.D{{Key: "name", Value: doc.Name}, {Key: "platform", Value: doc.Platform},
			{Key: "username", Value: doc.Username}, {Key: "updated_at_ns", Value: doc.UpdatedAtNS}}
		if doc.TokenBox != "" {
			fields = append(fields, bson.E{Key: "token_box", Value: doc.TokenBox})
		}
		filter := append(gitHTTPSCredentialFilter(userID, existingID), bson.E{Key: "authority", Value: doc.Authority})
		result, err := collection.UpdateOne(ctx, filter, bson.D{{Key: "$set", Value: fields}})
		if err == nil && result.MatchedCount == 0 {
			err = gitcredentialstore.ErrCredentialMissing
		}
		return struct{}{}, err
	})
	return safeGitHTTPSError(ctx, err)
}

func (r *GitHTTPSRepo) DeleteGitHTTPCredential(ctx context.Context, userID int64, id string) error {
	if id == domain.ManagedGitHTTPCredentialID {
		return gitcredentialstore.ErrCredentialManaged
	}
	if userID <= 0 {
		return gitcredentialstore.ErrCredentialMissing
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	_, err := r.db.Collection(gitHTTPSCredentialEntries).DeleteOne(ctx, gitHTTPSCredentialFilter(userID, id))
	return safeGitHTTPSError(ctx, err)
}

func (r *GitHTTPSRepo) GitHTTPCredentialByID(ctx context.Context, userID int64, id string) (domain.GitHTTPCredentialSecret, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if userID <= 0 {
		return domain.GitHTTPCredentialSecret{}, false, nil
	}
	var doc gitHTTPSCredentialDoc
	err := r.db.Collection(gitHTTPSCredentialEntries).FindOne(ctx, gitHTTPSCredentialFilter(userID, id)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.GitHTTPCredentialSecret{}, false, nil
	}
	if err != nil {
		return domain.GitHTTPCredentialSecret{}, false, safeGitHTTPSError(ctx, err)
	}
	secret, err := r.secret(doc)
	return secret, err == nil, err
}

func safeGitHTTPSError(ctx context.Context, err error) error {
	if err == nil || errors.Is(err, gitcredentialstore.ErrCredentialMissing) || errors.Is(err, gitcredentialstore.ErrCredentialExists) ||
		errors.Is(err, gitcredentialstore.ErrHostChanged) || errors.Is(err, gitcredentialstore.ErrHostExists) {
		return err
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return gitcredentialstore.ErrStoreUnavailable
}

// MRHostCredential never falls back to a different account, host, or platform.
// Only GitHub's built-in public endpoint or an explicitly approved host may poll.
func (r *GitHTTPSRepo) MRHostCredential(ctx context.Context, owner int64, host, platform string) (domain.GitHTTPCredentialSecret, bool, error) {
	secret, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.GitHTTPCredentialSecret, error) {
		var empty domain.GitHTTPCredentialSecret
		if host != "github.com" || platform != domain.GitPlatformGitHub {
			var doc gitHTTPSHostDoc
			if err := r.db.Collection(gitHTTPSHostEntries).FindOne(ctx, idFilter(host)).Decode(&doc); err != nil {
				return empty, err
			}
			entry, err := doc.host()
			if err != nil || entry.Platform != platform || entry.Host != host {
				return empty, err
			}
		}
		if err := r.requireOwner(ctx, owner); err != nil {
			return empty, err
		}
		cred, ok, err := r.GitHTTPCredentialByID(ctx, owner, gitHTTPSCredentialID(host))
		if err != nil || !ok || cred.Host != host || cred.Platform != platform {
			return empty, err
		}
		return cred, nil
	})
	if errors.Is(err, mongo.ErrNoDocuments) || errors.Is(err, gitcredentialstore.ErrCredentialMissing) {
		return domain.GitHTTPCredentialSecret{}, false, nil
	}
	return secret, err == nil && secret.Token != "", safeGitHTTPSError(ctx, err)
}
