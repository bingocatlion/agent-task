// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/tokenstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	apiTokenEntries    = "execution_api_tokens"
	apiTokenTouchDelay = 5 * time.Minute
)

var (
	_ tokenstore.Store             = (*TokensRepo)(nil)
	_ tokenstore.ActiveTokenLookup = (*TokensRepo)(nil)

	errAPITokenAuthorityUnavailable = errors.New("could not verify MongoDB execution API token")
)

type TokensRepo struct {
	db *mongo.Database
}

// OpenTokensRepo audits an explicitly installed MongoDB execution catalog.
func OpenTokensRepo(ctx context.Context, db *mongo.Database) (*TokensRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &TokensRepo{db: db}, nil
}

type apiTokenDoc struct {
	ID           string `bson:"_id"`
	UserID       int64  `bson:"user_id"`
	Name         string `bson:"name"`
	Prefix       string `bson:"prefix"`
	TokenHash    string `bson:"token_hash"`
	CreatedAtNS  int64  `bson:"created_at_ns"`
	ExpiresAtNS  *int64 `bson:"expires_at_ns,omitempty"`
	RevokedAtNS  *int64 `bson:"revoked_at_ns,omitempty"`
	LastUsedAtNS *int64 `bson:"last_used_at_ns,omitempty"`
}

func (doc apiTokenDoc) token() domain.APIToken {
	return domain.APIToken{
		ID: doc.ID, UserID: doc.UserID, Name: doc.Name, Prefix: doc.Prefix,
		CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(), ExpiresAt: timeFromUnixNS(doc.ExpiresAtNS),
		RevokedAt: timeFromUnixNS(doc.RevokedAtNS), LastUsedAt: timeFromUnixNS(doc.LastUsedAtNS),
	}
}

func (r *TokensRepo) APITokens(userID int64) []domain.APIToken {
	out := []domain.APIToken{}
	if userID <= 0 {
		return out
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "user_id", Value: userID}}
	opts := options.Find().SetProjection(bson.D{{Key: "token_hash", Value: 0}}).
		SetSort(bson.D{{Key: "created_at_ns", Value: -1}, {Key: "_id", Value: -1}})
	rows, err := r.db.Collection(apiTokenEntries).Find(ctx, filter, opts)
	if err != nil {
		return out
	}
	var docs []apiTokenDoc
	if err := rows.All(ctx, &docs); err != nil {
		return out
	}
	for _, doc := range docs {
		out = append(out, doc.token())
	}
	return out
}

func (r *TokensRepo) PutAPIToken(token domain.APIToken) error {
	hash, ok := validSHA256Digest(token.TokenHash)
	if !ok || strings.TrimSpace(token.ID) == "" || token.UserID <= 0 {
		return errors.New("API token ID, owner, and SHA-256 hash are required")
	}
	if token.CreatedAt.IsZero() {
		token.CreatedAt = time.Now()
	}
	doc := apiTokenDoc{
		ID: token.ID, UserID: token.UserID, Name: token.Name, Prefix: token.Prefix, TokenHash: hash,
		CreatedAtNS: token.CreatedAt.UnixNano(), ExpiresAtNS: timeToUnixNS(token.ExpiresAt),
		RevokedAtNS: timeToUnixNS(token.RevokedAt), LastUsedAtNS: timeToUnixNS(token.LastUsedAt),
	}
	_, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (struct{}, error) {
		opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
		if err := r.db.Collection(accountEntries).FindOne(ctx, idFilter(token.UserID), opts).Err(); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return struct{}{}, accountstore.ErrIdentityMismatch
			}
			return struct{}{}, err
		}
		_, err := r.db.Collection(apiTokenEntries).InsertOne(ctx, doc)
		if mongo.IsDuplicateKeyError(err) {
			return struct{}{}, errors.New("API token ID or hash already exists")
		}
		return struct{}{}, err
	})
	return err
}

func (r *TokensRepo) ActiveAPITokenByHash(hash string, now time.Time) (domain.APIToken, bool) {
	token, active, err := r.LookupActiveAPITokenByHash(context.Background(), hash, now)
	return token, active && err == nil
}

func (r *TokensRepo) LookupActiveAPITokenByHash(ctx context.Context, hash string, now time.Time) (domain.APIToken, bool, error) {
	hash, ok := validSHA256Digest(hash)
	if !ok {
		return domain.APIToken{}, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.D{
		{Key: "token_hash", Value: hash}, {Key: "revoked_at_ns", Value: nil},
		{Key: "$or", Value: bson.A{bson.D{{Key: "expires_at_ns", Value: nil}}, bson.D{{Key: "expires_at_ns", Value: bson.D{{Key: "$gt", Value: now.UnixNano()}}}}}},
	}
	tokens := r.db.Collection(apiTokenEntries)
	var doc apiTokenDoc
	projection := bson.D{{Key: "token_hash", Value: 0}}
	opts := options.FindOne().SetProjection(projection)
	if err := tokens.FindOne(ctx, filter, opts).Decode(&doc); err != nil {
		return activeAPITokenResult(ctx, doc, err)
	}
	threshold := now.Add(-apiTokenTouchDelay).UnixNano()
	if doc.LastUsedAtNS != nil && *doc.LastUsedAtNS > threshold {
		return activeAPITokenResult(ctx, doc, nil)
	}
	// Apply the same active-token guard when updating last use. If another
	// writer changed it, re-read without accepting a newly revoked token.
	touch := bson.D{{Key: "$or", Value: bson.A{
		bson.D{{Key: "last_used_at_ns", Value: nil}}, bson.D{{Key: "last_used_at_ns", Value: bson.D{{Key: "$lte", Value: threshold}}}},
	}}}
	guard := bson.D{{Key: "$and", Value: bson.A{filter, touch}}}
	fields := setFields(bson.D{{Key: "last_used_at_ns", Value: now.UnixNano()}})
	updateOpts := options.FindOneAndUpdate().SetReturnDocument(options.After).SetProjection(projection)
	err := tokens.FindOneAndUpdate(ctx, guard, fields, updateOpts).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = tokens.FindOne(ctx, filter, opts).Decode(&doc)
	}
	return activeAPITokenResult(ctx, doc, err)
}

func activeAPITokenResult(ctx context.Context, doc apiTokenDoc, err error) (domain.APIToken, bool, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return domain.APIToken{}, false, ctxErr
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.APIToken{}, false, nil
	}
	if err != nil {
		// Driver errors can include connection or command details.
		return domain.APIToken{}, false, errAPITokenAuthorityUnavailable
	}
	return doc.token(), true, nil
}

func (r *TokensRepo) RevokeAPIToken(id string, userID int64, now time.Time) bool {
	if strings.TrimSpace(id) == "" || userID <= 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	filter := append(idFilter(id), bson.E{Key: "user_id", Value: userID}, bson.E{Key: "revoked_at_ns", Value: nil})
	result, err := r.db.Collection(apiTokenEntries).UpdateOne(ctx, filter, setFields(bson.D{{Key: "revoked_at_ns", Value: now.UnixNano()}}))
	return err == nil && result.MatchedCount == 1
}
