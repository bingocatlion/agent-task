// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	accountEntries   = "execution_accounts"
	localAccounts    = "execution_local_accounts"
	accountSequences = "execution_account_sequences"
)

var _ accountstore.Store = (*AccountsRepo)(nil)

type AccountsRepo struct {
	db *mongo.Database
}

// OpenAccountsRepo audits the explicit execution catalog before opening it.
func OpenAccountsRepo(ctx context.Context, db *mongo.Database) (*AccountsRepo, error) {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return nil, err
	}
	if _, err := auditDispatchSchema(ctx, db); err != nil {
		return nil, err
	}
	return &AccountsRepo{db: db}, nil
}

type accountDoc struct {
	ID             int64  `bson:"_id"`
	CanonicalLogin string `bson:"canonical_login"`
	LoginName      string `bson:"login_name"`
	StaffID        int    `bson:"staff_id"`
	ChineseName    string `bson:"chinese_name"`
	DeptID         int    `bson:"dept_id"`
	DeptName       string `bson:"dept_name"`
	PlatformRole   string `bson:"platform_role"`
	CreatedAtNS    int64  `bson:"created_at_ns"`
	UpdatedAtNS    int64  `bson:"updated_at_ns"`
}

func (doc accountDoc) user() domain.User {
	return domain.User{
		ID: doc.ID, LoginName: doc.LoginName, StaffID: doc.StaffID, ChineseName: doc.ChineseName,
		DeptID: doc.DeptID, DeptName: doc.DeptName, PlatformRole: doc.PlatformRole,
		CreatedAt: time.Unix(0, doc.CreatedAtNS).UTC(), UpdatedAt: time.Unix(0, doc.UpdatedAtNS).UTC(),
	}
}

func accountLoginFilter(login string) bson.D {
	return bson.D{{Key: "canonical_login", Value: accountstore.CanonicalLogin(login)}}
}

func (r *AccountsRepo) Identity(id int64) (domain.User, bool, error) {
	if id <= 0 {
		return domain.User{}, false, nil
	}
	return r.identity(idFilter(id))
}

func (r *AccountsRepo) IdentityByLogin(login string) (domain.User, bool, error) {
	if accountstore.CanonicalLogin(login) == "" {
		return domain.User{}, false, nil
	}
	return r.identity(accountLoginFilter(login))
}

func (r *AccountsRepo) identity(filter bson.D) (domain.User, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	return r.readIdentity(ctx, filter)
}

func (r *AccountsRepo) readIdentity(ctx context.Context, filter bson.D) (domain.User, bool, error) {
	var doc accountDoc
	err := r.db.Collection(accountEntries).FindOne(ctx, filter).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.User{}, false, nil
	}
	if err != nil {
		return domain.User{}, false, err
	}
	if doc.ID <= 0 || doc.CanonicalLogin == "" || doc.CanonicalLogin != accountstore.CanonicalLogin(doc.LoginName) {
		return domain.User{}, false, accountstore.ErrIdentityMismatch
	}
	return doc.user(), true, nil
}

func (r *AccountsRepo) RefreshIdentity(user domain.User) (domain.User, error) {
	login := strings.TrimSpace(user.LoginName)
	if login == "" {
		return domain.User{}, accountstore.ErrIdentityMismatch
	}
	return transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.User, error) {
		accounts := r.db.Collection(accountEntries)
		filter := accountLoginFilter(login)
		var current accountDoc
		err := accounts.FindOne(ctx, filter).Decode(&current)
		switch {
		case errors.Is(err, mongo.ErrNoDocuments):
			if user.ID > 0 {
				return domain.User{}, accountstore.ErrIdentityMismatch
			}
			id, err := r.nextAccountID(ctx)
			if err != nil {
				return domain.User{}, err
			}
			now := time.Now().UnixNano()
			current = accountDoc{ID: id, LoginName: login, CanonicalLogin: accountstore.CanonicalLogin(login),
				StaffID: user.StaffID, ChineseName: user.ChineseName, DeptID: user.DeptID, DeptName: user.DeptName,
				CreatedAtNS: now, UpdatedAtNS: now}
			if _, err := accounts.InsertOne(ctx, current); err != nil {
				if mongo.IsDuplicateKeyError(err) {
					return domain.User{}, errWriteRace
				}
				return domain.User{}, err
			}
		case err != nil:
			return domain.User{}, err
		default:
			if user.ID > 0 && user.ID != current.ID {
				return domain.User{}, accountstore.ErrIdentityMismatch
			}
			// Refresh writes only identity fields. A concurrent role change
			// is kept even when MongoDB retries this transaction.
			fields := bson.D{{Key: "staff_id", Value: user.StaffID}, {Key: "chinese_name", Value: user.ChineseName},
				{Key: "dept_id", Value: user.DeptID}, {Key: "dept_name", Value: user.DeptName}, {Key: "updated_at_ns", Value: time.Now().UnixNano()}}
			opts := options.FindOneAndUpdate().SetReturnDocument(options.After)
			if err := accounts.FindOneAndUpdate(ctx, idFilter(current.ID), setFields(fields), opts).Decode(&current); err != nil {
				return domain.User{}, err
			}
		}
		return current.user(), nil
	})
}

func (r *AccountsRepo) NeedsLocalBootstrap() (bool, error) {
	return transaction(context.Background(), r.db.Client(), r.needsLocalBootstrap)
}

func (r *AccountsRepo) needsLocalBootstrap(ctx context.Context) (bool, error) {
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	if err := r.db.Collection(localAccounts).FindOne(ctx, bson.D{}, opts).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
		return false, err
	}
	filter := bson.D{{Key: "platform_role", Value: domain.PlatformRoleAdmin}}
	err := r.db.Collection(accountEntries).FindOne(ctx, filter, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return true, nil
	}
	return false, err
}

func (r *AccountsRepo) RegisterLocalAccount(login, password string, policy accountstore.SignupPolicy) (domain.User, bool, error) {
	login = strings.TrimSpace(login)
	if login == "" {
		return domain.User{}, false, accountstore.ErrIdentityMismatch
	}
	if !policy.AllowSignup && !policy.AllowBootstrap {
		return domain.User{}, false, accountstore.ErrSignupClosed
	}
	hash, err := accountstore.HashPassword(password)
	if err != nil {
		return domain.User{}, false, err
	}
	defer clear(hash)
	user, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (domain.User, error) {
		id, err := r.nextAccountID(ctx)
		if err != nil {
			return domain.User{}, err
		}
		// The sequence write serializes enrollment before checking who may
		// obtain the initial role, even across separate service processes.
		bootstrap := false
		if policy.AllowBootstrap {
			bootstrap, err = r.needsLocalBootstrap(ctx)
			if err != nil {
				return domain.User{}, err
			}
		}
		if !bootstrap && !policy.AllowSignup {
			return domain.User{}, accountstore.ErrSignupClosed
		}
		now := time.Now().UnixNano()
		doc := accountDoc{ID: id, LoginName: login, CanonicalLogin: accountstore.CanonicalLogin(login), ChineseName: login,
			CreatedAtNS: now, UpdatedAtNS: now}
		if bootstrap {
			doc.PlatformRole = domain.PlatformRoleAdmin
		}
		if _, err := r.db.Collection(accountEntries).InsertOne(ctx, doc); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return domain.User{}, accountstore.ErrLoginTaken
			}
			return domain.User{}, err
		}
		_, err = r.db.Collection(localAccounts).InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "password_hash", Value: string(hash)}})
		return doc.user(), err
	})
	return user, err == nil && domain.IsPlatformAdmin(user), err
}

func (r *AccountsRepo) nextAccountID(ctx context.Context) (int64, error) {
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "value", Value: int64(1)}}}}
	opts := options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)
	var counter struct {
		Value int64 `bson:"value"`
	}
	err := r.db.Collection(accountSequences).FindOneAndUpdate(ctx, idFilter("account_id"), update, opts).Decode(&counter)
	if mongo.IsDuplicateKeyError(err) {
		return 0, errWriteRace
	}
	return counter.Value, err
}

func (r *AccountsRepo) CheckLocalPassword(id int64, password string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	var credentials struct {
		Hash string `bson:"password_hash"`
	}
	opts := options.FindOne().SetProjection(bson.D{{Key: "password_hash", Value: 1}})
	err := r.db.Collection(localAccounts).FindOne(ctx, idFilter(id), opts).Decode(&credentials)
	if err != nil {
		credentials.Hash = ""
	}
	return accountstore.CheckPassword(credentials.Hash, password)
}

// SetUserPlatformRole is an operator action. Profile refresh never calls it.
func (r *AccountsRepo) SetUserPlatformRole(id int64, role string) error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	fields := bson.D{{Key: "platform_role", Value: accountstore.CanonicalLogin(role)}, {Key: "updated_at_ns", Value: time.Now().UnixNano()}}
	result, err := r.db.Collection(accountEntries).UpdateOne(ctx, idFilter(id), setFields(fields))
	if err != nil {
		return err
	}
	if result.MatchedCount == 0 {
		return accountstore.ErrIdentityMismatch
	}
	return nil
}
