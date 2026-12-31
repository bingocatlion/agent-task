// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/tokenstore"

	"github.com/gocql/gocql"
)

const (
	apiTokenTable      = "mantis_execution_api_tokens"
	apiTokenIDTable    = "mantis_execution_api_token_ids"
	apiTokenOwnerTable = "mantis_execution_api_tokens_by_user"
	apiTokenTouchDelay = 5 * time.Minute
)

var (
	_                   tokenstore.Store             = (*TokensRepo)(nil)
	_                   tokenstore.ActiveTokenLookup = (*TokensRepo)(nil)
	errAPITokenConflict                              = errors.New("API token ID or hash already exists")
)

type TokensRepo struct {
	session      *gocql.Session
	accounts     accountstore.Store
	tokens       string
	identifiers  string
	owners       string
	initialReads closedReadCohort[string, tokenRecord]
}

func OpenTokensRepo(ctx context.Context, session *gocql.Session, keyspace string, accounts accountstore.Store) (*TokensRepo, error) {
	if accounts == nil {
		return nil, errors.New("ScyllaDB API tokens require an execution account store")
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < 2 || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution account catalog requires explicit upgrade")
	}
	return &TokensRepo{
		session: session, accounts: accounts, tokens: qualifiedTable(keyspace, apiTokenTable),
		identifiers: qualifiedTable(keyspace, apiTokenIDTable), owners: qualifiedTable(keyspace, apiTokenOwnerTable),
	}, nil
}

type tokenKey struct {
	id   string
	user int64
	hash string
}

type tokenRecord struct {
	key                             tokenKey
	name, prefix                    string
	created, expires, revoked, used int64
	revocation                      gocql.UUID
}

func (record tokenRecord) public() domain.APIToken {
	return domain.APIToken{ID: record.key.id, UserID: record.key.user, Name: record.name, Prefix: record.prefix,
		CreatedAt: time.Unix(0, record.created).UTC(), ExpiresAt: optionalTokenTime(record.expires),
		RevokedAt: optionalTokenTime(record.revoked), LastUsedAt: optionalTokenTime(record.used)}
}

func (record tokenRecord) active(now time.Time) bool {
	return record.revoked == 0 && (record.expires == 0 || record.expires > now.UnixNano())
}

func optionalTokenTime(nanos int64) *time.Time {
	if nanos == 0 {
		return nil
	}
	value := time.Unix(0, nanos).UTC()
	return &value
}

func tokenTimeNanos(value *time.Time) int64 {
	if value == nil || value.IsZero() {
		return 0
	}
	return value.UnixNano()
}

func canonicalSHA256(hash string) string {
	if len(hash) != 64 {
		return ""
	}
	digest, err := hex.DecodeString(hash)
	if err != nil || len(digest) != 32 {
		return ""
	}
	return strings.ToLower(hash)
}

func (r *TokensRepo) query(ctx context.Context, query string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, query, args...).Consistency(gocql.LocalQuorum)
}

func (r *TokensRepo) cas(ctx context.Context, query string, args ...any) (bool, error) {
	return r.query(ctx, query, args...).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).
		RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0}).Idempotent(false).MapScanCAS(make(map[string]any))
}

func (r *TokensRepo) tokenByHash(ctx context.Context, hash string, consistency gocql.Consistency) (tokenRecord, error) {
	record := tokenRecord{key: tokenKey{hash: hash}}
	query := `SELECT token_id, user_id, name, prefix, created_ns, expires_ns, revoked_ns, last_used_ns, revocation_id FROM ` + r.tokens + ` WHERE token_hash = ?`
	err := r.query(ctx, query, hash).Consistency(consistency).Scan(&record.key.id, &record.key.user, &record.name,
		&record.prefix, &record.created, &record.expires, &record.revoked, &record.used, &record.revocation)
	if err == nil && (record.key.id == "" || record.key.user <= 0 || record.created <= 0 || record.revoked < 0 ||
		(record.revoked == 0) != (record.revocation == (gocql.UUID{}))) {
		err = errors.New("invalid ScyllaDB API token authority")
	}
	return record, err
}

func (r *TokensRepo) tokenByID(ctx context.Context, id string) (tokenKey, error) {
	key := tokenKey{id: id}
	err := r.query(ctx, `SELECT user_id, token_hash FROM `+r.identifiers+` WHERE token_id = ?`, id).
		Consistency(gocql.LocalSerial).Scan(&key.user, &key.hash)
	if err == nil && (key.user <= 0 || canonicalSHA256(key.hash) != key.hash || key.hash == "") {
		err = errors.New("invalid ScyllaDB API token identifier reservation")
	}
	return key, err
}

func (r *TokensRepo) PutAPIToken(token domain.APIToken) error {
	key := tokenKey{id: token.ID, user: token.UserID, hash: canonicalSHA256(token.TokenHash)}
	if key.hash == "" || strings.TrimSpace(key.id) != key.id || key.id == "" || key.user <= 0 {
		return errors.New("API token ID, owner, and SHA-256 hash are required")
	}
	if _, found, err := r.accounts.Identity(key.user); err != nil || !found {
		return errors.Join(accountstore.ErrIdentityMismatch, err)
	}
	if token.CreatedAt.IsZero() {
		token.CreatedAt = time.Now().UTC()
	}
	record := tokenRecord{key: key, name: token.Name, prefix: token.Prefix, created: token.CreatedAt.UnixNano(),
		expires: tokenTimeNanos(token.ExpiresAt), revoked: tokenTimeNanos(token.RevokedAt), used: tokenTimeNanos(token.LastUsedAt)}
	if record.created <= 0 || record.revoked < 0 {
		return errors.New("invalid API token creation or revocation time")
	}
	if record.revoked != 0 {
		marker, err := gocql.RandomUUID()
		if err != nil {
			return err
		}
		record.revocation = marker
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	if err := r.reserveTokenID(ctx, key); err != nil {
		return err
	}
	// The listing row is a candidate. It is written before activation and
	// can never authenticate a caller or override the exact hash row.
	if err := r.query(ctx, `INSERT INTO `+r.owners+` (user_id, token_id, token_hash) VALUES (?, ?, ?)`,
		key.user, key.id, key.hash).DefaultTimestamp(false).Exec(); err != nil {
		return errors.New("could not record the ScyllaDB API token owner")
	}
	query := `INSERT INTO ` + r.tokens + ` (token_hash, token_id, user_id, name, prefix, created_ns, expires_ns,
		revoked_ns, last_used_ns, revocation_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`
	applied, err := r.cas(ctx, query, key.hash, key.id, key.user, record.name, record.prefix, record.created,
		record.expires, record.revoked, record.used, record.revocation)
	if err != nil {
		proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		current, err := r.tokenByHash(proof, key.hash, gocql.LocalSerial)
		if err == nil && current == record {
			return nil
		}
		return errors.New("ScyllaDB API token activation could not be confirmed")
	}
	if !applied {
		return errAPITokenConflict
	}
	return nil
}

func (r *TokensRepo) reserveTokenID(ctx context.Context, key tokenKey) error {
	query := `INSERT INTO ` + r.identifiers + ` (token_id, user_id, token_hash) VALUES (?, ?, ?) IF NOT EXISTS`
	applied, err := r.cas(ctx, query, key.id, key.user, key.hash)
	if err == nil && applied {
		return nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	current, err := r.tokenByID(proof, key.id)
	if err != nil {
		return errors.New("ScyllaDB API token ID reservation could not be confirmed")
	}
	if current != key {
		return errAPITokenConflict
	}
	return nil
}

func (r *TokensRepo) APITokens(userID int64) []domain.APIToken {
	result := []domain.APIToken{}
	if userID <= 0 {
		return result
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	var keys []tokenKey
	rows := r.query(ctx, `SELECT token_id, token_hash FROM `+r.owners+` WHERE user_id = ?`, userID).Iter()
	for {
		key := tokenKey{user: userID}
		if !rows.Scan(&key.id, &key.hash) {
			break
		}
		keys = append(keys, key)
	}
	if err := rows.Close(); err != nil {
		return result
	}
	for _, key := range keys {
		record, err := r.tokenByHash(ctx, key.hash, gocql.LocalQuorum)
		if errors.Is(err, gocql.ErrNotFound) {
			continue
		}
		if err != nil {
			return []domain.APIToken{}
		}
		if record.key == key {
			result = append(result, record.public())
		}
	}
	slices.SortFunc(result, func(a, b domain.APIToken) int {
		if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
			return order
		}
		return strings.Compare(b.ID, a.ID)
	})
	return result
}

func (r *TokensRepo) ActiveAPITokenByHash(hash string, now time.Time) (domain.APIToken, bool) {
	token, active, err := r.LookupActiveAPITokenByHash(context.Background(), hash, now)
	return token, active && err == nil
}

func (r *TokensRepo) LookupActiveAPITokenByHash(ctx context.Context, hash string, now time.Time) (domain.APIToken, bool, error) {
	hash = canonicalSHA256(hash)
	if hash == "" {
		return domain.APIToken{}, false, nil
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	// Only share the initial immutable row. Every caller evaluates its own
	// clock and performs its own conditional touch and serial reconciliation.
	record, err := r.initialReads.Do(ctx, hash, func(ctx context.Context, hash string) (tokenRecord, error) {
		return r.tokenByHash(ctx, hash, gocql.LocalQuorum)
	})
	if errors.Is(err, gocql.ErrNotFound) {
		return domain.APIToken{}, false, nil
	}
	if err != nil || !record.active(now) {
		return domain.APIToken{}, false, err
	}
	if record.used > now.Add(-apiTokenTouchDelay).UnixNano() {
		return record.public(), true, nil
	}
	query := `UPDATE ` + r.tokens + ` SET last_used_ns = ? WHERE token_hash = ? IF revoked_ns = 0 AND last_used_ns = ?`
	if applied, err := r.cas(ctx, query, now.UnixNano(), hash, record.used); err == nil && applied {
		record.used = now.UnixNano()
		return record.public(), true, nil
	}
	latest, err := r.tokenByHash(ctx, hash, gocql.LocalSerial)
	if errors.Is(err, gocql.ErrNotFound) {
		return domain.APIToken{}, false, nil
	}
	if err != nil || latest.key != record.key || !latest.active(now) {
		return domain.APIToken{}, false, err
	}
	return latest.public(), true, nil
}

func (r *TokensRepo) RevokeAPIToken(id string, userID int64, now time.Time) bool {
	if id == "" || userID <= 0 || now.UnixNano() <= 0 {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	key, err := r.tokenByID(ctx, id)
	if err != nil || key.user != userID {
		return false
	}
	marker, err := gocql.RandomUUID()
	if err != nil {
		return false
	}
	query := `UPDATE ` + r.tokens + ` SET revoked_ns = ?, revocation_id = ? WHERE token_hash = ?
		IF token_id = ? AND user_id = ? AND revoked_ns = 0`
	applied, err := r.cas(ctx, query, now.UnixNano(), marker, key.hash, key.id, key.user)
	if err == nil {
		return applied
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	current, err := r.tokenByHash(proof, key.hash, gocql.LocalSerial)
	return err == nil && current.key == key && current.revocation == marker && current.revoked == now.UnixNano()
}
