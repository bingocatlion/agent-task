// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"

	"github.com/gocql/gocql"
)

const (
	catalogGitHTTPSVersion  = 25
	gitHTTPSCredentialTable = "mantis_execution_git_https_credentials"
	gitHTTPSHostTable       = "mantis_execution_git_https_hosts"
)

var _ gitcredentialstore.Store = (*GitHTTPSRepo)(nil)

type GitHTTPSRepo struct {
	session     *gocql.Session
	accounts    *AccountsRepo
	keys        *credcrypt.Keyring
	hosts       string
	credentials string
}

func OpenGitHTTPSRepo(ctx context.Context, session *gocql.Session, keyspace string, accounts *AccountsRepo,
	keys *credcrypt.Keyring,
) (*GitHTTPSRepo, error) {
	if accounts == nil || accounts.session != session || accounts.table != qualifiedTable(keyspace, accountsTable) {
		return nil, errors.New("ScyllaDB Git HTTPS requires the same execution account authority")
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < catalogGitHTTPSVersion || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB Git HTTPS requires its audited execution catalog")
	}
	return newGitHTTPSRepo(session, keyspace, accounts, keys), nil
}

func newGitHTTPSRepo(session *gocql.Session, keyspace string, accounts *AccountsRepo, keys *credcrypt.Keyring) *GitHTTPSRepo {
	return &GitHTTPSRepo{session: session, accounts: accounts, keys: keys, hosts: qualifiedTable(keyspace, gitHTTPSHostTable),
		credentials: qualifiedTable(keyspace, gitHTTPSCredentialTable)}
}

func (r *GitHTTPSRepo) query(ctx context.Context, query string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, query, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func (r *GitHTTPSRepo) cas(ctx context.Context, query string, args ...any) (bool, error) {
	return r.query(ctx, query, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).Idempotent(false).MapScanCAS(make(map[string]any))
}

func safeGitHTTPSError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return gitcredentialstore.ErrStoreUnavailable
}

func (r *GitHTTPSRepo) requireGitCredentialOwner(ctx context.Context, owner int64) error {
	if owner <= 0 || owner > maxAccountID {
		return gitcredentialstore.ErrCredentialMissing
	}
	snapshot, err := r.accounts.readAccountIdentity(ctx, owner)
	if err != nil {
		return safeGitHTTPSError(ctx)
	}
	if !snapshot.active {
		return gitcredentialstore.ErrCredentialMissing
	}
	return nil
}

type gitHTTPSCredentialRow struct {
	owner   int64
	value   domain.GitHTTPCredential
	box     string
	version gocql.UUID
}

func (row gitHTTPSCredentialRow) validate() error {
	normalized, err := gitcredentialstore.NormalizeCredential(domain.GitHTTPCredentialSecret{GitHTTPCredential: row.value})
	host, hostErr := domain.HTTPSHostScope(row.value.Host)
	normalized.ID = row.value.ID
	if err != nil || hostErr != nil || host != row.value.Host || row.owner <= 0 ||
		row.value.ID != artifactDigest([]byte(host)) || row.version == (gocql.UUID{}) || normalized.GitHTTPCredential != row.value {
		return gitcredentialstore.ErrStoreUnavailable
	}
	return nil
}

func (row gitHTTPSCredentialRow) aad() string {
	return fmt.Sprintf("%s/%d/%s/%s", gitHTTPSCredentialTable, row.owner, row.value.ID, row.value.Host)
}

func (r *GitHTTPSRepo) readGitCredential(ctx context.Context, owner int64, id string) (gitHTTPSCredentialRow, bool, error) {
	row := gitHTTPSCredentialRow{owner: owner, value: domain.GitHTTPCredential{ID: id}}
	statement := "SELECT authority,name,username,platform,token_box,revision FROM " + r.credentials +
		" WHERE owner_user_id=? AND credential_id=?"
	err := r.query(ctx, statement, owner, id).Consistency(gocql.LocalSerial).
		Scan(&row.value.Host, &row.value.Name, &row.value.Username, &row.value.Platform, &row.box, &row.version)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, false, nil
	}
	if err != nil || row.validate() != nil || !credcrypt.IsSealed(row.box) {
		return gitHTTPSCredentialRow{}, false, safeGitHTTPSError(ctx)
	}
	return row, true, nil
}

func (r *GitHTTPSRepo) GitHTTPCredentials(ctx context.Context, owner int64) ([]domain.GitHTTPCredential, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if err := r.requireGitCredentialOwner(ctx, owner); err != nil {
		return nil, err
	}
	query := "SELECT credential_id,authority,name,username,platform,revision FROM " + r.credentials + " WHERE owner_user_id=?"
	rows := r.query(ctx, query, owner).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
	out := []domain.GitHTTPCredential{}
	for {
		row := gitHTTPSCredentialRow{owner: owner}
		if !rows.Scan(&row.value.ID, &row.value.Host, &row.value.Name, &row.value.Username, &row.value.Platform, &row.version) {
			break
		}
		if err := row.validate(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		out = append(out, row.value)
	}
	if err := rows.Close(); err != nil {
		return nil, safeGitHTTPSError(ctx)
	}
	slices.SortFunc(out, func(a, b domain.GitHTTPCredential) int {
		if order := strings.Compare(a.Name, b.Name); order != 0 {
			return order
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out, nil
}

func (r *GitHTTPSRepo) SaveGitHTTPCredential(ctx context.Context, owner int64, existing string, input domain.GitHTTPCredentialSecret) error {
	if existing == domain.ManagedGitHTTPCredentialID || input.Managed {
		return gitcredentialstore.ErrCredentialManaged
	}
	if _, err := domain.HTTPSHostScope(input.Host); err != nil {
		return err
	}
	normalized, err := gitcredentialstore.NormalizeCredential(input)
	if err != nil {
		return err
	}
	row := gitHTTPSCredentialRow{owner: owner, value: normalized.GitHTTPCredential}
	row.value.ID = artifactDigest([]byte(row.value.Host))
	if existing != "" && existing != row.value.ID {
		return gitcredentialstore.ErrCredentialMissing
	}
	if existing == "" && normalized.Token == "" {
		return gitcredentialstore.ErrTokenRequired
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if err := r.requireGitCredentialOwner(ctx, owner); err != nil {
		return err
	}
	row.version, err = gocql.RandomUUID()
	if err != nil {
		return safeGitHTTPSError(ctx)
	}
	if normalized.Token != "" {
		row.box, err = r.keys.Seal([]byte(normalized.Token), row.aad())
		if err != nil {
			return safeGitHTTPSError(ctx)
		}
	}
	var query string
	var args []any
	if existing == "" {
		query = "INSERT INTO " + r.credentials +
			" (owner_user_id,credential_id,authority,name,username,platform,token_box,revision) VALUES (?,?,?,?,?,?,?,?) IF NOT EXISTS"
		args = []any{owner, row.value.ID, row.value.Host, row.value.Name, row.value.Username, row.value.Platform, row.box, row.version}
	} else {
		query = "UPDATE " + r.credentials + " SET name=?,username=?,platform=?,revision=?"
		args = []any{row.value.Name, row.value.Username, row.value.Platform, row.version}
		if row.box != "" {
			query += ",token_box=?"
			args = append(args, row.box)
		}
		query += " WHERE owner_user_id=? AND credential_id=? IF authority=?"
		args = append(args, owner, row.value.ID, row.value.Host)
	}
	applied, err := r.cas(ctx, query, args...)
	if err != nil {
		found, ok, readErr := r.readGitCredential(ctx, owner, row.value.ID)
		if readErr == nil && ok && found.version == row.version {
			return nil
		}
		return safeGitHTTPSError(ctx)
	}
	if applied {
		return nil
	}
	if existing == "" {
		return gitcredentialstore.ErrCredentialExists
	}
	return gitcredentialstore.ErrCredentialMissing
}

func (r *GitHTTPSRepo) DeleteGitHTTPCredential(ctx context.Context, owner int64, id string) error {
	if id == domain.ManagedGitHTTPCredentialID {
		return gitcredentialstore.ErrCredentialManaged
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if err := r.requireGitCredentialOwner(ctx, owner); err != nil {
		return err
	}
	if canonicalSHA256(id) != id || id == "" {
		return nil
	}
	query := "DELETE FROM " + r.credentials + " WHERE owner_user_id=? AND credential_id=? IF EXISTS"
	if _, err := r.cas(ctx, query, owner, id); err != nil {
		return safeGitHTTPSError(ctx)
	}
	return nil
}

func (r *GitHTTPSRepo) GitHTTPCredentialByID(ctx context.Context, owner int64, id string) (domain.GitHTTPCredentialSecret, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if err := r.requireGitCredentialOwner(ctx, owner); err != nil {
		return domain.GitHTTPCredentialSecret{}, false, err
	}
	return r.gitCredentialSecret(ctx, owner, id)
}

func (r *GitHTTPSRepo) gitCredentialSecret(ctx context.Context, owner int64, id string) (domain.GitHTTPCredentialSecret, bool, error) {
	if canonicalSHA256(id) != id || id == "" {
		return domain.GitHTTPCredentialSecret{}, false, nil
	}
	row, found, err := r.readGitCredential(ctx, owner, id)
	if err != nil || !found {
		return domain.GitHTTPCredentialSecret{}, false, err
	}
	token, err := r.keys.Open(row.box, row.aad())
	if err != nil || len(token) == 0 {
		return domain.GitHTTPCredentialSecret{}, false, safeGitHTTPSError(ctx)
	}
	return domain.GitHTTPCredentialSecret{GitHTTPCredential: row.value, Token: string(token)}, true, nil
}
