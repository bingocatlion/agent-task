// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	accountsTable         = "mantis_execution_accounts"
	accountBootstrapTable = "mantis_execution_account_bootstrap"
	accountActive         = "active"
	accountStaged         = "staged"
	accountRetired        = "retired"
	accountLocal          = "local"
	accountProvider       = "provider"
	maxAccountID          = (1 << 53) - 1
	accountProbeLimit     = 32
	accountWriteLimit     = 8
	maxAccountProfile     = 64 << 10
)

var (
	_                       accountstore.Store = (*AccountsRepo)(nil)
	errAccountCommitUnknown                    = errors.New("ScyllaDB account change could not be confirmed")
	errAccountChanged                          = errors.New("ScyllaDB account changed during the operation")
)

// AccountsRepo owns the canonical identity and local credentials in a single
// account partition. The bootstrap partition closes monotonically and is not
// consulted by identity reads, established local signup, or profile refresh.
type AccountsRepo struct {
	session               *gocql.Session
	table, bootstrapTable string
	bootstrapClosed       atomic.Bool
	insightManagement     *insightManagementAuthority
	identityReads         closedReadCohort[int64, accountIdentitySnapshot]
}

func OpenAccountsRepo(ctx context.Context, session *gocql.Session, keyspace string) (*AccountsRepo, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version < 2 || audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution accounts require a current execution catalog")
	}
	repo := &AccountsRepo{session: session, table: qualifiedTable(keyspace, accountsTable),
		bootstrapTable: qualifiedTable(keyspace, accountBootstrapTable),
		identityReads:  closedReadCohort[int64, accountIdentitySnapshot]{serializePerKey: true}}
	if audit.Version == len(audit.History) && hasInsightManagementCatalogRelease(audit.History[audit.Version-1]) {
		repo.insightManagement = newInsightManagementAuthority(session, keyspace)
	}
	return repo, nil
}

type accountProfile struct {
	LoginName, ChineseName, DeptName, PlatformRole    string
	StaffID, DeptID                                   int
	CreatedAt, UpdatedAt                              time.Time
	SignupAllowed, BootstrapAllowed, BootstrapApplied bool
	RunnerPreferences                                 map[string]runnerPreference `json:"runnerPreferences,omitempty"`
}

type accountRow struct {
	id                     int64
	canonical, kind, state string
	version                int64
	nonce, operation       gocql.UUID
	profile                accountProfile
	hash                   []byte
}

func (row accountRow) identity() domain.User {
	p := row.profile
	return domain.User{ID: row.id, LoginName: p.LoginName, ChineseName: p.ChineseName, StaffID: p.StaffID,
		DeptID: p.DeptID, DeptName: p.DeptName, PlatformRole: p.PlatformRole, CreatedAt: p.CreatedAt, UpdatedAt: p.UpdatedAt}
}

func accountLogin(login string) (string, bool) {
	canonical := accountstore.CanonicalLogin(login)
	return canonical, canonical != "" && len(canonical) <= 191 && utf8.ValidString(canonical) &&
		!strings.ContainsFunc(canonical, unicode.IsControl)
}

func accountCandidateID(canonical string, probe byte) int64 {
	digest := sha256.Sum256(append([]byte{probe}, canonical...))
	return int64(binary.BigEndian.Uint64(digest[:8])%maxAccountID + 1)
}

func (r *AccountsRepo) query(ctx context.Context, query string, args ...any) *gocql.Query {
	return r.session.QueryWithContext(ctx, query, args...).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
}

func (r *AccountsRepo) cas(ctx context.Context, statement string, args ...any) (bool, error) {
	return r.query(ctx, statement, args...).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).Idempotent(false).MapScanCAS(make(map[string]any))
}

func (r *AccountsRepo) readAccount(ctx context.Context, id int64, credentials bool) (accountRow, error) {
	row := accountRow{id: id}
	var profile []byte
	columns := `canonical_login, account_kind, account_state, account_version, account_nonce, operation_id, profile`
	values := []any{&row.canonical, &row.kind, &row.state, &row.version, &row.nonce, &row.operation, &profile}
	if credentials {
		columns += ", password_hash"
		values = append(values, &row.hash)
	}
	err := r.query(ctx, `SELECT `+columns+` FROM `+r.table+` WHERE account_id = ?`, id).Consistency(gocql.LocalSerial).Scan(values...)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, nil
	}
	if err != nil {
		return accountRow{}, errors.New("could not read the ScyllaDB execution account")
	}
	canonical, valid := accountLogin(row.canonical)
	if !valid || canonical != row.canonical || row.version <= 0 || row.nonce == (gocql.UUID{}) || row.operation == (gocql.UUID{}) {
		return accountRow{}, accountstore.ErrIdentityMismatch
	}
	switch row.state {
	case accountRetired:
		if row.kind != "" || len(profile) != 0 || len(row.hash) != 0 {
			return accountRow{}, accountstore.ErrIdentityMismatch
		}
	case accountActive, accountStaged:
		if len(profile) == 0 || len(profile) > maxAccountProfile || json.Unmarshal(profile, &row.profile) != nil ||
			accountstore.CanonicalLogin(row.profile.LoginName) != row.canonical || row.profile.CreatedAt.IsZero() || row.profile.UpdatedAt.IsZero() ||
			row.kind != accountProvider && row.kind != accountLocal || row.state == accountStaged && row.kind != accountLocal ||
			credentials && row.kind == accountLocal && len(row.hash) != 60 || credentials && row.kind == accountProvider && len(row.hash) != 0 {
			return accountRow{}, accountstore.ErrIdentityMismatch
		}
	default:
		return accountRow{}, accountstore.ErrIdentityMismatch
	}
	return row, nil
}

func (r *AccountsRepo) findAccount(ctx context.Context, canonical string, credentials bool) (accountRow, error) {
	for probe := range byte(accountProbeLimit) {
		row, err := r.readAccount(ctx, accountCandidateID(canonical, probe), credentials)
		if err != nil || row.canonical == canonical || row.version == 0 {
			return row, err
		}
	}
	return accountRow{}, errors.New("ScyllaDB account address probe limit exceeded")
}

func (r *AccountsRepo) Identity(id int64) (domain.User, bool, error) {
	if id <= 0 || id > maxAccountID {
		return domain.User{}, false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	snapshot, err := r.readAccountIdentityCohort(ctx, id)
	if err != nil || !snapshot.active {
		return domain.User{}, false, err
	}
	return (accountRow{id: id, profile: snapshot.profile}).identity(), true, nil
}

// Only the scalar public profile crosses the read cohort boundary. Each
// identity call constructs its own user without sharing credential bytes.
type accountIdentitySnapshot struct {
	profile accountProfile
	active  bool
}

func (r *AccountsRepo) readAccountIdentityCohort(ctx context.Context, id int64) (accountIdentitySnapshot, error) {
	return r.identityReads.Do(ctx, id, r.readAccountIdentity)
}

func (r *AccountsRepo) readAccountIdentity(ctx context.Context, id int64) (accountIdentitySnapshot, error) {
	row, err := r.readAccount(ctx, id, false)
	if err != nil || row.state != accountActive {
		return accountIdentitySnapshot{}, err
	}
	row.profile.RunnerPreferences = nil
	return accountIdentitySnapshot{profile: row.profile, active: true}, nil
}

func (r *AccountsRepo) IdentityByLogin(login string) (domain.User, bool, error) {
	canonical, valid := accountLogin(login)
	if !valid {
		return domain.User{}, false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	row, err := r.findAccount(ctx, canonical, false)
	if err != nil || row.state != accountActive {
		return domain.User{}, false, err
	}
	return row.identity(), true, nil
}

func (r *AccountsRepo) CheckLocalPassword(id int64, password string) bool {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	var hash string
	if id > 0 && id <= maxAccountID {
		row, err := r.readAccount(ctx, id, true)
		if err == nil && row.state == accountActive && row.kind == accountLocal {
			hash = string(row.hash)
		}
		clear(row.hash)
	}
	return accountstore.CheckPassword(hash, password)
}

func (r *AccountsRepo) RefreshIdentity(user domain.User) (domain.User, error) {
	canonical, valid := accountLogin(user.LoginName)
	if !valid || user.ID < 0 {
		return domain.User{}, accountstore.ErrIdentityMismatch
	}
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	for range accountWriteLimit {
		row, err := r.findAccount(ctx, canonical, false)
		if err != nil {
			return domain.User{}, err
		}
		if user.ID > 0 && (row.state != accountActive || row.id != user.ID) {
			return domain.User{}, accountstore.ErrIdentityMismatch
		}
		switch row.state {
		case accountActive:
			row.profile.ChineseName, row.profile.DeptName = user.ChineseName, user.DeptName
			row.profile.StaffID, row.profile.DeptID = user.StaffID, user.DeptID
			row.profile.UpdatedAt = laterTime(row.profile.UpdatedAt, time.Now().UTC())
			saved, err := r.writeAccount(ctx, row, false)
			if err != nil {
				return domain.User{}, err
			}
			if saved {
				return row.identity(), nil
			}
		case accountStaged:
			// While the first enrollment is unresolved, a provider login
			// cannot take over the staged local name.
			changed, err := r.resolveAbandonedStage(ctx, row)
			if err != nil || !changed {
				if err == nil {
					err = accountstore.ErrIdentityMismatch
				}
				return domain.User{}, err
			}
		default:
			row, err = newAccount(row, canonical, accountProvider, accountActive, strings.TrimSpace(user.LoginName))
			if err != nil {
				return domain.User{}, err
			}
			row.profile.ChineseName, row.profile.DeptName = user.ChineseName, user.DeptName
			row.profile.StaffID, row.profile.DeptID = user.StaffID, user.DeptID
			saved, err := r.writeAccount(ctx, row, true)
			if err != nil {
				return domain.User{}, err
			}
			if saved {
				return row.identity(), nil
			}
		}
	}
	return domain.User{}, errAccountChanged
}

func newAccount(row accountRow, canonical, kind, state, login string) (accountRow, error) {
	nonce, err := gocql.RandomUUID()
	if err != nil {
		return accountRow{}, err
	}
	now := time.Now().UTC()
	row.canonical, row.kind, row.state, row.nonce = canonical, kind, state, nonce
	row.profile = accountProfile{LoginName: login, CreatedAt: now, UpdatedAt: now}
	return row, nil
}

func (r *AccountsRepo) writeAccount(ctx context.Context, row accountRow, credentials bool) (bool, error) {
	operation, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	profile := []byte{}
	if row.state != accountRetired {
		profile, err = json.Marshal(row.profile)
		if err != nil || len(profile) > maxAccountProfile {
			return false, accountstore.ErrIdentityMismatch
		}
	}
	var applied bool
	var insightCondition string
	if r.insightManagement != nil && row.version > 0 {
		if err := r.insightManagement.settle(ctx, r.insightManagement.accountSlot(row.id)); err != nil {
			return false, err
		}
		insightCondition = " AND insight_management_guard=null"
	}
	switch {
	case row.version == 0:
		query := `INSERT INTO ` + r.table + ` (account_id, canonical_login, account_kind, account_state, account_version,
			account_nonce, operation_id, profile, password_hash) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`
		applied, err = r.cas(ctx, query, row.id, row.canonical, row.kind, row.state, int64(1), row.nonce, operation, profile, row.hash)
	case credentials:
		query := `UPDATE ` + r.table + ` SET account_kind = ?, account_state = ?, account_version = ?, account_nonce = ?,
			operation_id = ?, profile = ?, password_hash = ? WHERE account_id = ? IF account_version = ? AND canonical_login = ?` + insightCondition
		applied, err = r.cas(ctx, query, row.kind, row.state, row.version+1, row.nonce, operation, profile, row.hash, row.id, row.version, row.canonical)
	default:
		query := `UPDATE ` + r.table + ` SET account_state = ?, account_version = ?, operation_id = ?, profile = ?
			WHERE account_id = ? IF account_version = ? AND account_nonce = ?` + insightCondition
		applied, err = r.cas(ctx, query, row.state, row.version+1, operation, profile, row.id, row.version, row.nonce)
	}
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	current, readErr := r.readAccount(proof, row.id, false)
	if readErr == nil && current.operation == operation && current.nonce == row.nonce && current.version == row.version+1 && current.state == row.state {
		return true, nil
	}
	return false, errAccountCommitUnknown
}
