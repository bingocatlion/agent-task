// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"github.com/gocql/gocql"
)

const (
	runnerRegistryTable   = "mantis_execution_runners"
	runnerSessionTable    = "mantis_execution_runner_sessions"
	runnerByScopeTable    = "mantis_execution_runners_by_scope"
	runnerRegistryActive  = "active"
	runnerRegistryRevoked = "revoked"
	runnerRegistryTimeout = 12 * time.Second
)

var (
	_                      runnerstore.Registry        = (*RunnersRepo)(nil)
	_                      runnerstore.SessionControls = (*RunnersRepo)(nil)
	ErrRunnerCommitUnknown                             = errors.New("ScyllaDB execution Runner command could not be confirmed")
)

// RunnerQueueRevoker checks queued work after the registry tombstone is
// durable. Existing accepted Runner task leases have their own authority.
type RunnerQueueRevoker interface {
	ReconcileRevokedRunner(ctx context.Context, id string) error
}

// RunnersRepo owns Runner identity, session rotations and project grants.
// Candidate indexes never substitute for the authoritative Runner row.
type RunnersRepo struct {
	session      *gocql.Session
	registry     string
	sessions     string
	scopes       string
	accounts     *AccountsRepo
	projects     *ProjectsRepo
	queueMu      sync.RWMutex
	queueRevoker RunnerQueueRevoker
	workerClaims workerClaimAuthority
	fenceReads   closedReadCohort[string, runnerRow]
}

func OpenRunnersRepo(ctx context.Context, session *gocql.Session, keyspace string, accounts *AccountsRepo, projects *ProjectsRepo) (*RunnersRepo, error) {
	if accounts == nil || projects == nil || accounts.session != session || projects.session != session || accounts.table != qualifiedTable(keyspace, accountsTable) || projects.projects != qualifiedTable(keyspace, projectTable) {
		return nil, errors.New("ScyllaDB Runner registry requires execution accounts and projects in the same keyspace")
	}
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if audit.Version != audit.TargetVersion {
		return nil, errors.New("ScyllaDB execution Runner catalog requires explicit upgrade")
	}
	return &RunnersRepo{session: session, registry: qualifiedTable(keyspace, runnerRegistryTable), sessions: qualifiedTable(keyspace, runnerSessionTable),
		scopes: qualifiedTable(keyspace, runnerByScopeTable), accounts: accounts, projects: projects,
		workerClaims: newWorkerClaimAuthority(session, keyspace, audit.Version),
		fenceReads:   closedReadCohort[string, runnerRow]{serializePerKey: true}}, nil
}

func (r *RunnersRepo) SetRunnerQueueRevoker(revoker RunnerQueueRevoker) {
	r.queueMu.Lock()
	defer r.queueMu.Unlock()
	r.queueRevoker = revoker
}

type runnerRow struct {
	id, state, status                                                    string
	ownerID, version                                                     int64
	operation                                                            gocql.UUID
	hash                                                                 string
	sessionGeneration, expiresMS, seenMS, createdMS, updatedMS, serverMS int64
	cleanupPending                                                       bool
	profile                                                              domain.Runner
	shares                                                               []string
	workerClaim, rawProfile, rawShares                                   []byte
}

func (row runnerRow) runner() domain.Runner {
	out := row.profile
	out.ID, out.OwnerUserID, out.Status = row.id, row.ownerID, row.status
	out.CreatedAt, out.UpdatedAt = time.UnixMilli(row.createdMS).UTC(), time.UnixMilli(row.updatedMS).UTC()
	out.SharedProjectIDs = row.shares
	out.LastSeenAt = runnerTimePointer(row.seenMS)
	out.SessionTokenHash, out.SessionExpiresAt = row.hash, runnerTimePointer(row.expiresMS)
	return out
}

func runnerTimePointer(ms int64) *time.Time {
	if ms == 0 {
		return nil
	}
	at := time.UnixMilli(ms).UTC()
	return &at
}

func runnerMilliseconds(at *time.Time) int64 {
	if at == nil || at.IsZero() {
		return 0
	}
	return at.UnixMilli()
}

func validRunnerID(id string) bool { return validProjectID(id) }

func runnerDigest(hash string) (string, bool) {
	hash = strings.ToLower(strings.TrimSpace(hash))
	if len(hash) != sha256.Size*2 {
		return "", false
	}
	var decoded [sha256.Size]byte
	_, err := hex.Decode(decoded[:], []byte(hash))
	return hash, err == nil
}

func (r *RunnersRepo) readRunner(ctx context.Context, id string, profile bool) (runnerRow, error) {
	return r.readRunnerRecord(ctx, id, profile, false)
}

// readRunnerFence shares the same scalar LOCAL_SERIAL projection between
// overlapping session checks and closing Worker checks. Late callers read
// again, including after a rotation or revocation.
func (r *RunnersRepo) readRunnerFence(ctx context.Context, id string) (runnerRow, error) {
	return r.fenceReads.Do(ctx, id, func(ctx context.Context, id string) (runnerRow, error) {
		return r.readRunner(ctx, id, false)
	})
}

func (r *RunnersRepo) readRunnerForChange(ctx context.Context, id string, profile bool) (runnerRow, error) {
	return r.readRunnerRecord(ctx, id, profile, r.workerClaims.enabled)
}

func (r *RunnersRepo) readRunnerRecord(ctx context.Context, id string, profile, guard bool) (runnerRow, error) {
	return r.readRunnerRecordTimed(ctx, id, profile, guard, nil)
}

func (r *RunnersRepo) readRunnerRecordTimed(ctx context.Context, id string, profile, guard bool, cqlElapsed *time.Duration) (runnerRow, error) {
	if !validRunnerID(id) {
		return runnerRow{}, runnerstore.ErrNotFound
	}
	var row runnerRow
	fields := `runner_id, owner_user_id, runner_state, runner_status, row_version, operation_id, session_hash, session_generation,
		session_expires_ms, last_seen_ms, created_ms, updated_ms, cleanup_pending, toUnixTimestamp(now())`
	dest := []any{&row.id, &row.ownerID, &row.state, &row.status, &row.version, &row.operation, &row.hash, &row.sessionGeneration,
		&row.expiresMS, &row.seenMS, &row.createdMS, &row.updatedMS, &row.cleanupPending, &row.serverMS}
	if profile {
		fields += ", profile, shares"
		dest = append(dest, &row.rawProfile, &row.rawShares)
	}
	if guard {
		fields += ", worker_claim_guard"
		dest = append(dest, &row.workerClaim)
	}
	stmt := "SELECT " + fields + " FROM " + r.registry + " WHERE runner_id = ?"
	query := r.session.QueryWithContext(ctx, stmt, id).Consistency(gocql.LocalSerial)
	var started time.Time
	if cqlElapsed != nil {
		started = time.Now()
	}
	err := query.Scan(dest...)
	if cqlElapsed != nil {
		*cqlElapsed = time.Since(started)
	}
	if errors.Is(err, gocql.ErrNotFound) {
		return runnerRow{}, runnerstore.ErrNotFound
	}
	if err != nil {
		return runnerRow{}, catalogFailure(ctx, "could not read ScyllaDB execution Runner authority")
	}
	if row.id != id || row.ownerID < 0 || row.version <= 0 || row.operation == (gocql.UUID{}) || row.serverMS <= 0 ||
		row.createdMS <= 0 || row.updatedMS <= 0 || row.seenMS < 0 || row.sessionGeneration < 0 || row.expiresMS < 0 ||
		(row.status != domain.RunnerStatusOnline && row.status != domain.RunnerStatusOffline) {
		return runnerRow{}, errors.New("invalid ScyllaDB execution Runner authority")
	}
	switch row.state {
	case runnerRegistryActive:
		digest, valid := runnerDigest(row.hash)
		if row.cleanupPending || row.hash != "" && (!valid || digest != row.hash || row.sessionGeneration == 0) || row.hash == "" && (row.expiresMS != 0 || row.sessionGeneration != 0) {
			return runnerRow{}, errors.New("invalid ScyllaDB execution Runner session authority")
		}
	case runnerRegistryRevoked:
		if row.hash != "" || row.expiresMS != 0 || row.status != domain.RunnerStatusOffline {
			return runnerRow{}, errors.New("invalid ScyllaDB execution Runner tombstone")
		}
	default:
		return runnerRow{}, errors.New("invalid ScyllaDB execution Runner lifecycle state")
	}
	if profile && row.state == runnerRegistryActive {
		if json.Unmarshal(row.rawProfile, &row.profile) != nil || row.profile.ID != row.id || row.profile.OwnerUserID != row.ownerID || row.profile.MaxConcurrency < 1 || row.profile.RunLimit < 0 ||
			json.Unmarshal(row.rawShares, &row.shares) != nil || row.shares == nil || !slices.IsSorted(row.shares) {
			return runnerRow{}, errors.New("invalid ScyllaDB execution Runner profile or shared project grants")
		}
		for i, project := range row.shares {
			if row.ownerID <= 0 || !validProjectID(project) || i > 0 && row.shares[i-1] == project {
				return runnerRow{}, errors.New("invalid ScyllaDB execution Runner shared project grant")
			}
		}
	}
	return row, nil
}

func (r *RunnersRepo) Runner(id string) (domain.Runner, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	row, err := r.readRunner(ctx, strings.TrimSpace(id), true)
	if err != nil || row.state != runnerRegistryActive {
		return domain.Runner{}, false
	}
	return row.runner(), true
}

func (r *RunnersRepo) RunnerQueueState(ctx context.Context, id string) (bool, error) {
	row, err := r.readRunner(ctx, id, false)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return false, nil
	}
	return row.state == runnerRegistryActive, err
}

func (row runnerRow) authorizedSession(hash string) bool {
	return row.state == runnerRegistryActive && hash != "" && row.hash == hash && (row.expiresMS == 0 || row.expiresMS > row.serverMS)
}

func (r *RunnersRepo) RunnerSessionByHash(hash string) (domain.Runner, bool) {
	hash, valid := runnerDigest(hash)
	if !valid {
		return domain.Runner{}, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), runnerRegistryTimeout)
	defer cancel()
	id, generation, err := r.readSessionCandidate(ctx, hash)
	if err != nil {
		return domain.Runner{}, false
	}
	row, err := r.readRunner(ctx, id, true)
	if err != nil || !row.authorizedSession(hash) || row.sessionGeneration != generation {
		return domain.Runner{}, false
	}
	if live, err := r.runnerOwnerActive(ctx, row.ownerID); err != nil || !live {
		return domain.Runner{}, false
	}
	return row.runner(), true
}

func (r *RunnersRepo) CheckRunnerSession(ctx context.Context, id, hash string) (bool, error) {
	canonical, valid := runnerDigest(hash)
	if !valid {
		return false, nil
	}
	row, err := r.readRunnerFence(ctx, id)
	if errors.Is(err, runnerstore.ErrNotFound) {
		return false, nil
	}
	if err != nil || !row.authorizedSession(canonical) {
		return false, err
	}
	return r.runnerOwnerActive(ctx, row.ownerID)
}

func (r *RunnersRepo) runnerOwnerActive(ctx context.Context, id int64) (bool, error) {
	if id == 0 {
		return true, nil // server-owned platform machine
	}
	identity, err := r.accounts.readAccountIdentityCohort(ctx, id)
	if errors.Is(err, gocql.ErrNotFound) {
		return false, nil
	}
	return identity.active, err
}

func (r *RunnersRepo) readSessionCandidate(ctx context.Context, hash string) (string, int64, error) {
	var id string
	var generation int64
	query := "SELECT runner_id, session_generation FROM " + r.sessions + " WHERE session_hash = ?"
	err := r.session.QueryWithContext(ctx, query, hash).Consistency(gocql.LocalSerial).Scan(&id, &generation)
	if err != nil {
		return "", 0, err
	}
	if !validRunnerID(id) || generation <= 0 {
		return "", 0, errors.New("invalid ScyllaDB execution Runner session candidate")
	}
	return id, generation, nil
}
