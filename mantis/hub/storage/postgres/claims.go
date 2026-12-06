// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"mantis.local/mantis/hub/storage"
)

type taskStore struct {
	pool *pgxpool.Pool
}

var _ storage.TaskClaims = (*taskStore)(nil)

func (s *Schema) TaskClaims() storage.TaskClaims {
	return &taskStore{pool: s.pool}
}

const maxReapBatch = 64

// taskPointPredicate covers the complete primary key in order. The row bounds
// help PostgreSQL choose the task key before ANALYZE has sampled a bulk import.
const taskPointPredicate = `t.tenant_id=$1 AND t.project_id=$2 AND t.id=$3
	AND ROW(t.tenant_id,t.project_id,t.id) BETWEEN ROW($1,$2,$3) AND ROW($1,$2,$3)`

var identifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)
var errUnknownTaskCommit = errors.New("PostgreSQL task command commit outcome is unknown")

func claimFault(code, msg string) error { return &storage.TaskClaimError{Code: code, Message: msg} }

func credentialDigest(secret string) string { return fmt.Sprintf("%x", sha256.Sum256([]byte(secret))) }

func taskCommand(ctx context.Context, database transactionStarter, body func(pgx.Tx) error) error {
	return taskCommandWithIsolation(ctx, database, pgx.ReadCommitted, body)
}

func taskCommandWithIsolation(ctx context.Context, database transactionStarter, isolation pgx.TxIsoLevel, body func(pgx.Tx) error) error {
	for attempt := 0; ; attempt++ {
		err := taskTransaction(ctx, database, isolation, body)
		var pgErr *pgconn.PgError
		if attempt == 2 || !errors.As(err, &pgErr) || (pgErr.Code != "40001" && pgErr.Code != "40P01") {
			return err
		}
		timer := time.NewTimer(time.Duration(attempt+1) * 10 * time.Millisecond)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		}
	}
}

type transactionStarter interface {
	BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error)
}

func taskTransaction(ctx context.Context, database transactionStarter, isolation pgx.TxIsoLevel, body func(pgx.Tx) error) error {
	tx, err := database.BeginTx(ctx, pgx.TxOptions{IsoLevel: isolation})
	if err != nil {
		return err
	}
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = tx.Rollback(cleanupCtx)
	}()
	if err := body(tx); err != nil {
		var database *pgconn.PgError
		if errors.As(err, &database) && database.Code == "55000" {
			switch database.Message {
			case returnFrozenMessage, stagedTargetFrozenMessage:
				return claimFault("STORAGE_FROZEN", database.Message)
			}
		}
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		var pgErr *pgconn.PgError
		if (errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")) || errors.Is(err, pgx.ErrTxCommitRollback) {
			return err
		}
		return errUnknownTaskCommit
	}
	return nil
}

func (p *taskStore) Claim(ctx context.Context, cmd storage.TaskClaimCommand) (*storage.TaskLease, error) {
	return p.claimOn(ctx, p.pool, cmd)
}

func (p *taskStore) claimOn(ctx context.Context, writer transactionStarter, cmd storage.TaskClaimCommand) (*storage.TaskLease, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, cmd.Project, cmd.TaskID, storage.CredentialTaskClaim)
	if err := normalizeTaskClaim(&cmd); err != nil {
		return nil, err
	}
	var lease *storage.TaskLease
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		lease, err = claimInTx(ctx, tx, cmd)
		return err
	})
	if err != nil && (cmd.RequestID == "" || !errors.Is(err, errUnknownTaskCommit)) {
		return nil, err
	}
	return recoverTaskCommandReceipt(ctx, p.pool, cmd.RequestID, lease, err, func(tx pgx.Tx) (*storage.TaskLease, error) {
		digest := credentialDigest(cmd.Credential)
		agent, expires, err := lockClaimActor(ctx, tx, cmd.ProjectKey, digest)
		if err != nil {
			return nil, err
		}
		return claimWithReceipt(ctx, tx, cmd, agent, digest, expires, true)
	})
}

func keyedCommandError(requestID string, err error) error {
	if requestID != "" && errors.Is(err, errUnknownTaskCommit) {
		return claimFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return err
}

// taskReceiptResultError is a domain result established by a matching receipt.
type taskReceiptResultError struct{ error }

// recoverTaskCommandReceipt reads committed evidence in a new snapshot. No write is
// retried after an uncertain commit.
func recoverTaskCommandReceipt[T any](ctx context.Context, reader transactionStarter, id string, result T, err error,
	readback func(pgx.Tx) (T, error),
) (T, error) {
	if id == "" || !errors.Is(err, errUnknownTaskCommit) {
		return result, err
	}
	var zero T
	if ctx.Err() != nil {
		return zero, keyedCommandError(id, err)
	}
	var recovered T
	readErr := taskCommandWithIsolation(ctx, reader, pgx.RepeatableRead, func(tx pgx.Tx) error {
		var err error
		recovered, err = readback(tx)
		return err
	})
	if readErr == nil {
		return recovered, nil
	}
	var known taskReceiptResultError
	if errors.As(readErr, &known) {
		return zero, known.error
	}
	var fault *storage.TaskClaimError
	if errors.As(readErr, &fault) {
		switch fault.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT", "LEASE_LOST":
			return zero, readErr
		}
	}
	return zero, keyedCommandError(id, err)
}

func normalizeTaskClaim(cmd *storage.TaskClaimCommand) error {
	if !validProjectKey(cmd.ProjectKey) || (cmd.TaskID != "" && !identifier.MatchString(cmd.TaskID)) ||
		(cmd.RequestID != "" && !identifier.MatchString(cmd.RequestID)) ||
		(cmd.Change != "" && !identifier.MatchString(cmd.Change)) {
		return claimFault("VALIDATION", "Invalid project, task, change or request identifier.")
	}
	if len(cmd.Labels) > 32 {
		return claimFault("VALIDATION", "Invalid task label filter.")
	}
	for _, label := range cmd.Labels {
		if !identifier.MatchString(label) {
			return claimFault("VALIDATION", "Invalid task label filter.")
		}
	}
	cmd.Labels = append([]string{}, cmd.Labels...)
	slices.Sort(cmd.Labels)
	cmd.Labels = slices.Compact(cmd.Labels)
	if cmd.Credential == "" {
		return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return nil
}

func validProjectKey(key storage.ProjectKey) bool {
	return identifier.MatchString(key.Tenant) && identifier.MatchString(key.Project)
}

func claimInTx(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand) (*storage.TaskLease, error) {
	digest := credentialDigest(cmd.Credential)
	if cmd.RequestID == "" {
		agent, policy, now, err := lockAuthorizedTaskProject(ctx, tx, cmd.ProjectKey, digest)
		if err != nil {
			return nil, err
		}
		return selectClaim(ctx, tx, cmd, agent, policy, now)
	}
	agent, expires, err := lockClaimActor(ctx, tx, cmd.ProjectKey, digest)
	if err != nil {
		return nil, err
	}
	return claimWithReceipt(ctx, tx, cmd, agent, digest, expires, false)
}

func lockAuthorizedTaskProject(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, digest string) (string, string, time.Time, error) {
	agent, expires, err := lockClaimActor(ctx, tx, key, digest)
	if err != nil {
		return "", "", time.Time{}, err
	}
	policy, now, err := lockTaskProject(ctx, tx, key)
	if err == nil && !expires.After(now) {
		err = claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return agent, policy, now, err
}

// Commands that observe or change eligibility lock authorization rows before
// the project row. Dependency, lease and Runner writers share the project lock.
func lockClaimActor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, digest string) (string, time.Time, error) {
	var agent, project, channel, policy, scope string
	var expiry time.Time
	// The correlated grant read runs after the credential row is locked. Keep
	// the authorization fences in the same order without another client round trip.
	err := tx.QueryRow(ctx, `WITH credential(id,expires_at,channel,project_id,permission_policy) AS MATERIALIZED (`+lockAgentCredentialSQL+`
	) SELECT c.*,COALESCE((SELECT g.scope FROM mantis.project_grants g
		WHERE g.tenant_id=$1 AND g.project_id=$3 AND g.agent_id=c.id AND c.project_id=$3
			AND g.enabled AND NOT g.reviewer AND NOT g.is_owner FOR SHARE OF g),'')
	FROM credential c`, key.Tenant, digest, key.Project).Scan(&agent, &expiry, &channel, &project, &policy, &scope)
	if err := checkLockedAgentCredential(ctx, err, channel, policy, project, false); err != nil {
		return "", time.Time{}, err
	}
	if project != key.Project {
		return "", time.Time{}, claimFault("FORBIDDEN", "This credential is bound to another project.")
	}
	if scope != "write" && scope != "admin" {
		return "", time.Time{}, claimFault("FORBIDDEN", "Worker permission is required for this project.")
	}
	return agent, expiry, nil
}

const lockedAgentCredentialColumns = `a.id,t.expires_at,t.channel,COALESCE(t.project_id,a.home_project,''),t.permission_policy`

const lockedAgentCredentialSource = ` FROM mantis.agent_tokens t
		JOIN mantis.agents a ON a.tenant_id=t.tenant_id AND a.id=t.agent_id
		WHERE t.tenant_id=$1 AND t.token_hash=$2 AND t.revoked_at IS NULL AND a.disabled_at IS NULL
			AND t.expires_at>clock_timestamp()
		FOR SHARE OF t,a`

const lockAgentCredentialSQL = `SELECT ` + lockedAgentCredentialColumns + lockedAgentCredentialSource

func lockAgentCredential(ctx context.Context, tx pgx.Tx, tenant, digest string, authenticationOnly bool) (string, string, string, time.Time, error) {
	var agent, project, channel, policy string
	var expiry time.Time
	err := tx.QueryRow(ctx, lockAgentCredentialSQL, tenant, digest).Scan(&agent, &expiry, &channel, &project, &policy)
	if err := checkLockedAgentCredential(ctx, err, channel, policy, project, authenticationOnly); err != nil {
		return "", "", "", time.Time{}, err
	}
	return agent, project, policy, expiry, nil
}

func checkLockedAgentCredential(ctx context.Context, err error, channel, policy, project string, authenticationOnly bool) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if err != nil {
		return err
	}
	if !storage.AllowsCredentialChannel(ctx, channel) {
		return claimFault("FORBIDDEN", "This credential is not allowed on the requested channel.")
	}
	if !authenticationOnly && !storage.AllowsCredentialOperation(ctx, policy, project) {
		return claimFault("FORBIDDEN", "This credential is not allowed to perform the requested resource operation.")
	}
	return nil
}

const lockTaskProjectSQL = `WITH locked AS MATERIALIZED (
		SELECT deps_unblock_on FROM mantis.projects WHERE tenant_id=$1 AND id=$2 FOR NO KEY UPDATE
	) SELECT deps_unblock_on,clock_timestamp() FROM locked`

func lockTaskProject(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) (string, time.Time, error) {
	return scanLockedTaskProject(tx.QueryRow(ctx, lockTaskProjectSQL, key.Tenant, key.Project))
}

func scanLockedTaskProject(row pgx.Row) (string, time.Time, error) {
	var policy string
	var now time.Time
	err := row.Scan(&policy, &now)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", time.Time{}, claimFault("NOT_FOUND", "Project not found.")
	}
	return policy, now.UTC(), err
}

const noOccupation = `NOT EXISTS (
	SELECT 1 FROM mantis.task_dispatch_occupancy o
	WHERE o.tenant_id=t.tenant_id AND o.project_id=t.project_id AND o.task_id=t.id AND o.attempt=t.attempt)`

const depsUnmet = `EXISTS (
	SELECT 1 FROM mantis.task_dependencies d JOIN mantis.tasks dep
		ON dep.tenant_id=d.tenant_id AND dep.project_id=d.project_id AND dep.id=d.prerequisite_id
	WHERE d.tenant_id=t.tenant_id AND d.project_id=t.project_id AND d.task_id=t.id AND d.enabled
		AND NOT (dep.status='done' OR ($4='review' AND dep.status='review')))`

func selectClaim(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, agent, policy string, now time.Time) (*storage.TaskLease, error) {
	const eligibility = ` AND t.status='todo' AND NOT t.human_only
		AND ($5='' OR t.change_key=$5) AND t.labels @> $6::text[]
		AND ` + noOccupation + ` AND NOT ` + depsUnmet + `
		AND (t.preferred_agent_id IS NULL OR t.preferred_agent_id=$7 OR t.preferred_until<=$8 OR NOT EXISTS (
			SELECT 1 FROM mantis.agents a JOIN mantis.agent_tokens token
				ON token.tenant_id=a.tenant_id AND token.agent_id=a.id
			JOIN mantis.project_grants g ON g.tenant_id=a.tenant_id AND g.agent_id=a.id AND g.project_id=t.project_id
			WHERE a.tenant_id=t.tenant_id AND a.id=t.preferred_agent_id AND a.disabled_at IS NULL
				AND COALESCE(token.project_id,a.home_project)=t.project_id AND g.enabled
				AND (token.permission_policy='' OR NULLIF(token.permission_policy,'')::jsonb @> jsonb_build_array(
					jsonb_build_object('resource','task','resource_id',t.id,'action','claim')))
				AND token.revoked_at IS NULL AND token.expires_at>$8 AND g.scope IN ('write','admin') AND NOT g.reviewer))`
	const selectTask = `SELECT t.id FROM mantis.tasks t WHERE `
	query := selectTask + taskPointPredicate + eligibility + " FOR UPDATE OF t"
	if cmd.TaskID == "" {
		if _, err := reapLeases(ctx, tx, cmd.ProjectKey, "", now, maxReapBatch); err != nil {
			return nil, err
		}
		query = selectTask + `t.tenant_id=$1 AND t.project_id=$2 AND $3::text=''` + eligibility + `
			ORDER BY CASE WHEN t.preferred_agent_id=$7 AND t.preferred_until>$8 THEN 0 ELSE 1 END,
				t.priority DESC,(t.attempt>0) DESC,t.position,t.id LIMIT 1 FOR UPDATE OF t SKIP LOCKED`
	}
	var id string
	find := func() error {
		return tx.QueryRow(ctx, query, cmd.Tenant, cmd.Project, cmd.TaskID, policy, cmd.Change, cmd.Labels, agent, now).Scan(&id)
	}
	err := find()
	if err == nil {
		return issueLease(ctx, tx, cmd.ProjectKey, id, agent, now)
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if cmd.TaskID == "" {
		return nil, nil
	}
	// A locked eligible point task is already todo. Only an unavailable point
	// task needs an expiration check and can become eligible because of reaping.
	released, err := reapLeases(ctx, tx, cmd.ProjectKey, cmd.TaskID, now, 1)
	if err != nil {
		return nil, err
	}
	if released == 0 {
		return nil, explainUnavailableTask(ctx, tx, cmd, policy)
	}
	if err := find(); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, explainUnavailableTask(ctx, tx, cmd, policy)
		}
		return nil, err
	}
	return issueLease(ctx, tx, cmd.ProjectKey, id, agent, now)
}

func explainUnavailableTask(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, policy string) error {
	var status string
	var unmet bool
	err := tx.QueryRow(ctx, `SELECT t.status,`+depsUnmet+` FROM mantis.tasks t WHERE `+taskPointPredicate,
		cmd.Tenant, cmd.Project, cmd.TaskID, policy).Scan(&status, &unmet)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("NOT_FOUND", "Task not found.")
	}
	if err != nil {
		return err
	}
	if status == "todo" && unmet {
		return claimFault("DEPS_UNMET", "Task prerequisites are not satisfied.")
	}
	return claimFault("NOT_CLAIMABLE", "The task is unavailable for this Agent.")
}

func generateTaskToken(prefix string) string {
	var random [32]byte
	_, _ = rand.Read(random[:])
	return fmt.Sprintf("%s%x", prefix, random)
}

// issueLease pipelines writes after the candidate has been locked and validated.
func issueLease(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, id, agent string, now time.Time) (*storage.TaskLease, error) {
	token := generateTaskToken("claim_")
	lease := &storage.TaskLease{TaskID: id, AgentID: agent, Token: token}
	var batch pgx.Batch
	batch.Queue(`UPDATE mantis.tasks t SET status='doing',attempt=attempt+1,version=version+1,
		lease_generation=lease_generation+1,holder_id=$4,claim_digest=$5,lease_until=$6,
		preferred_agent_id=NULL,preferred_until=NULL WHERE `+taskPointPredicate+`
		AND status='todo' RETURNING attempt,version,lease_generation,lease_until`,
		key.Tenant, key.Project, id, agent, credentialDigest(token), now.Add(storage.DefaultTaskLease)).QueryRow(func(row pgx.Row) error {
		return row.Scan(&lease.Attempt, &lease.Version, &lease.LeaseGeneration, &lease.LeaseUntil)
	})
	batch.Queue(appendTaskEventSQL, key.Tenant, key.Project, id, agent, "task_claimed", "doing", now)
	batch.Queue(updateAgentPresenceSQL, key.Tenant, agent, now, "", "")
	batch.Queue(readTaskCheckpointSQL, key.Tenant, key.Project, id).QueryRow(func(row pgx.Row) error {
		var err error
		lease.Checkpoint, err = scanTaskCheckpoint(row)
		return err
	})
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return nil, err
	}
	lease.LeaseUntil = lease.LeaseUntil.UTC()
	return lease, nil
}

// advanceTaskEventCursorSQL allocates a committed cursor inside the project transaction.
const advanceTaskEventCursorSQL = `advanced AS (
	UPDATE mantis.projects SET event_cursor=event_cursor+1 WHERE tenant_id=$1 AND id=$2 RETURNING event_cursor
)`

// insertTaskEventSQL consumes the cursor allocated by the advanced CTE.
const insertTaskEventSQL = `INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind,status,created_at)
	SELECT $1,$2,event_cursor,NULLIF($3,''),$4,$5,$6,$7 FROM advanced RETURNING cursor`

const appendTaskEventSQL = `WITH ` + advanceTaskEventCursorSQL + ` ` + insertTaskEventSQL

func appendTaskEvent(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, task, actor, kind, status string, now time.Time) (int64, error) {
	var cursor int64
	err := tx.QueryRow(ctx, appendTaskEventSQL,
		key.Tenant, key.Project, task, actor, kind, status, now).Scan(&cursor)
	return cursor, err
}
