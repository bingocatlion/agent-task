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
	return retryTaskTransaction(ctx, func() error { return taskTransaction(ctx, database, isolation, body) })
}

func retryTaskTransaction(ctx context.Context, run func() error) error {
	for attempt := 0; ; attempt++ {
		err := run()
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
		return taskStatementError(err)
	}
	return taskCommitError(tx.Commit(ctx))
}

func taskStatementError(err error) error {
	var database *pgconn.PgError
	if errors.As(err, &database) && database.Code == "55000" {
		switch database.Message {
		case returnFrozenMessage, stagedTargetFrozenMessage:
			return claimFault("STORAGE_FROZEN", database.Message)
		}
	}
	return err
}

func taskCommitError(err error) error {
	var pgErr *pgconn.PgError
	if err == nil || (errors.As(err, &pgErr) && (pgErr.Code == "40001" || pgErr.Code == "40P01")) ||
		errors.Is(err, pgx.ErrTxCommitRollback) {
		return err
	}
	return errUnknownTaskCommit
}

func (p *taskStore) Claim(ctx context.Context, cmd storage.TaskClaimCommand) (*storage.TaskLease, error) {
	return p.claimOn(ctx, cmd, nil)
}

func (p *taskStore) claimOn(ctx context.Context, cmd storage.TaskClaimCommand, wrapTx func(pgx.Tx) pgx.Tx) (*storage.TaskLease, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, cmd.Project, cmd.TaskID, storage.CredentialTaskClaim)
	if err := normalizeTaskClaim(&cmd); err != nil {
		return nil, err
	}
	var lease *storage.TaskLease
	err := retryTaskTransaction(ctx, func() error {
		var err error
		if cmd.RequestID != "" {
			lease, err = p.runKeyedClaim(ctx, cmd, wrapTx)
		} else {
			lease, err = taskReceiptTransaction(ctx, p.pool, wrapTx, func(tx pgx.Tx, _ *pgx.Batch) (*storage.TaskLease, error) {
				digest := credentialDigest(cmd.Credential)
				agent, policy, now, err := lockAuthorizedTaskProject(ctx, tx, cmd.ProjectKey, digest)
				if err != nil {
					return nil, err
				}
				return selectClaim(ctx, tx, cmd, agent, policy, now)
			})
		}
		return err
	})
	readReceipt := func(tx pgx.Tx) (*storage.TaskLease, error) {
		return recoverClaimReceipt(ctx, tx, cmd)
	}
	var frozen *storage.TaskClaimError
	if cmd.RequestID != "" && cmd.TaskID != "" && errors.As(err, &frozen) && frozen.Code == "STORAGE_FROZEN" {
		// The statement-level fence also rejects an update with no candidate.
		// Recheck the receipt without issuing SQL that could change a lease.
		readErr := taskCommandWithIsolation(ctx, p.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
			var err error
			lease, err = readReceipt(tx)
			return err
		})
		if errors.Is(readErr, errUnknownTaskCommit) {
			return nil, err
		}
		return lease, readErr
	}
	if err != nil && (cmd.RequestID == "" || !errors.Is(err, errUnknownTaskCommit)) {
		return nil, err
	}
	return recoverTaskCommandReceipt(ctx, p.pool, cmd.RequestID, lease, err, readReceipt)
}

func keyedCommandError(requestID string, err error) error {
	if requestID != "" && errors.Is(err, errUnknownTaskCommit) {
		return claimFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return err
}

// taskReceiptResultError is a domain result established by a matching receipt.
type taskReceiptResultError struct{ error }

// recoverTaskCommandReceipt returns a result only after a confirmed commit.
// An uncertain commit can be reconciled by reading the original receipt in a
// new snapshot. The attempted write is never repeated here.
func recoverTaskCommandReceipt[T any](ctx context.Context, reader transactionStarter, id string, result T, err error,
	readback func(pgx.Tx) (T, error),
) (T, error) {
	if err == nil {
		return result, nil
	}
	var zero T
	if id == "" || !errors.Is(err, errUnknownTaskCommit) {
		return zero, err
	}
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
	if rejected := taskReceiptReadError(readErr); rejected != nil {
		return zero, rejected
	}
	return zero, keyedCommandError(id, err)
}

func taskReceiptReadError(err error) error {
	var known taskReceiptResultError
	if errors.As(err, &known) {
		return known.error
	}
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) {
		switch fault.Code {
		case "UNAUTHORIZED", "FORBIDDEN", "CONFLICT", "LEASE_LOST":
			return err
		}
	}
	return nil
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

// A receipt read checks the active credential against the database clock after
// locking authorization rows. It does not acquire the project's writer lock.
func taskReadbackTime(ctx context.Context, tx pgx.Tx, expiry time.Time) (time.Time, error) {
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now)
	if err == nil && !expiry.After(now) {
		err = claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return now, err
}

// Commands that observe or change eligibility lock authorization rows before
// the project row. Dependency, lease and Runner writers share the project lock.
func lockClaimActor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, digest string) (string, time.Time, error) {
	agent, expiry, _, err := lockClaimActorPolicy(ctx, tx, key, digest)
	return agent, expiry, err
}

func lockClaimActorPolicy(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, digest string) (string, time.Time, string, error) {
	// The correlated grant read runs after the credential row is locked. Keep
	// the authorization fences in the same order without another client round trip.
	return scanClaimActor(ctx, key.Project, tx.QueryRow(ctx, claimActorSQL, key.Tenant, digest, key.Project))
}

const claimActorSQL = `WITH credential(id,expires_at,channel,project_id,permission_policy) AS MATERIALIZED (` + lockAgentCredentialSQL + `
	) SELECT c.*,COALESCE((SELECT g.scope FROM mantis.project_grants g
		WHERE g.tenant_id=$1 AND g.project_id=$3 AND g.agent_id=c.id AND c.project_id=$3
			AND g.enabled AND NOT g.reviewer AND NOT g.is_owner FOR SHARE OF g),'')
	FROM credential c`

func scanClaimActor(ctx context.Context, expectedProject string, row pgx.Row, extra ...any) (string, time.Time, string, error) {
	var agent, project, channel, policy, scope string
	var expiry time.Time
	err := row.Scan(append([]any{&agent, &expiry, &channel, &project, &policy, &scope}, extra...)...)
	if err := checkLockedAgentCredential(ctx, err, channel, policy, project, false); err != nil {
		return "", time.Time{}, "", err
	}
	if project != expectedProject {
		return "", time.Time{}, "", claimFault("FORBIDDEN", "This credential is bound to another project.")
	}
	if scope != "write" && scope != "admin" {
		return "", time.Time{}, "", claimFault("FORBIDDEN", "Worker permission is required for this project.")
	}
	return agent, expiry, policy, nil
}

// Materialize the direct token lock first. Managed token authority then
// locks the project grant and exact sponsor before a command can mutate.
const lockedAgentCredentialPrefix = `WITH direct_credential AS MATERIALIZED (
	SELECT a.id,a.name,t.tenant_id,t.agent_id,t.token_id,t.expires_at,t.channel,
		COALESCE(t.project_id,a.home_project,'') AS project_id,t.permission_policy
	FROM mantis.agent_tokens t JOIN mantis.agents a ON (a.tenant_id,a.id)=(t.tenant_id,t.agent_id)
	WHERE t.tenant_id=$1 AND t.token_hash=`

const lockedAgentCredentialSuffix = ` AND t.revoked_at IS NULL AND a.disabled_at IS NULL
		AND t.expires_at>clock_timestamp() FOR SHARE OF t,a
), live_credential AS MATERIALIZED (
	SELECT c.id,` + managedConsoleDeadlineSQL + ` AS expires_at,c.channel,c.project_id,c.permission_policy,c.name,c.token_id
	FROM direct_credential c` + managedConsoleCredentialLockJoins + `
)`

const lockedAgentCredentialCTEs = lockedAgentCredentialPrefix + `$2` + lockedAgentCredentialSuffix

const lockedAgentCredentialColumns = `id,expires_at,channel,project_id,permission_policy`

const lockAgentCredentialSQL = lockedAgentCredentialCTEs + `
	SELECT ` + lockedAgentCredentialColumns + ` FROM live_credential WHERE expires_at>clock_timestamp()`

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

const claimDependencyPredicate = `EXISTS (
	SELECT 1 FROM mantis.task_dependencies d JOIN mantis.tasks dep
		ON dep.tenant_id=d.tenant_id AND dep.project_id=d.project_id AND dep.id=d.prerequisite_id
	WHERE d.tenant_id=t.tenant_id AND d.project_id=t.project_id AND d.task_id=t.id AND d.enabled
		AND NOT (dep.status='done' OR (`

const claimDependencyStatus = `='review' AND dep.status='review')))`
const depsUnmet = claimDependencyPredicate + `$4` + claimDependencyStatus

const claimEligibilitySQL = ` AND t.status='todo' AND NOT t.human_only
	AND ($5='' OR t.change_key=$5) AND t.labels @> $6::text[]
	AND ` + noOccupation + ` AND NOT ` + claimDependencyPredicate + `w.policy` + claimDependencyStatus + `
	AND (t.preferred_agent_id IS NULL OR t.preferred_agent_id=$7 OR t.preferred_until<=w.at OR NOT EXISTS (
		SELECT 1 FROM mantis.agents a JOIN mantis.agent_tokens c
			ON c.tenant_id=a.tenant_id AND c.agent_id=a.id
		JOIN mantis.project_grants g ON g.tenant_id=a.tenant_id AND g.agent_id=a.id AND g.project_id=t.project_id` +
	managedConsoleCredentialReadJoins + `
		WHERE a.tenant_id=t.tenant_id AND a.id=t.preferred_agent_id AND a.disabled_at IS NULL
			AND COALESCE(c.project_id,a.home_project)=t.project_id AND g.enabled
			AND (c.permission_policy='' OR NULLIF(c.permission_policy,'')::jsonb @> jsonb_build_array(
				jsonb_build_object('resource','task','resource_id',t.id,'action','claim')))
			AND c.revoked_at IS NULL AND ` + managedConsoleSubjectDeadlineSQL + `>w.at
			AND g.scope IN ('write','admin') AND NOT g.reviewer))`

const claimCandidateSQL = `SELECT t.id FROM mantis.tasks t CROSS JOIN claim_window w WHERE `
const pointClaimCandidateSQL = claimCandidateSQL + taskPointPredicate + claimEligibilitySQL + ` FOR UPDATE OF t`

func selectClaim(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, agent, policy string, now time.Time) (*storage.TaskLease, error) {
	if cmd.TaskID == "" {
		if _, err := reapLeases(ctx, tx, cmd.ProjectKey, "", now, maxReapBatch, ""); err != nil {
			return nil, err
		}
		query := claimCandidateSQL + `t.tenant_id=$1 AND t.project_id=$2 AND $3::text=''` + claimEligibilitySQL + `
			ORDER BY CASE WHEN t.preferred_agent_id=$7 AND t.preferred_until>w.at THEN 0 ELSE 1 END,
				t.priority DESC,(t.attempt>0) DESC,t.position,t.id LIMIT 1 FOR UPDATE OF t SKIP LOCKED`
		lease, err := issueLease(ctx, tx, cmd, query, agent, policy, now)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return lease, err
	}
	lease, err := issueLease(ctx, tx, cmd, pointClaimCandidateSQL, agent, policy, now)
	if !errors.Is(err, pgx.ErrNoRows) {
		return lease, err
	}
	return reapAndClaimPointTask(ctx, tx, cmd, agent, policy, now)
}

func reapAndClaimPointTask(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, agent, policy string, now time.Time) (*storage.TaskLease, error) {
	// A locked eligible point task is already todo. Only an unavailable point
	// task needs an expiration check and can become eligible because of reaping.
	released, err := reapLeases(ctx, tx, cmd.ProjectKey, cmd.TaskID, now, 1, "")
	if err != nil {
		return nil, err
	}
	if released == 0 {
		return nil, explainUnavailableTask(ctx, tx, cmd, policy)
	}
	lease, err := issueLease(ctx, tx, cmd, pointClaimCandidateSQL, agent, policy, now)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, explainUnavailableTask(ctx, tx, cmd, policy)
	}
	return lease, err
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

// All writes depend on an issued row. An empty candidate produces no event
// or presence update. The caller holds the project lock before this statement.
const issueClaimUpdateSQL = `issued AS (
	UPDATE mantis.tasks t SET status='doing',attempt=attempt+1,version=version+1,
		lease_generation=lease_generation+1,holder_id=$7,claim_digest=$9,lease_until=w.deadline,
		preferred_agent_id=NULL,preferred_until=NULL
	FROM candidate CROSS JOIN claim_window w
	WHERE `

const issueClaimEffectsSQL = ` AND t.status='todo'
	RETURNING t.id,t.holder_id,t.attempt,t.version,t.lease_generation,t.lease_until,w.at
), advanced AS (
	UPDATE mantis.projects SET event_cursor=event_cursor+1
	WHERE tenant_id=$1 AND id=$2 AND EXISTS (SELECT 1 FROM issued) RETURNING event_cursor
), event AS (
	INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind,status,created_at)
	SELECT $1,$2,event_cursor,issued.id,$7,'task_claimed','doing',issued.at FROM advanced CROSS JOIN issued
), presence AS (
	INSERT INTO mantis.agent_presence AS p(tenant_id,agent_id,last_heartbeat_at,machine,model)
	SELECT $1,$7,issued.at,'','' FROM issued ` + updateAgentPresenceConflictSQL + `
)`

const issueClaimSQL = issueClaimUpdateSQL + `(t.tenant_id,t.project_id,t.id)=($1,$2,candidate.id)` + issueClaimEffectsSQL

// Keep the complete point key on the UPDATE itself. PostgreSQL can otherwise
// scan every task in the project before joining the materialized candidate.
const issuePointClaimSQL = issueClaimUpdateSQL + taskPointPredicate + ` AND t.id=candidate.id` + issueClaimEffectsSQL

const claimCheckpointJoinSQL = ` LEFT JOIN mantis.task_checkpoints c
	ON (c.tenant_id,c.project_id,c.task_id)=($1,$2,issued.id)`

const pointClaimCheckpointJoinSQL = ` LEFT JOIN mantis.task_checkpoints c
	ON issued.id IS NOT NULL AND (c.tenant_id,c.project_id,c.task_id)=($1,$2,$3)`

func issueLease(ctx context.Context, tx pgx.Tx, cmd storage.TaskClaimCommand, candidate, agent, policy string, now time.Time) (*storage.TaskLease, error) {
	token := generateTaskToken("claim_")
	issue, checkpoint := issueClaimSQL, claimCheckpointJoinSQL
	if cmd.TaskID != "" {
		issue, checkpoint = issuePointClaimSQL, pointClaimCheckpointJoinSQL
	}
	query := `WITH claim_window AS MATERIALIZED (
		SELECT $4::text AS policy,$8::timestamptz AS at,$10::timestamptz AS deadline
	), candidate AS MATERIALIZED (` + candidate + `), ` + issue + `
	SELECT issued.id,issued.holder_id,issued.attempt,issued.version,issued.lease_generation,issued.lease_until,
		c.author_id,c.saved_at,c.payload FROM issued` + checkpoint
	var id string
	row := tx.QueryRow(ctx, query, cmd.Tenant, cmd.Project, cmd.TaskID, policy, cmd.Change, cmd.Labels, agent, now,
		credentialDigest(token), now.Add(storage.DefaultTaskLease))
	lease, err := scanIssuedLease(row, "", token, &id)
	if err != nil {
		return nil, err
	}
	lease.TaskID = id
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
