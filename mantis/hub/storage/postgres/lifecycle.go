// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var _ storage.TaskLeases = (*taskStore)(nil)

func (s *Schema) TaskLeases() storage.TaskLeases {
	return &taskStore{pool: s.pool}
}

func validateTaskAccess(in storage.TaskAccess) error {
	if !validProjectKey(in.ProjectKey) || !identifier.MatchString(in.TaskID) {
		return claimFault("VALIDATION", "A valid project and task identifier are required.")
	}
	if in.Credential == "" {
		return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return nil
}

func validateActiveTask(in storage.ActiveTaskLease) error {
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return err
	}
	if in.ClaimToken == "" || in.LeaseGeneration < 0 {
		return claimFault("VALIDATION", "A claim credential and valid lease generation are required.")
	}
	return nil
}

const activeLeasePredicate = taskPointPredicate + `
	AND status='doing' AND holder_id=$4 AND claim_digest=$5 AND ($6=0 OR lease_generation=$6)`
const readActiveLeaseSQL = `SELECT EXISTS(SELECT 1 FROM mantis.tasks t WHERE ` + activeLeasePredicate + ` AND lease_until>$7)`

func requireActiveTask(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, id, agent, token string, generation int64, now time.Time) error {
	var valid bool
	err := tx.QueryRow(ctx, readActiveLeaseSQL,
		key.Tenant, key.Project, id, agent, credentialDigest(token), generation, now).Scan(&valid)
	if err != nil {
		return err
	}
	return checkActiveLease(valid)
}

func checkActiveLease(valid bool) error {
	if !valid {
		return claimFault("LEASE_LOST", "This Agent no longer holds a valid lease.")
	}
	return nil
}

func queueProjectRowLock(batch *pgx.Batch, key storage.ProjectKey) {
	batch.Queue(`SELECT id FROM mantis.projects WHERE tenant_id=$1 AND id=$2 FOR NO KEY UPDATE`, key.Tenant, key.Project).
		QueryRow(func(row pgx.Row) error {
			var project string
			err := row.Scan(&project)
			if errors.Is(err, pgx.ErrNoRows) {
				return claimFault("NOT_FOUND", "Project not found.")
			}
			return err
		})
}

// extendTaskLeaseSQL keeps a later deadline if another renewal committed first.
const extendTaskLeaseSQL = `UPDATE mantis.tasks t SET lease_until=GREATEST(lease_until,$4)
	WHERE ` + taskPointPredicate

func extendTaskLease(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, now time.Time) error {
	_, err := tx.Exec(ctx, extendTaskLeaseSQL, in.Tenant, in.Project, in.TaskID, now.Add(storage.DefaultTaskLease))
	return err
}

func validateTaskHeartbeat(in storage.TaskHeartbeat) error {
	if !utf8.ValidString(in.Progress) || utf8.RuneCountInString(in.Progress) > storage.TaskProgressLimit ||
		len(in.Machine) > 128 || len(in.Model) > 128 || !validTaskText(in.Progress, in.Machine, in.Model) {
		return claimFault("VALIDATION", "Progress must be at most 500 characters. Machine and model must be at most 128 bytes.")
	}
	return nil
}

// HeartbeatTaskDetail returns the task view from the same committed renewal.
func (s *Schema) HeartbeatTaskDetail(ctx context.Context, in storage.TaskHeartbeat) (storage.RuntimeTask, error) {
	var detail storage.RuntimeTask
	tasks := taskStore{pool: s.pool}
	if _, err := tasks.heartbeat(ctx, in, &detail); err != nil {
		return storage.RuntimeTask{}, err
	}
	return detail, nil
}

func (p *taskStore) Heartbeat(ctx context.Context, in storage.TaskHeartbeat) (*storage.TaskLease, error) {
	return p.heartbeat(ctx, in, nil)
}

func (p *taskStore) heartbeat(ctx context.Context, in storage.TaskHeartbeat, detail *storage.RuntimeTask) (*storage.TaskLease, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskHeartbeat)
	if err := validateTaskHeartbeat(in); err != nil {
		return nil, err
	}
	if err := validateActiveTask(in.ActiveTaskLease); err != nil {
		return nil, err
	}
	progress := strings.TrimSpace(in.Progress)
	var lease *storage.TaskLease
	err := taskCommand(ctx, p.pool, func(tx pgx.Tx) error {
		agent, expiry, policy, err := lockClaimActorPolicy(ctx, tx, in.ProjectKey, credentialDigest(in.Credential))
		if err != nil {
			return err
		}
		if detail != nil {
			read := storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
			if !storage.AllowsCredentialOperation(read, policy, in.Project) {
				return claimFault("FORBIDDEN", "This credential is not allowed to read the requested task.")
			}
		}
		lease, err = renewHeartbeat(ctx, tx, in, agent, expiry, progress, detail)
		return err
	})
	if err != nil {
		return nil, err
	}
	return lease, nil
}

// Acquire the task or project lock before observing the lease in a fresh statement.
func renewHeartbeat(ctx context.Context, tx pgx.Tx, in storage.TaskHeartbeat, agent string, expiry time.Time, progress string, detail *storage.RuntimeTask) (*storage.TaskLease, error) {
	var batch pgx.Batch
	query := renewHeartbeatSQL + readRenewedHeartbeatSQL
	args := []any{in.Tenant, in.Project, in.TaskID, agent, credentialDigest(in.ClaimToken),
		in.LeaseGeneration, expiry, storage.DefaultTaskLease.Milliseconds(), in.Machine, in.Model}
	if progress == "" {
		batch.Queue(`SELECT id FROM mantis.tasks t WHERE `+taskPointPredicate+` FOR NO KEY UPDATE`, in.Tenant, in.Project, in.TaskID).
			QueryRow(func(row pgx.Row) error {
				var task string
				err := row.Scan(&task)
				if errors.Is(err, pgx.ErrNoRows) {
					return checkActiveLease(false)
				}
				return err
			})
	} else {
		queueProjectRowLock(&batch, in.ProjectKey)
		query = renewHeartbeatSQL + appendHeartbeatProgressSQL + readRenewedHeartbeatSQL
		args = append(args, progress, storage.TaskProgressInterval.Milliseconds())
	}
	var lease *storage.TaskLease
	batch.Queue(query, args...).QueryRow(func(row pgx.Row) error {
		var credentialActive bool
		var err error
		lease, err = scanIssuedLease(row, in.TaskID, in.ClaimToken, &credentialActive)
		if err != nil {
			return err
		}
		if !credentialActive {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		return checkActiveLease(lease.AgentID != "")
	})
	if detail != nil {
		// The projections are subsequent statements in this batch, so they see
		// the new lease and any progress note before the transaction commits.
		batch.Queue(readRuntimeTaskDetailSQL, in.Tenant, in.Project, in.TaskID, 100).QueryRow(func(row pgx.Row) error {
			var err error
			*detail, err = scanRuntimeTaskDetail(row)
			return err
		})
	}
	err := tx.SendBatch(ctx, &batch).Close()
	return lease, err
}

const renewHeartbeatSQL = `WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS at),
	renewed AS (
		UPDATE mantis.tasks t SET lease_until=GREATEST(t.lease_until,observed.at+$8::bigint*INTERVAL '1 millisecond')
		FROM observed WHERE ` + activeLeasePredicate + ` AND t.lease_until>observed.at AND $7::timestamptz>observed.at
		RETURNING t.holder_id,t.attempt,t.version,t.lease_generation,t.lease_until
	), presence AS (
		INSERT INTO mantis.agent_presence AS p(tenant_id,agent_id,last_heartbeat_at,machine,model)
		SELECT $1,$4,observed.at,$9,$10 FROM renewed CROSS JOIN observed ` + updateAgentPresenceConflictSQL + `
	)`

const findProgressNoteSQL = `SELECT 1 FROM mantis.task_note_timeline WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3
	AND author=$4 AND kind='progress'`

// Allocate an event cursor only when the renewed lease is eligible to publish.
const appendHeartbeatProgressSQL = `, progress AS MATERIALIZED (
		SELECT observed.at FROM observed CROSS JOIN renewed
		WHERE NOT EXISTS (` + findProgressNoteSQL + ` AND created_at>observed.at-$12::bigint*INTERVAL '1 millisecond')
	), advanced AS (
		UPDATE mantis.projects SET event_cursor=event_cursor+1
		WHERE tenant_id=$1 AND id=$2 AND EXISTS(SELECT 1 FROM progress) RETURNING event_cursor
	), event AS (
		INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind,status,created_at)
		SELECT $1,$2,event_cursor,$3,$4,'task_note_added','doing',progress.at FROM advanced CROSS JOIN progress
		RETURNING cursor
	), note AS (
		INSERT INTO mantis.task_notes(tenant_id,project_id,event_cursor,task_id,author,kind,body,created_at)
		SELECT $1,$2,cursor,$3,$4,'progress',$11,progress.at FROM event CROSS JOIN progress
	)`

const readRenewedHeartbeatSQL = ` SELECT $7::timestamptz>observed.at,COALESCE(renewed.holder_id,''),COALESCE(renewed.attempt,0),
		COALESCE(renewed.version,0),COALESCE(renewed.lease_generation,0),COALESCE(renewed.lease_until,observed.at),
		c.author_id,c.saved_at,c.payload
	FROM observed LEFT JOIN renewed ON true
	LEFT JOIN mantis.task_checkpoints c ON renewed.holder_id IS NOT NULL AND (c.tenant_id,c.project_id,c.task_id)=($1,$2,$3)`

func recordHeartbeatProgress(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, agent, progress string, now time.Time) error {
	if progress == "" {
		return nil
	}
	var recent bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(`+findProgressNoteSQL+` AND created_at>$5)`,
		in.Tenant, in.Project, in.TaskID, agent, now.Add(-storage.TaskProgressInterval)).Scan(&recent)
	if err != nil || recent {
		return err
	}
	return publishLifecycleNote(ctx, tx, in, agent, "task_note_added", "doing", "progress", progress, now)
}

func (p *taskStore) SaveCheckpoint(ctx context.Context, in storage.ActiveTaskLease, snapshot storage.TaskSnapshot) (*storage.TaskLease, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskSnapshot)
	payload, err := encodeCheckpoint(snapshot)
	if err != nil {
		return nil, err
	}
	if err := validateActiveTask(in); err != nil {
		return nil, err
	}
	var lease *storage.TaskLease
	err = taskCommand(ctx, p.pool, func(tx pgx.Tx) error {
		agent, expiry, err := lockClaimActor(ctx, tx, in.ProjectKey, credentialDigest(in.Credential))
		if err != nil {
			return err
		}
		var batch pgx.Batch
		queueProjectRowLock(&batch, in.ProjectKey)
		batch.Queue(saveActiveCheckpointSQL, in.Tenant, in.Project, in.TaskID, agent, credentialDigest(in.ClaimToken),
			in.LeaseGeneration, expiry, storage.DefaultTaskLease.Milliseconds(), payload).QueryRow(func(row pgx.Row) error {
			var credentialActive bool
			lease, err = scanIssuedLease(row, in.TaskID, in.ClaimToken, &credentialActive)
			if err != nil {
				return err
			}
			if !credentialActive {
				return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
			}
			return checkActiveLease(lease.AgentID != "")
		})
		return tx.SendBatch(ctx, &batch).Close()
	})
	if err != nil {
		return nil, err
	}
	return lease, nil
}

// Start a fresh statement after taking the project lock. Derive every
// write, including the project event, from the successfully renewed row.
const saveActiveCheckpointSQL = `WITH observed AS MATERIALIZED (SELECT clock_timestamp() AS at),
	renewed AS (
		UPDATE mantis.tasks t SET lease_until=GREATEST(t.lease_until,observed.at+$8::bigint*INTERVAL '1 millisecond')
		FROM observed WHERE ` + activeLeasePredicate + ` AND t.lease_until>observed.at AND $7::timestamptz>observed.at
		RETURNING t.holder_id,t.attempt,t.version,t.lease_generation,t.lease_until
	), saved AS (
		INSERT INTO mantis.task_checkpoints(tenant_id,project_id,task_id,author_id,payload,saved_at)
		SELECT $1,$2,$3,$4,$9::jsonb,observed.at FROM renewed CROSS JOIN observed ` + checkpointConflictSQL + `
		RETURNING author_id,saved_at,payload
	), presence AS (
		INSERT INTO mantis.agent_presence AS p(tenant_id,agent_id,last_heartbeat_at)
		SELECT $1,$4,observed.at FROM renewed CROSS JOIN observed
		ON CONFLICT(tenant_id,agent_id) DO UPDATE SET last_heartbeat_at=GREATEST(p.last_heartbeat_at,excluded.last_heartbeat_at)
	), advanced AS (
		UPDATE mantis.projects SET event_cursor=event_cursor+1
		WHERE tenant_id=$1 AND id=$2 AND EXISTS(SELECT 1 FROM saved) RETURNING event_cursor
	), published AS (
		INSERT INTO mantis.project_events(tenant_id,project_id,cursor,task_id,actor,kind,status,created_at)
		SELECT $1,$2,event_cursor,$3,$4,'snapshot_saved','doing',observed.at FROM advanced CROSS JOIN observed
	)
	SELECT $7::timestamptz>observed.at,COALESCE(renewed.holder_id,''),COALESCE(renewed.attempt,0),
		COALESCE(renewed.version,0),COALESCE(renewed.lease_generation,0),COALESCE(renewed.lease_until,observed.at),
		saved.author_id,saved.saved_at,saved.payload FROM observed LEFT JOIN renewed ON true LEFT JOIN saved ON true`

func encodeCheckpoint(snapshot storage.TaskSnapshot) ([]byte, error) {
	return storage.EncodeTaskCheckpoint(snapshot)
}

func validTaskText(fields ...string) bool { return storage.ValidTaskText(fields...) }

// saveTaskCheckpointSQL advances checkpoint history through the table trigger.
const saveTaskCheckpointSQL = `INSERT INTO mantis.task_checkpoints(tenant_id,project_id,task_id,author_id,payload,saved_at)
	VALUES($1,$2,$3,$4,$5::jsonb,$6) ` + checkpointConflictSQL

const checkpointConflictSQL = `ON CONFLICT(tenant_id,project_id,task_id) DO UPDATE
	SET author_id=excluded.author_id,payload=excluded.payload,saved_at=excluded.saved_at`

// readTaskCheckpointSQL reads the most recent checkpoint for the task.
const readTaskCheckpointSQL = `SELECT author_id,payload,saved_at FROM mantis.task_checkpoints
	WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3`

// scanTaskCheckpoint treats a missing checkpoint as an empty optional value.
func scanTaskCheckpoint(row pgx.Row) (*storage.TaskCheckpoint, error) {
	var checkpoint storage.TaskCheckpoint
	var payload []byte
	err := row.Scan(&checkpoint.Author, &payload, &checkpoint.SavedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	checkpoint.SavedAt = checkpoint.SavedAt.UTC()
	return &checkpoint, json.Unmarshal(payload, &checkpoint.Snapshot)
}

// readIssuedLeaseSQL reads the lease and its current checkpoint together.
const readIssuedLeaseSQL = `SELECT t.holder_id,t.attempt,t.version,t.lease_generation,t.lease_until,c.author_id,c.saved_at,c.payload
	FROM mantis.tasks t LEFT JOIN mantis.task_checkpoints c ON (c.tenant_id,c.project_id,c.task_id)=(t.tenant_id,t.project_id,t.id)
	WHERE ` + taskPointPredicate + ` AND t.status='doing'`

func readIssuedLease(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, token string) (*storage.TaskLease, error) {
	return scanIssuedLease(tx.QueryRow(ctx, readIssuedLeaseSQL, in.Tenant, in.Project, in.TaskID), in.TaskID, token)
}

// scanIssuedLease assembles the lease and optional checkpoint from one row.
func scanIssuedLease(row pgx.Row, task, token string, extra ...any) (*storage.TaskLease, error) {
	out := storage.TaskLease{TaskID: task, Token: token}
	var author *string
	var saved *time.Time
	var payload []byte
	err := row.Scan(append(extra, &out.AgentID, &out.Attempt, &out.Version, &out.LeaseGeneration, &out.LeaseUntil, &author, &saved, &payload)...)
	if err != nil {
		return nil, err
	}
	out.LeaseUntil = out.LeaseUntil.UTC()
	if author != nil {
		out.Checkpoint = &storage.TaskCheckpoint{Author: *author, SavedAt: saved.UTC()}
		err = json.Unmarshal(payload, &out.Checkpoint.Snapshot)
	}
	return &out, err
}

// updateAgentPresenceSQL preserves metadata when the current report omits it.
const updateAgentPresenceSQL = `INSERT INTO mantis.agent_presence AS p(tenant_id,agent_id,last_heartbeat_at,machine,model)
	VALUES($1,$2,$3,$4,$5) ` + updateAgentPresenceConflictSQL

const updateAgentPresenceConflictSQL = `ON CONFLICT(tenant_id,agent_id) DO UPDATE SET
	last_heartbeat_at=GREATEST(p.last_heartbeat_at,excluded.last_heartbeat_at),
	machine=CASE WHEN excluded.last_heartbeat_at>=p.last_heartbeat_at THEN COALESCE(NULLIF(excluded.machine,''),p.machine) ELSE p.machine END,
	model=CASE WHEN excluded.last_heartbeat_at>=p.last_heartbeat_at THEN COALESCE(NULLIF(excluded.model,''),p.model) ELSE p.model END`

func updateAgentPresence(ctx context.Context, tx pgx.Tx, tenant, agent, machine, model string, now time.Time) error {
	_, err := tx.Exec(ctx, updateAgentPresenceSQL, tenant, agent, now, machine, model)
	return err
}

func insertLifecycleNote(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, agent, kind, body string, cursor int64, now time.Time) error {
	_, err := tx.Exec(ctx, `INSERT INTO mantis.task_notes(tenant_id,project_id,event_cursor,task_id,author,kind,body,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8)`, in.Tenant, in.Project, cursor, in.TaskID, agent, kind, body, now)
	return err
}

// appendLifecycleNoteSQL writes the note using the cursor returned by its event.
const appendLifecycleNoteSQL = `WITH ` + advanceTaskEventCursorSQL + `, event AS (` + insertTaskEventSQL + `)
	INSERT INTO mantis.task_notes(tenant_id,project_id,event_cursor,task_id,author,kind,body,created_at)
	SELECT $1,$2,cursor,$3,$4,$8,$9,$7 FROM event`

func publishLifecycleNote(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, agent, event, status, kind, body string, now time.Time) error {
	_, err := tx.Exec(ctx, appendLifecycleNoteSQL, in.Tenant, in.Project, in.TaskID, agent, event, status, now, kind, body)
	return err
}
