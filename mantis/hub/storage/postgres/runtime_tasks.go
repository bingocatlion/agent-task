// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const runtimeTaskColumns = `id,project_id,change_key,spec_key,title,status,source,description,COALESCE(holder_id,''),
CASE WHEN spec_sync_conflict THEN 'conflict' WHEN spec_synced THEN 'synced' ELSE 'pending' END,
priority,attempt,version,lease_generation,submission_revision,human_only,lease_until,labels`

func scanRuntimeTask(row pgx.Row) (storage.RuntimeTask, error) {
	var out storage.RuntimeTask
	err := row.Scan(runtimeTaskScanTargets(&out)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "Task not found.")
	}
	return out, err
}

func runtimeTaskScanTargets(out *storage.RuntimeTask) []any {
	return []any{&out.ID, &out.Project, &out.Change, &out.Key, &out.Title, &out.Status, &out.Source, &out.Description,
		&out.Holder, &out.SyncStatus, &out.Priority, &out.Attempt, &out.Version, &out.Generation, &out.Revision, &out.HumanOnly, &out.LeaseUntil, &out.Labels}
}

func runtimeReadAccess(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) (int64, error) {
	_, cursor, err := runtimeProjectReader(ctx, tx, key, token)
	return cursor, err
}

func runtimeProjectReader(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) (storage.RuntimeActor, int64, error) {
	actor, expires, err := authorizedRuntimeReader(ctx, tx, key, token)
	if err != nil {
		return actor, 0, err
	}
	cursor, _, err := lockRuntimeReadProject(ctx, tx, key, expires)
	return actor, cursor, err
}

func authorizedRuntimeReader(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) (storage.RuntimeActor, time.Time, error) {
	actor, expires, err := lookupRuntimeActor(ctx, tx, key.Tenant, token)
	if err != nil {
		return actor, expires, err
	}
	if !actor.Owner && actor.Project != key.Project {
		return actor, expires, claimFault("FORBIDDEN", "Project access denied.")
	}
	return actor, expires, nil
}

// Read the wall clock only after the materialized CTE has locked the project.
const lockRuntimeReadProjectSQL = `WITH runtime_read_project AS MATERIALIZED (
	SELECT event_cursor FROM mantis.projects WHERE tenant_id=$1 AND id=$2 FOR SHARE
) SELECT event_cursor,clock_timestamp() FROM runtime_read_project`

func lockRuntimeReadProject(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, expires time.Time) (int64, time.Time, error) {
	return scanLockedRuntimeReadProject(tx.QueryRow(ctx, lockRuntimeReadProjectSQL, key.Tenant, key.Project), expires)
}

func scanLockedRuntimeReadProject(row pgx.Row, expires time.Time, extra ...any) (int64, time.Time, error) {
	var cursor int64
	var now time.Time
	err := row.Scan(append([]any{&cursor, &now}, extra...)...)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, time.Time{}, claimFault("NOT_FOUND", "Project not found.")
	}
	if err != nil {
		return 0, time.Time{}, err
	}
	if !expires.After(now) {
		return 0, time.Time{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return cursor, now, nil
}

func (s *Schema) CheckRuntimeProjectRead(ctx context.Context, key storage.ProjectKey, credential string) error {
	return taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		_, err := runtimeReadAccess(ctx, tx, key, credential)
		return err
	})
}

func (s *Schema) ReadRuntimeTask(ctx context.Context, in storage.TaskAccess) (storage.RuntimeTask, error) {
	var out storage.RuntimeTask
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	// The task, notes and dependencies share an MVCC snapshot. Keep the
	// credential/grant locks, without waiting on the project's writer lock.
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, _, err := projectSnapshotActor(ctx, tx, in.ProjectKey, in.Credential)
		if err != nil {
			return err
		}
		if actor.CredentialPolicy == "" {
			out, err = scanRuntimeTaskDetailProjection(
				tx.QueryRow(ctx, readRuntimeTaskDetailHierarchySQL, in.Tenant, in.Project, in.TaskID, 100), true)
		} else {
			out, err = readTaskInTx(ctx, tx, in)
		}
		return err
	})
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	return out, nil
}

// The credential and grant are locked in order in the repeatable-read
// snapshot. Check the clock after waiting for both locks.
const projectSnapshotCredentialSQL = lockedAgentCredentialPrefix

const projectSnapshotReaderSQL = lockedAgentCredentialSuffix + `,
task_read_credential AS MATERIALIZED (
	SELECT c.*,EXISTS (
		SELECT 1 FROM mantis.runtime_owners o WHERE (o.tenant_id,o.agent_id,o.token_id)=($1,c.id,c.token_id)
	) AS is_owner FROM live_credential c WHERE c.expires_at>clock_timestamp()
), reader AS MATERIALIZED (
	SELECT c.*,g.scope,g.reviewer FROM task_read_credential c LEFT JOIN LATERAL (
		SELECT g.scope,g.reviewer FROM mantis.project_grants g
		WHERE g.tenant_id=$1 AND g.project_id=c.project_id AND g.agent_id=c.id
			AND g.enabled AND NOT g.is_owner AND NOT c.is_owner FOR SHARE OF g
	) g ON true
), authorized AS MATERIALIZED (
	SELECT *,expires_at>clock_timestamp() AS active FROM reader
)`

const projectSnapshotActorColumns = `id,name,project_id,channel,permission_policy,is_owner,
	COALESCE(scope,''),COALESCE(reviewer,false),expires_at,active`

const projectSnapshotAuthorizationSQL = projectSnapshotCredentialSQL + `$2` + projectSnapshotReaderSQL +
	` SELECT ` + projectSnapshotActorColumns + ` FROM authorized`

func authorizeProjectSnapshot(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) error {
	_, _, err := projectSnapshotActor(ctx, tx, key, token)
	return err
}

func projectSnapshotActor(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) (storage.RuntimeActor, time.Time, error) {
	return scanProjectSnapshotActor(ctx, key, tx.QueryRow(ctx, projectSnapshotAuthorizationSQL, key.Tenant, credentialDigest(token)))
}

func scanProjectSnapshotActor(ctx context.Context, key storage.ProjectKey, row pgx.Row, extra ...any) (storage.RuntimeActor, time.Time, error) {
	return scanRuntimeSnapshotActor(ctx, &key.Project, row, extra...)
}

func scanRuntimeSnapshotActor(ctx context.Context, project *string, row pgx.Row, extra ...any) (storage.RuntimeActor, time.Time, error) {
	var actor storage.RuntimeActor
	var channel string
	var expires time.Time
	var active bool
	err := row.Scan(append([]any{&actor.ID, &actor.Name, &actor.Project, &channel, &actor.CredentialPolicy, &actor.Owner,
		&actor.Scope, &actor.Reviewer, &expires, &active}, extra...)...)
	if err := checkLockedAgentCredential(ctx, err, channel, actor.CredentialPolicy, actor.Project, false); err != nil {
		return storage.RuntimeActor{}, time.Time{}, err
	}
	if !actor.Owner && actor.Scope == "" {
		return storage.RuntimeActor{}, time.Time{}, claimFault("UNAUTHORIZED", "An active project grant is required.")
	}
	if project != nil && !actor.Owner && actor.Project != *project {
		return storage.RuntimeActor{}, time.Time{}, claimFault("FORBIDDEN", "Project access denied.")
	}
	if !active {
		return storage.RuntimeActor{}, time.Time{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	if actor.Owner {
		actor.Project, actor.Scope, actor.Reviewer = "", "admin", false
	}
	return actor, expires, nil
}

const readRuntimeTaskSQL = `SELECT ` + runtimeTaskColumns + ` FROM mantis.tasks t WHERE ` + taskPointPredicate

func runtimeTaskInTx(ctx context.Context, tx pgx.Tx, in storage.TaskAccess) (storage.RuntimeTask, error) {
	return scanRuntimeTask(tx.QueryRow(ctx, readRuntimeTaskSQL, in.Tenant, in.Project, in.TaskID))
}

// One statement keeps the task, checkpoint, dependencies and notes on the
// same MVCC snapshot even when the containing write uses Read Committed.
const readRuntimeTaskDetailFieldsSQL = `SELECT ` + runtimeTaskColumns + `, c.author_id,c.payload,c.saved_at,
	COALESCE((SELECT jsonb_agg(deps ORDER BY deps.position,deps."ID")
		FROM (SELECT ` + runtimeDependencyFields + `,t.position ` + runtimeDependencySource + ` AND d.task_id=$3)
		AS deps("ID","Change","Key","Title","Status","Satisfied",position)), '[]'::jsonb),
	COALESCE((SELECT jsonb_agg(notes ORDER BY notes."ID")
		FROM (` + runtimeTaskNotesSQL + `) AS notes("ID","Author","Kind","Body","Created")), '[]'::jsonb)`

const readRuntimeTaskDetailSourceSQL = `
	FROM mantis.tasks t LEFT JOIN LATERAL (` + readTaskCheckpointSQL + `) c ON true WHERE ` + taskPointPredicate

const readRuntimeTaskDetailSQL = readRuntimeTaskDetailFieldsSQL + readRuntimeTaskDetailSourceSQL
const readRuntimeTaskDetailHierarchySQL = readRuntimeTaskDetailFieldsSQL + `,(` + runtimeTaskHierarchyPointSQL + `)` + readRuntimeTaskDetailSourceSQL

func readTaskInTx(ctx context.Context, tx pgx.Tx, in storage.TaskAccess) (storage.RuntimeTask, error) {
	return scanRuntimeTaskDetail(tx.QueryRow(ctx, readRuntimeTaskDetailSQL, in.Tenant, in.Project, in.TaskID, 100))
}

func scanRuntimeTaskDetail(row pgx.Row) (storage.RuntimeTask, error) {
	return scanRuntimeTaskDetailProjection(row, false)
}

func scanRuntimeTaskDetailProjection(row pgx.Row, hierarchy bool) (storage.RuntimeTask, error) {
	var out storage.RuntimeTask
	var author *string
	var saved *time.Time
	var payload []byte
	targets := append(runtimeTaskScanTargets(&out), &author, &payload, &saved, &out.Dependencies, &out.Notes)
	if hierarchy {
		targets = append(targets, &out.Hierarchy)
	}
	err := row.Scan(targets...)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "Task not found.")
	}
	if err != nil {
		return out, err
	}
	return hydrateRuntimeTaskDetail(out, author, payload, saved)
}

func hydrateRuntimeTaskDetail(out storage.RuntimeTask, author *string, payload []byte, saved *time.Time) (storage.RuntimeTask, error) {
	if author != nil {
		out.Checkpoint = &storage.TaskCheckpoint{Author: *author, SavedAt: saved.UTC()}
		if err := json.Unmarshal(payload, &out.Checkpoint.Snapshot); err != nil {
			return out, err
		}
	}
	for i := range out.Notes {
		out.Notes[i].Created = out.Notes[i].Created.UTC()
	}
	return out, nil
}

const runtimeTaskNotesSQL = `SELECT note_id,author,kind,body,created_at FROM (SELECT note_id,author,kind,body,created_at
	FROM mantis.task_note_timeline WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 ORDER BY note_id DESC LIMIT $4) n ORDER BY note_id`

func runtimeTaskNotes(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, limit int) ([]storage.RuntimeNote, error) {
	rows, err := tx.Query(ctx, runtimeTaskNotesSQL, in.Tenant, in.Project, in.TaskID, limit)
	if err != nil {
		return nil, err
	}
	return collectRuntimeTaskNotes(rows)
}

func collectRuntimeTaskNotes(rows pgx.Rows) ([]storage.RuntimeNote, error) {
	notes, err := pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuntimeNote])
	for i := range notes {
		notes[i].Created = notes[i].Created.UTC()
	}
	return notes, err
}

const runtimeDependencyFields = `t.id,t.change_key,t.spec_key,t.title,t.status,t.status='done' OR (p.deps_unblock_on='review' AND t.status='review')`

const runtimeDependencySource = ` FROM mantis.task_dependencies d
	JOIN mantis.tasks t ON (t.tenant_id,t.project_id,t.id)=(d.tenant_id,d.project_id,d.prerequisite_id)
	JOIN mantis.projects p ON (p.tenant_id,p.id)=(d.tenant_id,d.project_id)
	WHERE d.tenant_id=$1 AND d.project_id=$2 AND d.enabled`

func (s *Schema) ListRuntimeTasks(ctx context.Context, key storage.ProjectKey, token, change string) ([]storage.RuntimeTask, error) {
	if change == "" {
		snapshot, err := s.SnapshotRuntimeProject(ctx, key, token)
		return snapshot.Tasks, err
	}
	var out []storage.RuntimeTask
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, _, err := projectSnapshotActor(ctx, tx, key, token)
		if err != nil {
			return err
		}
		if _, err := scanProjectSnapshotCursor(tx.QueryRow(ctx, projectSnapshotCursorSQL, key.Tenant, key.Project)); err != nil {
			return err
		}
		out, err = listRuntimeTasks(ctx, tx, key, change)
		if err != nil {
			return err
		}
		if err := loadRuntimeProjectDependencies(ctx, tx, key, out); err != nil {
			return err
		}
		if actor.CredentialPolicy == "" {
			return loadRuntimeTaskHierarchy(ctx, tx, key, change, out)
		}
		return nil
	})
	return out, err
}

const listRuntimeTasksSQL = `SELECT ` + runtimeTaskColumns + ` FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2
	AND ($3='' OR change_key=$3) ORDER BY change_key,position,id`

func listRuntimeTasks(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, change string) ([]storage.RuntimeTask, error) {
	rows, err := tx.Query(ctx, listRuntimeTasksSQL, key.Tenant, key.Project, change)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.RuntimeTask, error) { return scanRuntimeTask(row) })
}
