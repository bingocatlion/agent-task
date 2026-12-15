// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ResumeRunnerDispatch(ctx context.Context, ref storage.RunnerDispatchRef, credential string) (storage.Dispatch, error) {
	var out storage.Dispatch
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		digest := credentialDigest(credential)
		agent, _, now, err := lockAuthorizedTaskProject(ctx, tx, ref.ProjectKey, digest)
		if err != nil {
			return err
		}
		d, err := loadRunnerDispatch(ctx, tx, ref)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && (d.Automatic || d.agent != agent ||
			(!d.sqliteCutover && d.credential != digest) || !d.KeyedCreation())) {
			return claimFault("NOT_FOUND", "Manual dispatch not found for this Agent.")
		}
		out = d.Dispatch
		if err != nil || d.Terminal() || d.CancelRequested {
			return err
		}
		current, live, err := runnerTaskAuthority(ctx, tx, ref.ProjectKey, d, now)
		if err == nil && (!current || !live) {
			err = claimFault("LEASE_LOST", "The Runner dispatch no longer owns an active task lease.")
		}
		return err
	})
	return out, err
}

func (s *Schema) ReadRunnerTaskDispatch(ctx context.Context, in storage.TaskAccess) (storage.RunnerTaskDispatch, error) {
	var out storage.RunnerTaskDispatch
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		out = storage.RunnerTaskDispatch{Targets: []storage.DispatchBinding{}}
		actor, _, err := runtimeProjectReader(ctx, tx, in.ProjectKey, in.Credential)
		if err != nil {
			return err
		}
		var exists bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND id=$3)`,
			in.Tenant, in.Project, in.TaskID).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			return claimFault("NOT_FOUND", "Task not found.")
		}
		worker := !actor.Owner && !actor.Reviewer && (actor.Scope == "write" || actor.Scope == "admin")
		if worker {
			out.Targets, err = listRuntimeRunnerTargets(ctx, tx, in.ProjectKey)
			if err != nil {
				return err
			}
		}
		return readTaskExecution(ctx, tx, in, worker, actor.ID, &out)
	})
	return out, err
}

func (s *Schema) ReadRunnerDispatchLink(ctx context.Context, ref storage.RunnerDispatchRef, credential string) (storage.Dispatch, error) {
	var out storage.Dispatch
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if _, _, err := runtimeProjectReader(ctx, tx, ref.ProjectKey, credential); err != nil {
			return err
		}
		d, err := loadRunnerDispatch(ctx, tx, ref)
		if errors.Is(err, pgx.ErrNoRows) {
			return claimFault("NOT_FOUND", "Dispatch not found.")
		}
		out = d.Dispatch
		return err
	})
	return out, err
}

func (s *Schema) ListRuntimeDispatches(ctx context.Context, key storage.ProjectKey, credential string) ([]storage.RuntimeProjectDispatch, error) {
	var out []storage.RuntimeProjectDispatch
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if _, err := readProjectSnapshotCursor(ctx, tx, key, credential); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT t.id,t.title,t.spec_key,d.request_id,d.attempt,d.status,d.run_id,
			d.target,d.cancel_requested,d.release_pending,d.automatic
			FROM mantis.tasks t JOIN LATERAL (
				SELECT request_id,attempt,status,run_id,target,cancel_requested,release_pending,automatic FROM mantis.runner_dispatches d
				WHERE (d.tenant_id,d.project_id,d.task_id)=(t.tenant_id,t.project_id,t.id) ORDER BY d.attempt DESC LIMIT 1
			) d ON true WHERE t.tenant_id=$1 AND t.project_id=$2 ORDER BY t.change_key,t.position,t.id`, key.Tenant, key.Project)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.RuntimeProjectDispatch, error) {
			var d storage.RuntimeProjectDispatch
			err := row.Scan(&d.TaskID, &d.Title, &d.SpecKey, &d.RequestID, &d.Attempt, &d.Status, &d.RunID,
				&d.Target, &d.CancelRequested, &d.ReleasePending, &d.Automatic)
			return d, err
		})
		return err
	})
	return out, err
}

func (s *Schema) ListRuntimeRunnerTargets(ctx context.Context, key storage.ProjectKey, credential string) ([]storage.DispatchBinding, error) {
	var targets []storage.DispatchBinding
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if _, err := readProjectSnapshotCursor(ctx, tx, key, credential); err != nil {
			return err
		}
		var err error
		targets, err = listRuntimeRunnerTargets(ctx, tx, key)
		return err
	})
	return targets, err
}

func listRuntimeRunnerTargets(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) ([]storage.DispatchBinding, error) {
	rows, err := tx.Query(ctx, `SELECT id,base_url,platform_project,workflow_id,runner_id,version FROM mantis.runner_bindings
		WHERE tenant_id=$1 AND project_id=$2 AND enabled ORDER BY workflow_id,runner_id,id`, key.Tenant, key.Project)
	if err != nil {
		return nil, err
	}
	targets, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.DispatchBinding, error) {
		b := storage.DispatchBinding{Project: key.Project, Enabled: true}
		err := row.Scan(&b.ID, &b.BaseURL, &b.PlatformProject, &b.WorkflowID, &b.RunnerID, &b.Version)
		return b, err
	})
	if targets == nil && err == nil {
		targets = []storage.DispatchBinding{}
	}
	return targets, err
}

func readTaskExecution(ctx context.Context, tx pgx.Tx, in storage.TaskAccess, worker bool, agent string, out *storage.RunnerTaskDispatch) error {
	ref := storage.RunnerDispatchRef{ProjectKey: in.ProjectKey}
	err := tx.QueryRow(ctx, `SELECT request_id FROM mantis.runner_dispatches WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3
		ORDER BY attempt DESC LIMIT 1`, in.Tenant, in.Project, in.TaskID).Scan(&ref.RequestID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	d, err := loadRunnerDispatch(ctx, tx, ref)
	if err != nil {
		return err
	}
	out.Dispatch, out.RequestID = &d.Dispatch, ref.RequestID
	if d.Terminal() {
		err := tx.QueryRow(ctx, `SELECT body FROM mantis.task_note_timeline WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3
			AND kind IN ('runner_result','runner_result_stale') ORDER BY note_id DESC LIMIT 1`, in.Tenant, in.Project, in.TaskID).Scan(&out.Evidence)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}
	if !worker || d.Automatic || d.agent != agent || d.credential != credentialDigest(in.Credential) || !d.KeyedCreation() || d.CancelRequested {
		return nil
	}
	var now time.Time
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now); err != nil {
		return err
	}
	current, live, err := runnerTaskAuthority(ctx, tx, in.ProjectKey, d, now)
	out.CanResume = current && live
	return err
}
