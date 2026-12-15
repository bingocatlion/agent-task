// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile/codec"
)

func (s *Schema) LinkRuntimeRepository(ctx context.Context, key storage.ProjectKey, credential string, binding storage.RuntimeRepository) (storage.RuntimeRepository, error) {
	return s.ApplyRuntimeRepositoryLink(ctx, key, credential, storage.RepositoryLinkCommand{Binding: binding})
}

func (s *Schema) ApplyRuntimeRepositoryLink(ctx context.Context, key storage.ProjectKey, credential string, cmd storage.RepositoryLinkCommand) (storage.RuntimeRepository, error) {
	return s.applyRuntimeRepositoryLinkOn(ctx, s.pool, key, credential, cmd)
}

func (s *Schema) applyRuntimeRepositoryLinkOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, credential string, cmd storage.RepositoryLinkCommand) (storage.RuntimeRepository, error) {
	if cmd.Binding.Project != key.Project {
		return storage.RuntimeRepository{}, claimFault("VALIDATION", "The repository binding must use the requested project.")
	}
	var out storage.RuntimeRepository
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, at, err := lockReviewActor(ctx, tx, key, credential, true)
		if err != nil {
			return err
		}
		out, err = cmd.Record(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, func() (storage.RuntimeRepository, error) {
			binding, created, err := linkRuntimeRepository(ctx, tx, key, cmd.Binding)
			if err == nil && created && cmd.RequestID != "" {
				_, err = appendTaskEvent(ctx, tx, key, "", actor.id, "repository_linked", "", at)
			}
			return binding, err
		})
		return err
	})
	if err != nil {
		out = storage.RuntimeRepository{}
	}
	return recoverProjectOwnerCommand(ctx, s, key, credential, cmd.RequestID, out, err, func(tx pgx.Tx) (storage.RuntimeRepository, error) {
		return cmd.Record(ctx, commandReceipts{tx, key.Tenant}, func() (storage.RuntimeRepository, error) {
			return storage.RuntimeRepository{}, errUnknownTaskCommit
		})
	})
}

func linkRuntimeRepository(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, binding storage.RuntimeRepository) (storage.RuntimeRepository, bool, error) {
	result, err := tx.Exec(ctx, `INSERT INTO mantis.repository_bindings(tenant_id,project_id,id,remote,openspec_root)
		VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,project_id,remote,openspec_root) DO NOTHING`,
		key.Tenant, key.Project, binding.ID, binding.Remote, binding.OpenSpecRoot)
	if err != nil || result.RowsAffected() == 1 {
		return binding, err == nil, err
	}
	err = tx.QueryRow(ctx, `SELECT id FROM mantis.repository_bindings WHERE tenant_id=$1 AND project_id=$2 AND remote=$3 AND openspec_root=$4`,
		key.Tenant, key.Project, binding.Remote, binding.OpenSpecRoot).Scan(&binding.ID)
	return binding, false, err
}

func (s *Schema) ListRuntimeRepositories(ctx context.Context, key storage.ProjectKey, credential, id string) ([]storage.RuntimeRepository, error) {
	var out []storage.RuntimeRepository
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := runtimeReadAccess(ctx, tx, key, credential); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT id,project_id,remote,openspec_root FROM mantis.repository_bindings
			WHERE tenant_id=$1 AND project_id=$2 AND ($3='' OR id=$3) ORDER BY id`, key.Tenant, key.Project, id)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, pgx.RowToStructByPos[storage.RuntimeRepository])
		return err
	})
	return out, err
}

func (s *Schema) ListRuntimePlans(ctx context.Context, key storage.ProjectKey, credential, change string) ([]storage.RuntimePlan, error) {
	var out []storage.RuntimePlan
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		if _, err := readProjectSnapshotCursor(ctx, tx, key, credential); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT p.change_key,p.goal,p.updated_at,
			(SELECT count(*) FROM mantis.tasks t WHERE (t.tenant_id,t.project_id,t.change_key)=(p.tenant_id,p.project_id,p.change_key))
			FROM mantis.plans p WHERE p.tenant_id=$1 AND p.project_id=$2 AND ($3='' OR p.change_key=$3)
			ORDER BY p.updated_at DESC,p.change_key`, key.Tenant, key.Project, change)
		if err != nil {
			return err
		}
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (storage.RuntimePlan, error) {
			var plan storage.RuntimePlan
			err := row.Scan(&plan.Change, &plan.Goal, &plan.Updated, &plan.TaskCount)
			return plan, err
		})
		return err
	})
	return out, err
}

func (s *Schema) ImportRuntimePlan(ctx context.Context, in storage.RuntimePlanImport) ([]storage.RuntimeTask, error) {
	return s.importRuntimePlanOn(ctx, s.pool, in)
}

func (s *Schema) importRuntimePlanOn(ctx context.Context, database transactionStarter, in storage.RuntimePlanImport) ([]storage.RuntimeTask, error) {
	var out []storage.RuntimeTask
	err := s.runOwnerPlanReceipt(ctx, database, in.ProjectKey, in.Credential, in.RequestID,
		func(tx pgx.Tx, actor reviewActor, now time.Time, replayOnly bool) error {
			var err error
			out, err = in.RecordChecklistImport(ctx, commandReceipts{tx: tx, tenant: in.Tenant}, replayOnly, func() ([]storage.RuntimeTask, error) {
				return importRuntimePlanInTx(ctx, tx, in, actor.id, now)
			})
			return err
		})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func importRuntimePlanInTx(ctx context.Context, tx pgx.Tx, in storage.RuntimePlanImport, actor string, now time.Time) ([]storage.RuntimeTask, error) {
	if err := checkPlanBinding(ctx, tx, in); err != nil {
		return nil, err
	}
	out, err := importChecklistTasks(ctx, tx, in)
	if err != nil {
		return nil, err
	}
	if err := publishImportedPlan(ctx, tx, in, now); err != nil {
		return nil, err
	}
	_, err = appendTaskEvent(ctx, tx, in.ProjectKey, "", actor, "plan_imported", "", now)
	return out, err
}

func checkPlanBinding(ctx context.Context, tx pgx.Tx, in storage.RuntimePlanImport) error {
	var current string
	err := tx.QueryRow(ctx, `SELECT repository_id FROM mantis.plan_sources WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3`,
		in.Tenant, in.Project, in.Change).Scan(&current)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	if current != "" && current != in.RepositoryID {
		return claimFault("CONFLICT", "An existing plan must use its original repository binding.")
	}
	if in.RepositoryID == "" {
		return nil
	}
	var found bool
	err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.repository_bindings WHERE tenant_id=$1 AND project_id=$2 AND id=$3)`,
		in.Tenant, in.Project, in.RepositoryID).Scan(&found)
	if err == nil && !found {
		return claimFault("NOT_FOUND", "Repository binding not found in the project.")
	}
	return err
}

func publishImportedPlan(ctx context.Context, tx pgx.Tx, in storage.RuntimePlanImport, now time.Time) error {
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.plans AS existing(tenant_id,project_id,change_key,goal,updated_at) VALUES($1,$2,$3,$4,$5)
		ON CONFLICT(tenant_id,project_id,change_key) DO UPDATE SET
		goal=COALESCE(NULLIF(EXCLUDED.goal,''),existing.goal),updated_at=EXCLUDED.updated_at,import_version=existing.import_version+1`,
		in.Tenant, in.Project, in.Change, in.Goal, now); err != nil || in.RepositoryID == "" {
		return err
	}
	var total int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND source='openspec'`,
		in.Tenant, in.Project, in.Change).Scan(&total); err != nil {
		return err
	}
	if total != len(in.Entries) {
		return claimFault("CONFLICT", "The bound checklist omitted existing tasks.")
	}
	_, err := tx.Exec(ctx, `INSERT INTO mantis.plan_sources(tenant_id,project_id,change_key,repository_id,source_sha256)
		VALUES($1,$2,$3,$4,$5) ON CONFLICT(tenant_id,project_id,change_key) DO UPDATE SET source_sha256=EXCLUDED.source_sha256`,
		in.Tenant, in.Project, in.Change, in.RepositoryID, in.Digest)
	return err
}

func importChecklistTasks(ctx context.Context, tx pgx.Tx, in storage.RuntimePlanImport) ([]storage.RuntimeTask, error) {
	out := make([]storage.RuntimeTask, len(in.Entries))
	ids := make(map[string]string, len(in.Entries))
	added := make([]bool, len(in.Entries))
	for i, entry := range in.Entries {
		id, inserted, err := upsertChecklistTask(ctx, tx, in, entry, i)
		if err != nil {
			return nil, err
		}
		ids[entry.Key], added[i] = id, inserted
		out[i], err = scanRuntimeTask(tx.QueryRow(ctx, `SELECT `+runtimeTaskColumns+` FROM mantis.tasks
			WHERE tenant_id=$1 AND project_id=$2 AND id=$3`, in.Tenant, in.Project, id))
		if err != nil {
			return nil, err
		}
	}
	if err := resolveRuntimePlanPrerequisites(ctx, tx, in, ids); err != nil {
		return nil, err
	}
	var changed bool
	for i, entry := range in.Entries {
		prerequisites := make([]string, 0, len(entry.Dependencies))
		for _, key := range entry.Dependencies {
			prerequisites = append(prerequisites, ids[key])
		}
		slices.Sort(prerequisites)
		prerequisites = slices.Compact(prerequisites)
		if err := writeChecklistDependencies(ctx, tx, in.ProjectKey, out[i].ID, added[i], prerequisites); err != nil {
			return nil, err
		}
		changed = changed || added[i] && len(prerequisites) != 0
	}
	if changed {
		if _, err := tx.Exec(ctx, `UPDATE mantis.projects SET dependency_version=dependency_version+1 WHERE tenant_id=$1 AND id=$2`, in.Tenant, in.Project); err != nil {
			return nil, err
		}
	}
	return out, loadRuntimeProjectDependencies(ctx, tx, in.ProjectKey, out)
}

func resolveRuntimePlanPrerequisites(ctx context.Context, tx pgx.Tx, in storage.RuntimePlanImport, ids map[string]string) error {
	for _, entry := range in.Entries {
		for _, ref := range entry.Dependencies {
			if ids[ref] != "" {
				continue
			}
			change, key, qualified := strings.Cut(ref, "/")
			if !qualified || change == in.Change {
				return claimFault("VALIDATION", "The prerequisite is absent from this change.")
			}
			var id string
			err := tx.QueryRow(ctx, `SELECT id FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND spec_key=$4 AND source='openspec'`,
				in.Tenant, in.Project, change, key).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				return claimFault("VALIDATION", "The cross-change prerequisite is absent from this project.")
			}
			if err != nil {
				return err
			}
			ids[ref] = id
		}
	}
	return nil
}

func upsertChecklistTask(ctx context.Context, tx pgx.Tx, in storage.RuntimePlanImport, entry codec.Entry, position int) (string, bool, error) {
	var id, source, fingerprint string
	err := tx.QueryRow(ctx, `SELECT id,source,fingerprint FROM mantis.tasks WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND spec_key=$4`,
		in.Tenant, in.Project, in.Change, entry.Key).Scan(&id, &source, &fingerprint)
	if err == nil {
		if source != "openspec" || fingerprint != entry.Fingerprint {
			return "", false, claimFault("CONFLICT", "Checklist text changed for "+entry.Key+". Resolve the source conflict before reimporting.")
		}
		return id, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", false, err
	}
	status := "todo"
	if entry.Done {
		status = "done"
	}
	id = generateTaskToken("task_")
	_, err = tx.Exec(ctx, `INSERT INTO mantis.tasks
		(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,priority,status,spec_synced)
		VALUES($1,$2,$3,$4,$5,$6,$7,'openspec',$8,$9,$10,$11)`,
		in.Tenant, in.Project, id, in.Change, entry.Key, entry.Title, entry.Fingerprint, position, entry.Priority, status, entry.Done)
	return id, err == nil, err
}

func writeChecklistDependencies(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, id string, newTask bool, prerequisites []string) error {
	if newTask {
		if len(prerequisites) == 0 {
			return nil
		}
		_, err := tx.Exec(ctx, `INSERT INTO mantis.task_dependencies(tenant_id,project_id,task_id,prerequisite_id,source)
			SELECT $1,$2,$3,prerequisite,'openspec' FROM unnest($4::text[]) AS prerequisite`, key.Tenant, key.Project, id, prerequisites)
		return err
	}
	rows, err := tx.Query(ctx, `SELECT prerequisite_id FROM mantis.task_dependencies
		WHERE tenant_id=$1 AND project_id=$2 AND task_id=$3 AND source='openspec' ORDER BY prerequisite_id`, key.Tenant, key.Project, id)
	if err != nil {
		return err
	}
	previous, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err == nil && !slices.Equal(previous, prerequisites) {
		return claimFault("CONFLICT", "An existing task's dependencies changed.")
	}
	return err
}
