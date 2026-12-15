// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"math"
	"slices"
	"time"

	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

func (r *RepositoriesRepo) stageRepositoryTransfer(ctx context.Context, receipt repositoryDirectoryRow,
	plan repositoryTransfer, actor repositorystore.Actor,
) error {
	ids := []string{plan.SourceProject, receipt.projectID}
	slices.Sort(ids)
	for _, projectID := range ids {
		if err := r.lockRepositoryTransferProject(ctx, receipt, projectID, actor); err != nil {
			return err
		}
	}
	source, err := r.lockedRepositoryTransferProject(ctx, receipt, plan.SourceProject, actor)
	if err != nil {
		return err
	}
	head, found, err := r.currentRepositoryDirectory(ctx, receipt.id)
	if err != nil {
		return err
	}
	if !found || !plan.matchesSourceHead(head) {
		return repositoryTransferConflict()
	}
	catalog, err := readRepositoryCatalog(source)
	if err != nil {
		return err
	}
	previous, found := repositoryEntry(catalog, head)
	if !found || !previous.CreatedAt.Equal(plan.SourceCreatedAt) || !previous.UpdatedAt.Equal(plan.SourceUpdatedAt) {
		return repositoryTransferConflict()
	}
	for range maxProjectCASAttempts {
		destination, err := r.lockedRepositoryTransferProject(ctx, receipt, receipt.projectID, actor)
		if err != nil {
			return err
		}
		catalog, err := readRepositoryCatalog(destination)
		if err != nil {
			return err
		}
		catalog[receipt.id] = repositoryCatalogEntry{Definition: plan.Destination, Scope: receipt.scope}
		next, err := prepareRepositoryProjectWrite(destination, catalog)
		if err != nil {
			return err
		}
		query := "UPDATE " + r.projects.projects + " SET repositories=?,project_version=?,operation_id=?" +
			" WHERE project_id=? IF project_version=? AND operation_id=?"
		applied, err := r.projects.commitProject(ctx, next, query, next.repositories, next.version, next.operation,
			destination.id, destination.version, destination.operation)
		if applied || err != nil {
			return err
		}
	}
	return repositoryTransferConflict()
}

func (r *RepositoriesRepo) lockRepositoryTransferProject(ctx context.Context, receipt repositoryDirectoryRow,
	projectID string, actor repositorystore.Actor,
) error {
	marker := repositoryTransferMarker(receipt.id, receipt.recordID)
	for range maxProjectCASAttempts {
		status, _, err := r.transferReceipt(ctx, receipt.id, receipt.recordID)
		if err != nil {
			return err
		}
		if status.phase != repositoryTransferPlanned || status.op != receipt.op || status.version != receipt.version {
			return repositoryTransferConflict()
		}
		project, found, err := r.readRepositoryProject(ctx, projectID)
		if err != nil {
			return err
		}
		if !found {
			return repositoryTransferConflict()
		}
		if err := repositoryProjectActor(project, actor); err != nil {
			return err
		}
		if project.repositoryTransfer != "" && project.repositoryTransfer != marker {
			return repositoryTransferConflict()
		}
		if project.repositoryTransfer == "" {
			applied, err := r.projects.writeRepositoryTransferMarker(ctx, project, marker)
			if err != nil {
				return err
			}
			if !applied {
				continue
			}
		}
		// An abort in the directory can win while this project LWT is
		// in flight. Never treat the stale lock as permission to stage.
		status, _, err = r.transferReceipt(ctx, receipt.id, receipt.recordID)
		if err != nil {
			return err
		}
		if status.phase == repositoryTransferPlanned && status.op == receipt.op && status.version == receipt.version {
			return nil
		}
		return repositoryTransferConflict()
	}
	return repositoryTransferConflict()
}

func (r *RepositoriesRepo) lockedRepositoryTransferProject(ctx context.Context, receipt repositoryDirectoryRow,
	projectID string, actor repositorystore.Actor,
) (projectRecord, error) {
	record, found, err := r.readRepositoryProject(ctx, projectID)
	if err != nil {
		return projectRecord{}, err
	}
	if !found || record.repositoryTransfer != repositoryTransferMarker(receipt.id, receipt.recordID) {
		return projectRecord{}, repositoryTransferConflict()
	}
	if err := repositoryProjectActor(record, actor); err != nil {
		return projectRecord{}, err
	}
	return record, nil
}

func advanceProjectTransferMarker(current projectRecord) (projectRecord, error) {
	if current.version == math.MaxInt64 {
		return projectRecord{}, repositoryTransferConflict()
	}
	next := current
	next.version++
	var err error
	next.operation, err = gocql.RandomUUID()
	return next, err
}

func (r *ProjectsRepo) writeRepositoryTransferMarker(ctx context.Context, current projectRecord, marker string) (bool, error) {
	next, err := advanceProjectTransferMarker(current)
	if err != nil {
		return false, err
	}
	query := "UPDATE " + r.projects + " SET repository_transfer=?,project_version=?,operation_id=?" +
		" WHERE project_id=? IF project_version=? AND operation_id=?"
	return r.commitProject(ctx, next, query, marker, next.version, next.operation, current.id, current.version, current.operation)
}

// RecoverProjectRepositoryTransfer resolves a durable lock without relying
// on the original server. If publication did not win, recovery records an
// abort before it touches any staged target. Concurrent publication and
// recovery are mutually exclusive through the directory receipt's CAS.
func (r *ProjectsRepo) RecoverProjectRepositoryTransfer(ctx context.Context, projectID string) error {
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	current, found, err := r.readRecordWith(ctx, projectID, projectRepositoryTransferColumn)
	if err != nil || !found || current.repositoryTransfer == "" {
		return err
	}
	id, move, valid := parseRepositoryTransferMarker(current.repositoryTransfer)
	if !valid {
		return errRepositoryTransferState
	}
	repositories := RepositoriesRepo{session: r.session, directory: r.repositoryDirectory, projects: r}
	receipt, plan, err := repositories.transferReceipt(ctx, id, move)
	if err != nil {
		return err
	}
	if projectID != plan.SourceProject && projectID != receipt.projectID {
		return errRepositoryTransferState
	}
	_, err = repositories.finishRepositoryTransfer(ctx, receipt)
	return err
}

func (r *RepositoriesRepo) tryFinishRepositoryTransfer(ctx context.Context, receipt repositoryDirectoryRow) repositoryDirectoryRow {
	finishCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	observed, _ := r.finishRepositoryTransfer(finishCtx, receipt)
	return observed
}

func (r *RepositoriesRepo) finishRepositoryTransfer(ctx context.Context, receipt repositoryDirectoryRow) (repositoryDirectoryRow, error) {
	for range maxProjectCASAttempts {
		current, plan, err := r.transferReceipt(ctx, receipt.id, receipt.recordID)
		if err != nil {
			return repositoryDirectoryRow{}, err
		}
		if current.phase != repositoryTransferPlanned {
			// Source is cleaned first on commit, and destination is
			// cleaned first on abort. This keeps the remaining scope
			// fenced if the other project's cleanup is interrupted.
			ids := []string{plan.SourceProject, current.projectID}
			if current.phase == repositoryTransferAborted {
				ids[0], ids[1] = ids[1], ids[0]
			}
			for _, id := range ids {
				if err := r.clearRepositoryTransferProject(ctx, current, plan, id); err != nil {
					return current, err
				}
			}
			return current, nil
		}
		next := current
		if next.version == math.MaxInt64 {
			return repositoryDirectoryRow{}, errRepositoryTransferState
		}
		next.version++
		next.phase = repositoryTransferAborted
		next.op, err = gocql.RandomUUID()
		if err != nil {
			return repositoryDirectoryRow{}, err
		}
		if _, err := r.writeRepositoryDirectory(ctx, current, next); err != nil {
			// Always reconcile through the existing terminal receipt
			// before allowing any cleanup, including an unknown write.
			observed, _, readErr := r.transferReceipt(ctx, receipt.id, receipt.recordID)
			if readErr != nil || observed.phase == repositoryTransferPlanned {
				return repositoryDirectoryRow{}, err
			}
		}
	}
	return repositoryDirectoryRow{}, repositoryTransferConflict()
}

func (r *RepositoriesRepo) clearRepositoryTransferProject(ctx context.Context, receipt repositoryDirectoryRow,
	plan repositoryTransfer, projectID string,
) error {
	if receipt.phase != repositoryTransferCommitted && receipt.phase != repositoryTransferAborted {
		return errRepositoryTransferState
	}
	marker := repositoryTransferMarker(receipt.id, receipt.recordID)
	for range maxProjectCASAttempts {
		project, found, err := r.readRepositoryProject(ctx, projectID)
		if err != nil || !found || project.repositoryTransfer != marker {
			return err
		}
		removeSource := receipt.phase == repositoryTransferCommitted && projectID == plan.SourceProject
		removeStaging := receipt.phase == repositoryTransferAborted && projectID == receipt.projectID
		if !removeSource && !removeStaging {
			applied, err := r.projects.writeRepositoryTransferMarker(ctx, project, "")
			if applied || err != nil {
				return err
			}
			continue
		}
		catalog, err := readRepositoryCatalog(project)
		if err != nil {
			return err
		}
		existing, present := catalog[receipt.id]
		wantScope := plan.DestinationScope
		if removeSource {
			wantScope = plan.SourceScope
		}
		if !present || existing.Scope != wantScope {
			applied, err := r.projects.writeRepositoryTransferMarker(ctx, project, "")
			if applied || err != nil {
				return err
			}
			continue
		}
		delete(catalog, receipt.id)
		next, err := prepareRepositoryProjectWrite(project, catalog)
		if err != nil {
			return err
		}
		if removeSource {
			next, _, err = clearRepositoryDefaultSettings(next, receipt.id)
			if err != nil {
				return err
			}
		}
		query := "UPDATE " + r.projects.projects + " SET repositories=?,settings=?,repository_transfer=?,project_version=?,operation_id=?,updated_at=?" +
			" WHERE project_id=? IF project_version=? AND operation_id=?"
		applied, err := r.projects.commitProject(ctx, next, query, next.repositories, next.settings, "", next.version, next.operation, next.updated,
			project.id, project.version, project.operation)
		if applied || err != nil {
			return err
		}
	}
	return repositoryTransferConflict()
}

// verifyStagedRepositoryTransfer independently checks both exact acquired
// locks and the staged destination before switching directory authority.
func (r *RepositoriesRepo) verifyStagedRepositoryTransfer(ctx context.Context, receipt repositoryDirectoryRow,
	plan repositoryTransfer, actor repositorystore.Actor,
) error {
	if _, err := r.lockedRepositoryTransferProject(ctx, receipt, plan.SourceProject, actor); err != nil {
		return err
	}
	project, err := r.lockedRepositoryTransferProject(ctx, receipt, receipt.projectID, actor)
	if err != nil {
		return err
	}
	catalog, err := readRepositoryCatalog(project)
	if err != nil {
		return err
	}
	staged, found := catalog[receipt.id]
	if !found || staged.Deleted || staged.Scope != receipt.scope || !sameRepositoryDefinition(staged.Definition, plan.Destination) {
		return repositoryTransferConflict()
	}
	return nil
}
