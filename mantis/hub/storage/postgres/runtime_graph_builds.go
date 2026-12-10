// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeGraphCatalog = (*Schema)(nil)

const runtimeGraphBuildFields = `b.branch,b.commit_oid,b.indexer_version,b.config_sha256,b.state,COALESCE(b.snapshot_id,''),b.failure_code`

func (s *Schema) PrepareRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, in storage.GraphBuildInput) (storage.GraphBuild, error) {
	return s.prepareRuntimeGraphOn(ctx, s.pool, ref, credential, in)
}

func (s *Schema) prepareRuntimeGraphOn(ctx context.Context, writer transactionStarter, ref storage.RuntimeRepositoryRef, credential string, in storage.GraphBuildInput) (storage.GraphBuild, error) {
	if err := s.requireGraphBlobs(); err != nil {
		return storage.GraphBuild{}, err
	}
	if in.RequestID != "" && in.RepositoryRef != graphRepositoryRef(ref) {
		return storage.GraphBuild{}, claimFault("VALIDATION", "Supply the project and repository for this build.")
	}
	return runGraphOwnerReceipt(ctx, s, writer, ref.ProjectKey, credential, in.RequestID, false, func(tx pgx.Tx, owner reviewActor, now time.Time, replayOnly bool) (storage.GraphBuild, error) {
		var receipts storage.ReceiptWriter = commandReceipts{tx, ref.Tenant}
		if replayOnly {
			receipts = requiredCommandReceipt{commandReceipts{tx, ref.Tenant}}
		}
		return in.Record(ctx, receipts, func(input storage.GraphBuildInput) (storage.GraphBuild, error) {
			inventory, err := readRuntimeBranchInventory(ctx, tx, ref)
			if err != nil {
				return storage.GraphBuild{}, err
			}
			if input.Branch == "" {
				input.Branch = inventory.DefaultBranch
			}
			commit := graphBranchHead(inventory, input.Branch)
			if commit == "" {
				return storage.GraphBuild{}, claimFault("NOT_FOUND", "The branch has no observed Git commit.")
			}
			if input.ExpectedCommit != "" && input.ExpectedCommit != commit {
				return storage.GraphBuild{}, claimFault("VERSION_CONFLICT", "The branch head changed. Inspect the new commit before indexing.")
			}
			current, snapshotID, err := runtimeGraphTarget(ctx, tx, ref, input.Branch)
			if err != nil {
				return storage.GraphBuild{}, err
			}
			var prepared storage.GraphBuild
			if current != nil && current.Commit == commit && current.Profile == input.Profile && current.State != "failed" {
				if current.State != "ready" || current.SnapshotID == snapshotID {
					return *current, nil
				}
				prepared = *current
				_, err = tx.Exec(ctx, `UPDATE mantis.repository_graph_targets SET current_snapshot_id=$5
					WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND branch=$4`,
					ref.Tenant, ref.Project, ref.RepositoryID, input.Branch, current.SnapshotID)
			} else {
				input.ExpectedCommit = ""
				prepared, err = startRuntimeGraphBuild(ctx, tx, ref, input, commit, now)
			}
			if err == nil && in.RequestID != "" {
				_, err = appendTaskEvent(ctx, tx, ref.ProjectKey, "", owner.id, storage.GraphBuildPreparedEvent, prepared.State, now)
			}
			return prepared, err
		})
	})
}

func startRuntimeGraphBuild(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, input storage.GraphBuildInput, commit string, now time.Time) (storage.GraphBuild, error) {
	out := storage.GraphBuild{GraphBuildInput: input, ID: generateTaskToken("graphjob_"), Commit: commit, State: "building"}
	if snapshot, _, err := readRuntimeGraphSnapshot(ctx, tx, ref, graphSnapshotID(ref, out)); err == nil {
		out.State, out.SnapshotID = "ready", snapshot.ID
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.repository_graph_builds
		(tenant_id,project_id,repository_id,id,branch,commit_oid,indexer_version,config_sha256,state,snapshot_id,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,NULLIF($10,''),$11)`, ref.Tenant, ref.Project, ref.RepositoryID, out.ID,
		out.Branch, out.Commit, out.IndexerVersion, out.IndexConfigSHA256, out.State, out.SnapshotID, now); err != nil {
		return out, err
	}
	_, err := tx.Exec(ctx, `INSERT INTO mantis.repository_graph_targets AS t
		(tenant_id,project_id,repository_id,branch,desired_build_id,current_snapshot_id) VALUES($1,$2,$3,$4,$5,NULLIF($6,''))
		ON CONFLICT(tenant_id,project_id,repository_id,branch) DO UPDATE SET desired_build_id=excluded.desired_build_id,
		current_snapshot_id=COALESCE(excluded.current_snapshot_id,t.current_snapshot_id)`,
		ref.Tenant, ref.Project, ref.RepositoryID, out.Branch, out.ID, out.SnapshotID)
	return out, err
}

func runtimeGraphTarget(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, branch string) (*storage.GraphBuild, string, error) {
	var snapshot string
	build := storage.GraphBuild{GraphBuildInput: storage.GraphBuildInput{RepositoryRef: graphRepositoryRef(ref)}}
	err := tx.QueryRow(ctx, `SELECT b.id,`+runtimeGraphBuildFields+`,COALESCE(t.current_snapshot_id,'')
		FROM mantis.repository_graph_targets t JOIN mantis.repository_graph_builds b
		ON (b.tenant_id,b.project_id,b.repository_id,b.id)=(t.tenant_id,t.project_id,t.repository_id,t.desired_build_id)
		WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.repository_id=$3 AND t.branch=$4`,
		ref.Tenant, ref.Project, ref.RepositoryID, branch).Scan(&build.ID, &build.Branch, &build.Commit, &build.IndexerVersion,
		&build.IndexConfigSHA256, &build.State, &build.SnapshotID, &build.FailureCode, &snapshot)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "", nil
	}
	return &build, snapshot, err
}

func (s *Schema) ReadRuntimeGraphBuild(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, id string) (storage.GraphBuild, error) {
	var out storage.GraphBuild
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, ref.ProjectKey, credential)
		if err != nil {
			return err
		}
		if !actor.Owner {
			return claimFault("FORBIDDEN", "Owner permission is required.")
		}
		out, err = readRuntimeGraphBuild(ctx, tx, ref, id)
		return err
	})
	return out, err
}

func readRuntimeGraphBuild(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, id string) (storage.GraphBuild, error) {
	out := storage.GraphBuild{ID: id, GraphBuildInput: storage.GraphBuildInput{RepositoryRef: graphRepositoryRef(ref)}}
	err := tx.QueryRow(ctx, `SELECT `+runtimeGraphBuildFields+` FROM mantis.repository_graph_builds b
		WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND id=$4`, ref.Tenant, ref.Project, ref.RepositoryID, id).
		Scan(&out.Branch, &out.Commit, &out.IndexerVersion, &out.IndexConfigSHA256, &out.State, &out.SnapshotID, &out.FailureCode)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "Graph build not found in this repository.")
	}
	return out, err
}

func (s *Schema) FailRuntimeGraph(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, id string, in storage.GraphBuildFailure) (storage.GraphBuild, error) {
	return s.failRuntimeGraphOn(ctx, s.pool, ref, credential, id, in)
}

func (s *Schema) failRuntimeGraphOn(ctx context.Context, writer transactionStarter, ref storage.RuntimeRepositoryRef, credential, id string, in storage.GraphBuildFailure) (storage.GraphBuild, error) {
	return runGraphOwnerReceipt(ctx, s, writer, ref.ProjectKey, credential, in.RequestID, false, func(tx pgx.Tx, owner reviewActor, now time.Time, replayOnly bool) (storage.GraphBuild, error) {
		var receipts storage.ReceiptWriter = commandReceipts{tx, ref.Tenant}
		if replayOnly {
			receipts = requiredCommandReceipt{commandReceipts{tx, ref.Tenant}}
		}
		return in.Record(ctx, receipts, graphRepositoryRef(ref), id, func() (storage.GraphBuild, error) {
			changed, err := tx.Exec(ctx, `UPDATE mantis.repository_graph_builds SET state='failed',failure_code=$5
				WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND id=$4 AND state='building'`,
				ref.Tenant, ref.Project, ref.RepositoryID, id, in.Code)
			if err != nil {
				return storage.GraphBuild{}, err
			}
			if changed.RowsAffected() == 1 && in.RequestID != "" {
				if _, err := appendTaskEvent(ctx, tx, ref.ProjectKey, "", owner.id, storage.GraphBuildFailedEvent, "failed", now); err != nil {
					return storage.GraphBuild{}, err
				}
			}
			return readRuntimeGraphBuild(ctx, tx, ref, id)
		})
	})
}

// A graph receipt is committed metadata. Only publishing new object references
// needs the maintenance lock, acquired before the project lock.
func runGraphOwnerReceipt[T any](ctx context.Context, s *Schema, writer transactionStarter, key storage.ProjectKey, credential, request string,
	publishesObject bool, record func(pgx.Tx, reviewActor, time.Time, bool) (T, error),
) (T, error) {
	return runProjectReceiptCommand(ctx, s.pool, writer, request, func(tx pgx.Tx, replayOnly bool) (T, error) {
		var zero T
		if publishesObject && !replayOnly {
			if err := lockGraphUse(ctx, tx); err != nil {
				return zero, err
			}
		}
		actor, expiry, err := lockReviewAuthority(ctx, tx, key, credential, true)
		if err != nil {
			return zero, err
		}
		now, err := projectReceiptCommandClock(ctx, tx, key, expiry, replayOnly)
		if err != nil {
			return zero, err
		}
		return record(tx, actor, now, replayOnly)
	})
}

func graphRepositoryRef(ref storage.RuntimeRepositoryRef) storage.RepositoryRef {
	return storage.RepositoryRef{Project: ref.Project, RepositoryID: ref.RepositoryID}
}

func graphBranchHead(inventory storage.RuntimeBranchInventory, branch string) string {
	for _, candidate := range inventory.Branches {
		if candidate.Name == branch {
			return candidate.Commit
		}
	}
	return ""
}
