// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const runtimeGraphSourceGrant = `EXISTS (SELECT 1 FROM mantis.repository_graph_builds b
	JOIN mantis.repository_ref_grants g ON (g.tenant_id,g.project_id,g.repository_id,g.branch)=(b.tenant_id,b.project_id,b.repository_id,b.branch)
	WHERE (b.tenant_id,b.project_id,b.repository_id,b.snapshot_id)=(s.tenant_id,s.project_id,s.repository_id,s.id) AND g.agent_id=$6)`

func (s *Schema) RuntimeGraphStatus(ctx context.Context, ref storage.RuntimeRepositoryRef, credential, branch, commit string) (storage.GraphStatus, error) {
	var out storage.GraphStatus
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		access, err := runtimeGraphReadAccess(ctx, tx, ref, credential)
		if err != nil {
			return err
		}
		inventory, err := readRuntimeBranchInventory(ctx, tx, ref)
		if err != nil {
			return err
		}
		if commit != "" {
			out, err = runtimeCommitGraphStatus(ctx, tx, ref, access, commit)
		} else {
			out, err = runtimeBranchGraphStatus(ctx, tx, ref, inventory, access, branch)
		}
		return err
	})
	return out, err
}

func runtimeGraphReadAccess(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, credential string) (runtimeRefVisibility, error) {
	actor, _, err := runtimeProjectReader(ctx, tx, ref.ProjectKey, credential)
	if err != nil {
		return runtimeRefVisibility{}, err
	}
	return readRuntimeRefVisibility(ctx, tx, ref, actor)
}

func runtimeBranchGraphStatus(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, inventory storage.RuntimeBranchInventory, access runtimeRefVisibility, branch string) (storage.GraphStatus, error) {
	if branch == "" {
		branch = inventory.DefaultBranch
	}
	out := storage.GraphStatus{RepositoryRef: graphRepositoryRef(ref), Branch: branch, InventoryVersion: inventory.Version}
	if branch == "" {
		out.State = "no_default"
		if inventory.Version == 0 {
			out.State = "unobserved"
		}
		return out, nil
	}
	if err := checkRuntimeGraphRef(access, branch); err != nil {
		return storage.GraphStatus{}, err
	}
	out.RemoteHead = graphBranchHead(inventory, branch)
	if out.RemoteHead == "" {
		return storage.GraphStatus{}, claimFault("NOT_FOUND", "Branch not found in the current inventory.")
	}
	out.State = "pending"
	build, id, err := runtimeGraphTarget(ctx, tx, ref, branch)
	if err != nil || build == nil {
		return out, err
	}
	if build.Commit == out.RemoteHead && (build.State != "ready" || id == build.SnapshotID) {
		out.State, out.FailureCode = build.State, build.FailureCode
	}
	if id != "" {
		snapshot, _, err := readRuntimeGraphSnapshot(ctx, tx, ref, id)
		if err != nil {
			return out, err
		}
		out.Snapshot = &snapshot
		out.Stale = snapshot.Commit != out.RemoteHead || snapshot.Profile != build.Profile
	}
	return out, nil
}

func checkRuntimeGraphRef(access runtimeRefVisibility, branch string) error {
	if access.restricted && !access.branches[branch] {
		return claimFault("FORBIDDEN", "This Agent does not have access to the requested Git ref.")
	}
	return nil
}

func runtimeCommitGraphStatus(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, access runtimeRefVisibility, commit string) (storage.GraphStatus, error) {
	out := storage.GraphStatus{RepositoryRef: graphRepositoryRef(ref), State: "not_indexed"}
	snapshot, _, err := scanRuntimeGraphSnapshot(tx.QueryRow(ctx, `SELECT `+graphSnapshotFields+` FROM mantis.repository_graph_snapshots s
		WHERE s.tenant_id=$1 AND s.project_id=$2 AND s.repository_id=$3 AND s.commit_oid=$4
		AND (NOT $5 OR `+runtimeGraphSourceGrant+`) ORDER BY s.created_at DESC,s.id DESC LIMIT 1`,
		ref.Tenant, ref.Project, ref.RepositoryID, commit, access.restricted, access.agent))
	if errors.Is(err, pgx.ErrNoRows) {
		return out, nil
	}
	if err == nil {
		out.Snapshot, out.State = &snapshot, "ready"
	}
	return out, err
}

func (s *Schema) CheckRuntimeGraphAccess(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus) error {
	return taskCommand(ctx, s.pool, func(tx pgx.Tx) error { return checkRuntimeGraphAccess(ctx, tx, ref, credential, status) })
}

func checkRuntimeGraphAccess(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus) error {
	if status.Snapshot == nil || !storage.ValidRuntimeIdentifier(status.Snapshot.ID) ||
		(status.RepositoryRef != (storage.RepositoryRef{}) && status.RepositoryRef != graphRepositoryRef(ref)) ||
		(status.Branch != "" && !storage.ValidRepositoryBranch(status.Branch)) {
		return claimFault("VALIDATION", "Select an existing repository graph snapshot.")
	}
	access, err := runtimeGraphReadAccess(ctx, tx, ref, credential)
	if err != nil {
		return err
	}
	if status.Branch != "" {
		if err := checkRuntimeGraphRef(access, status.Branch); err != nil {
			return err
		}
		inventory, err := readRuntimeBranchInventory(ctx, tx, ref)
		if err != nil {
			return err
		}
		if graphBranchHead(inventory, status.Branch) == "" {
			return claimFault("FORBIDDEN", "The selected graph branch is no longer available.")
		}
	}
	var commit, version, config, digest string
	err = tx.QueryRow(ctx, `SELECT s.commit_oid,s.indexer_version,s.config_sha256,s.content_sha256 FROM mantis.repository_graph_snapshots s
		WHERE s.tenant_id=$1 AND s.project_id=$2 AND s.repository_id=$3 AND s.id=$4
		AND (NOT $5 OR `+runtimeGraphSourceGrant+`)
		AND ($7='' OR EXISTS (SELECT 1 FROM mantis.repository_graph_builds b
			WHERE (b.tenant_id,b.project_id,b.repository_id,b.snapshot_id)=(s.tenant_id,s.project_id,s.repository_id,s.id) AND b.branch=$7))`,
		ref.Tenant, ref.Project, ref.RepositoryID, status.Snapshot.ID, access.restricted, access.agent, status.Branch).
		Scan(&commit, &version, &config, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("FORBIDDEN", "The selected graph snapshot is not available to this Agent or branch.")
	}
	if err == nil && (status.Snapshot.Commit != commit || status.Snapshot.IndexerVersion != version ||
		status.Snapshot.IndexConfigSHA256 != config || status.Snapshot.ContentSHA256 != digest) {
		return claimFault("CONFLICT", "The selected graph snapshot no longer matches its published metadata.")
	}
	return err
}

func (s *Schema) RuntimeGraphArtifact(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, status storage.GraphStatus) ([]byte, error) {
	if err := s.requireGraphBlobs(); err != nil {
		return nil, err
	}
	var raw []byte
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		if err := lockGraphUse(ctx, tx); err != nil {
			return err
		}
		if err := checkRuntimeGraphAccess(ctx, tx, ref, credential, status); err != nil {
			return err
		}
		snapshot, object, err := readRuntimeGraphSnapshot(ctx, tx, ref, status.Snapshot.ID)
		if err != nil {
			return err
		}
		keys, err := s.runtimeGraphKeys(ctx, tx, ref.ProjectKey, false)
		if err != nil {
			return err
		}
		raw, err = s.openRuntimeGraphBlob(ctx, ref, keys, snapshot, object)
		if err != nil {
			return err
		}
		return checkRuntimeGraphAccess(ctx, tx, ref, credential, status)
	})
	if err != nil {
		clear(raw)
		return nil, err
	}
	return raw, err
}
