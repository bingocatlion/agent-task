// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func (s *Schema) ReadRuntimeBranchInventory(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (storage.RuntimeBranchInventory, error) {
	var out storage.RuntimeBranchInventory
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, ref.ProjectKey, credential)
		if err != nil {
			return err
		}
		out, err = readRuntimeBranchInventory(ctx, tx, ref)
		if err != nil || actor.Owner {
			return err
		}
		access, err := readRuntimeRefVisibility(ctx, tx, ref, actor)
		if err != nil || !access.restricted {
			return err
		}
		out.Branches = slices.DeleteFunc(out.Branches, func(b storage.RepositoryBranch) bool { return !access.branches[b.Name] })
		if !access.branches[out.DefaultBranch] {
			out.DefaultBranch = ""
		}
		return nil
	})
	return out, err
}

func readRuntimeBranchInventory(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef) (storage.RuntimeBranchInventory, error) {
	var out storage.RuntimeBranchInventory
	err := tx.QueryRow(ctx, `SELECT COALESCE(i.version,0),COALESCE(i.default_branch,''),COALESCE(i.branches,'[]'::jsonb),i.observed_at
		FROM mantis.repository_bindings b LEFT JOIN mantis.repository_branch_inventories i
		ON (i.tenant_id,i.project_id,i.repository_id)=(b.tenant_id,b.project_id,b.id)
		WHERE b.tenant_id=$1 AND b.project_id=$2 AND b.id=$3`, ref.Tenant, ref.Project, ref.RepositoryID).
		Scan(&out.Version, &out.DefaultBranch, &out.Branches, &out.ObservedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "Repository binding not found in the project.")
	}
	if out.ObservedAt != nil {
		at := out.ObservedAt.UTC()
		out.ObservedAt = &at
	}
	return out, err
}

func (s *Schema) PublishRuntimeBranchInventory(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, expected int64, defaultBranch string, branches []storage.RepositoryBranch) (storage.RuntimeBranchInventory, error) {
	return s.PublishRuntimeBranchObservation(ctx, ref, credential, storage.BranchInventoryCommand{
		ExpectedVersion: expected, DefaultBranch: defaultBranch, Branches: branches})
}

// PublishRuntimeBranchObservation atomically commits the observed inventory and any request receipt.
func (s *Schema) PublishRuntimeBranchObservation(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, in storage.BranchInventoryCommand) (storage.RuntimeBranchInventory, error) {
	return s.publishRuntimeBranchObservationOn(ctx, s.pool, ref, credential, in)
}

func (s *Schema) publishRuntimeBranchObservationOn(ctx context.Context, writer transactionStarter, ref storage.RuntimeRepositoryRef, credential string, in storage.BranchInventoryCommand) (storage.RuntimeBranchInventory, error) {
	var out storage.RuntimeBranchInventory
	cmd, err := in.Prepare(ref.RepositoryID)
	if err != nil {
		return out, err
	}
	key := cmd.ReceiptKey(ref.Project)
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockReviewActor(ctx, tx, ref.ProjectKey, credential, true)
		if err != nil {
			return err
		}
		current, err := readRuntimeBranchInventory(ctx, tx, ref)
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: ref.Tenant}
		saved, found, err := storage.FindBranchInventoryReceipt(ctx, receipts, key, ref.RepositoryID, cmd.Fingerprint)
		if err != nil || found {
			out = saved
			return err
		}
		if current.Version != cmd.ExpectedVersion {
			return claimFault("VERSION_CONFLICT", "The inventory changed after collection began. Refresh and collect refs again.")
		}
		at := now.UTC().Truncate(time.Millisecond)
		out = storage.RuntimeBranchInventory{Version: current.Version + 1, DefaultBranch: cmd.DefaultBranch, Branches: cmd.Branches, ObservedAt: &at}
		_, err = tx.Exec(ctx, `INSERT INTO mantis.repository_branch_inventories(tenant_id,project_id,repository_id,version,default_branch,branches,observed_at)
			VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT (tenant_id,project_id,repository_id) DO UPDATE
			SET version=excluded.version,default_branch=excluded.default_branch,branches=excluded.branches,observed_at=excluded.observed_at`,
			ref.Tenant, ref.Project, ref.RepositoryID, out.Version, out.DefaultBranch, out.Branches, at)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `DELETE FROM mantis.repository_graph_targets t USING mantis.repository_branch_inventories i
			WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.repository_id=$3
			AND (i.tenant_id,i.project_id,i.repository_id)=(t.tenant_id,t.project_id,t.repository_id)
			AND NOT EXISTS (SELECT 1 FROM jsonb_array_elements(i.branches) AS item(ref) WHERE item.ref->>'name'=t.branch)`,
			ref.Tenant, ref.Project, ref.RepositoryID)
		if err != nil || key.RequestID == "" {
			return err
		}
		if err := storage.SaveBranchInventoryReceipt(ctx, receipts, key, ref.RepositoryID, cmd.Fingerprint, out); err != nil {
			return err
		}
		_, err = appendTaskEvent(ctx, tx, ref.ProjectKey, "", actor.id, "repository_branches_observed", "", now)
		return err
	})
	return recoverProjectOwnerCommand(ctx, s, ref.ProjectKey, credential, in.RequestID, out, err, func(tx pgx.Tx) (storage.RuntimeBranchInventory, error) {
		receipts := commandReceipts{tx, ref.Tenant}
		return requireTaskCommandReceipt(storage.FindBranchInventoryReceipt(ctx, receipts, key, ref.RepositoryID, cmd.Fingerprint))
	})
}
