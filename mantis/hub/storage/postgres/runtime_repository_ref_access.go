// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"slices"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type runtimeRefVisibility struct {
	agent      string
	restricted bool
	branches   map[string]bool
}

func readRuntimeRefVisibility(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, actor storage.RuntimeActor) (runtimeRefVisibility, error) {
	access := runtimeRefVisibility{agent: actor.ID}
	if actor.Owner {
		return access, nil
	}
	var mode string
	var branches []string
	err := tx.QueryRow(ctx, `SELECT mode,ARRAY(SELECT g.branch FROM mantis.repository_ref_grants g
		WHERE (g.tenant_id,g.project_id,g.repository_id)=(p.tenant_id,p.project_id,p.repository_id) AND g.agent_id=$4)
		FROM mantis.repository_ref_policies p WHERE p.tenant_id=$1 AND p.project_id=$2 AND p.repository_id=$3`,
		ref.Tenant, ref.Project, ref.RepositoryID, actor.ID).Scan(&mode, &branches)
	if errors.Is(err, pgx.ErrNoRows) {
		return access, nil
	}
	if err != nil || mode == "project" {
		return access, err
	}
	access.restricted = true
	access.branches = make(map[string]bool, len(branches))
	for _, branch := range branches {
		access.branches[branch] = true
	}
	return access, nil
}

func (s *Schema) ReadRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string) (storage.RuntimeRefPolicy, error) {
	var out storage.RuntimeRefPolicy
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, ref.ProjectKey, credential)
		if err != nil {
			return err
		}
		if !actor.Owner {
			return claimFault("FORBIDDEN", "Owner permission is required.")
		}
		out, err = readRuntimeRefPolicy(ctx, tx, ref)
		return err
	})
	return out, err
}

func readRuntimeRefPolicy(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef) (storage.RuntimeRefPolicy, error) {
	out := storage.RuntimeRefPolicy{Grants: map[string][]string{}}
	err := tx.QueryRow(ctx, `SELECT COALESCE(p.version,0),COALESCE(p.mode,'project')
		FROM mantis.repository_bindings b LEFT JOIN mantis.repository_ref_policies p
		ON (p.tenant_id,p.project_id,p.repository_id)=(b.tenant_id,b.project_id,b.id)
		WHERE b.tenant_id=$1 AND b.project_id=$2 AND b.id=$3`, ref.Tenant, ref.Project, ref.RepositoryID).
		Scan(&out.Version, &out.Mode)
	if errors.Is(err, pgx.ErrNoRows) {
		return out, claimFault("NOT_FOUND", "Repository binding not found in the project.")
	}
	if err != nil || out.Mode == "project" {
		return out, err
	}
	rows, err := tx.Query(ctx, `SELECT agent_id,branch FROM mantis.repository_ref_grants
		WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3`, ref.Tenant, ref.Project, ref.RepositoryID)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var agent, branch string
		if err := rows.Scan(&agent, &branch); err != nil {
			return out, err
		}
		out.Grants[agent] = append(out.Grants[agent], branch)
	}
	for _, branches := range out.Grants {
		slices.Sort(branches)
	}
	return out, rows.Err()
}

func (s *Schema) ReplaceRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, policy storage.RuntimeRefPolicy) (storage.RuntimeRefPolicy, error) {
	return s.ApplyRuntimeRefPolicy(ctx, ref, credential, storage.RefPolicyCommand{Policy: policy})
}

func (s *Schema) ApplyRuntimeRefPolicy(ctx context.Context, ref storage.RuntimeRepositoryRef, credential string, command storage.RefPolicyCommand) (storage.RuntimeRefPolicy, error) {
	return s.applyRuntimeRefPolicyOn(ctx, s.pool, ref, credential, command)
}

func (s *Schema) applyRuntimeRefPolicyOn(ctx context.Context, writer transactionStarter, ref storage.RuntimeRepositoryRef, credential string, command storage.RefPolicyCommand) (storage.RuntimeRefPolicy, error) {
	var out storage.RuntimeRefPolicy
	fingerprint, err := command.Fingerprint(ref.RepositoryID)
	if err != nil {
		return out, err
	}
	key := command.ReceiptKey(ref.Project)
	policy := command.Policy
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockReviewActor(ctx, tx, ref.ProjectKey, credential, true)
		if err != nil {
			return err
		}
		current, err := readRuntimeRefPolicy(ctx, tx, ref)
		if err != nil {
			return err
		}
		receipts := commandReceipts{tx: tx, tenant: ref.Tenant}
		saved, found, err := storage.FindRefPolicyReceipt(ctx, receipts, key, ref.RepositoryID, fingerprint)
		if err != nil || found {
			out = saved
			return err
		}
		if current.Version != policy.Version {
			return claimFault("VERSION_CONFLICT", "Repository ref policy changed. Inspect it before replacing grants.")
		}
		version := current.Version + 1
		if _, err := tx.Exec(ctx, `INSERT INTO mantis.repository_ref_policies(tenant_id,project_id,repository_id,version,mode) VALUES($1,$2,$3,$4,$5)
			ON CONFLICT (tenant_id,project_id,repository_id) DO UPDATE SET version=excluded.version,mode=excluded.mode`,
			ref.Tenant, ref.Project, ref.RepositoryID, version, policy.Mode); err != nil {
			return err
		}
		if err := replaceRuntimeRefGrants(ctx, tx, ref, policy.Grants); err != nil {
			return err
		}
		if _, err := appendTaskEvent(ctx, tx, ref.ProjectKey, "", actor.id, "repository.refs.permission", policy.Mode, now); err != nil {
			return err
		}
		out, err = readRuntimeRefPolicy(ctx, tx, ref)
		if err != nil {
			return err
		}
		return storage.SaveRefPolicyReceipt(ctx, receipts, key, ref.RepositoryID, fingerprint, out)
	})
	return recoverProjectOwnerCommand(ctx, s, ref.ProjectKey, credential, command.RequestID, out, err, func(tx pgx.Tx) (storage.RuntimeRefPolicy, error) {
		receipts := commandReceipts{tx, ref.Tenant}
		return requireTaskCommandReceipt(storage.FindRefPolicyReceipt(ctx, receipts, key, ref.RepositoryID, fingerprint))
	})
}

func replaceRuntimeRefGrants(ctx context.Context, tx pgx.Tx, ref storage.RuntimeRepositoryRef, grants map[string][]string) error {
	if _, err := tx.Exec(ctx, `DELETE FROM mantis.repository_ref_grants WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3`,
		ref.Tenant, ref.Project, ref.RepositoryID); err != nil {
		return err
	}
	for agent, branches := range grants {
		result, err := tx.Exec(ctx, `INSERT INTO mantis.repository_ref_grants(tenant_id,project_id,repository_id,agent_id,branch)
			SELECT g.tenant_id,g.project_id,$3,g.agent_id,b.branch FROM mantis.project_grants g CROSS JOIN unnest($5::text[]) AS b(branch)
			WHERE g.tenant_id=$1 AND g.project_id=$2 AND g.agent_id=$4 AND g.enabled`, ref.Tenant, ref.Project, ref.RepositoryID, agent, branches)
		if err != nil {
			return err
		}
		if result.RowsAffected() == 0 {
			return claimFault("VALIDATION", "Ref grants must refer to Agents in this project.")
		}
	}
	return nil
}
