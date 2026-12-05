// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnRefs reads branch authority and receipts within the verified source snapshot.
func (s *Schema) WithVerifiedMongoReturnRefs(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnRefs) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		repositories, err := readMongoReturnRepositories(ctx, tx, tenant)
		if err != nil {
			return err
		}
		receipts, err := readMongoReturnReceipts(ctx, tx, tenant, `(`+returnRepositoryReceiptPredicate+` OR `+returnRefPolicyReceiptPredicate+` OR `+returnRepositoryLinkReceiptPredicate+`)`)
		if err != nil {
			return err
		}
		return consume(ctx, storage.MongoReturnRefs{Source: source, Repositories: repositories, Receipts: receipts})
	})
}

type mongoReturnRepositoryKey struct {
	Project, Repository string
}

func readMongoReturnRepositories(ctx context.Context, tx pgx.Tx, tenant string) ([]storage.MongoReturnRepositoryRef, error) {
	inventories, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,repository_id,version,default_branch,branches,observed_at
		FROM mantis.repository_branch_inventories WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",repository_id COLLATE "C"`,
		func(row pgx.CollectableRow) (storage.MongoReturnRepositoryRef, error) {
			inventory := &storage.RuntimeBranchInventory{}
			out := storage.MongoReturnRepositoryRef{RuntimeArchiveRepositoryRefs: storage.RuntimeArchiveRepositoryRefs{Inventory: inventory}}
			err := row.Scan(&out.Project, &out.RepositoryID, &inventory.Version, &inventory.DefaultBranch, &inventory.Branches, &inventory.ObservedAt)
			return out, err
		})
	if err != nil {
		return nil, err
	}
	policies, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,repository_id,version,mode
		FROM mantis.repository_ref_policies WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",repository_id COLLATE "C"`,
		func(row pgx.CollectableRow) (storage.MongoReturnRepositoryRef, error) {
			policy := &storage.RuntimeRefPolicy{Grants: make(map[string][]string)}
			out := storage.MongoReturnRepositoryRef{RuntimeArchiveRepositoryRefs: storage.RuntimeArchiveRepositoryRefs{Policy: policy}}
			err := row.Scan(&out.Project, &out.RepositoryID, &policy.Version, &policy.Mode)
			return out, err
		})
	if err != nil {
		return nil, err
	}
	index := make(map[mongoReturnRepositoryKey]int, len(inventories)+len(policies))
	for i, ref := range inventories {
		index[mongoReturnRepositoryKey{ref.Project, ref.RepositoryID}] = i
	}
	for _, entry := range policies {
		key := mongoReturnRepositoryKey{entry.Project, entry.RepositoryID}
		if i, ok := index[key]; ok {
			inventories[i].Policy = entry.Policy
		} else {
			index[key] = len(inventories)
			inventories = append(inventories, entry)
		}
	}
	if err := readMongoReturnRefGrants(ctx, tx, tenant, inventories, index); err != nil {
		return nil, err
	}
	return inventories, nil
}

func readMongoReturnRefGrants(ctx context.Context, tx pgx.Tx, tenant string, refs []storage.MongoReturnRepositoryRef,
	index map[mongoReturnRepositoryKey]int) error {
	rows, err := tx.Query(ctx, `SELECT project_id,repository_id,agent_id,branch FROM mantis.repository_ref_grants WHERE tenant_id=$1
		ORDER BY project_id COLLATE "C",repository_id COLLATE "C",agent_id COLLATE "C",branch COLLATE "C"`, tenant)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var key mongoReturnRepositoryKey
		var actor, branch string
		if err := rows.Scan(&key.Project, &key.Repository, &actor, &branch); err != nil {
			return err
		}
		i, ok := index[key]
		if !ok || refs[i].Policy == nil {
			return claimFault("SOURCE_MISMATCH", "The PostgreSQL return branch grant has no repository policy.")
		}
		policy := refs[i].Policy
		policy.Grants[actor] = append(policy.Grants[actor], branch)
	}
	return rows.Err()
}
