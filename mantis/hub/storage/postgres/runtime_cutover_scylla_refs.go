// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/json"
	"maps"
	"slices"

	"mantis.local/mantis/hub/storage"
)

func scyllaStageRepositoryRefs(image storage.RuntimeArchive) ([]storage.CutoverTable, error) {
	tables, _, err := runtimeStageRepositoryRefs(image)
	return tables, err
}

// runtimeStageRepositoryRefs prepares the native repository relations and their receipt batches.
func runtimeStageRepositoryRefs(image storage.RuntimeArchive) ([]storage.CutoverTable, map[string]int64, error) {
	var inventories, policies, grants [][]any
	for _, project := range image.Projects {
		for _, ref := range project.RepositoryRefs {
			if inventory := ref.Inventory; inventory != nil {
				branches, err := json.Marshal(inventory.Branches)
				if err != nil {
					return nil, nil, err
				}
				inventories = append(inventories, []any{image.Tenant, project.Project.ID, ref.RepositoryID, inventory.Version,
					inventory.DefaultBranch, branches, inventory.ObservedAt})
			}
			if policy := ref.Policy; policy != nil {
				policies = append(policies, []any{image.Tenant, project.Project.ID, ref.RepositoryID, policy.Version, policy.Mode})
				for _, agent := range slices.Sorted(maps.Keys(policy.Grants)) {
					for _, branch := range policy.Grants[agent] {
						grants = append(grants, []any{image.Tenant, project.Project.ID, ref.RepositoryID, agent, branch})
					}
				}
			}
		}
	}
	tables := []storage.CutoverTable{
		scyllaStageTable("repository_branch_inventories", "project_id repository_id version default_branch branches observed_at", inventories),
		scyllaStageTable("repository_ref_policies", "project_id repository_id version mode", policies),
		scyllaStageTable("repository_ref_grants", "project_id repository_id agent_id branch", grants),
	}
	counts := map[string]int64{"repository_branch_inventories": int64(len(inventories)),
		"repository_ref_policies": int64(len(policies)), "repository_ref_grants": int64(len(grants))}
	var branchReceipts, linkReceipts, policyReceipts, graphReceipts, graphBuildReceipts [][]any
	for _, receipt := range image.RepositoryReceipts {
		row := []any{image.Tenant, receipt.Project, receipt.Principal, receipt.Kind, receipt.RequestID,
			receipt.Receipt.Fingerprint, receipt.Receipt.CredentialFingerprint, receipt.Receipt.Body}
		switch receipt.Kind {
		case storage.RefPolicyKind:
			policyReceipts = append(policyReceipts, row)
		case storage.RepositoryLinkKind:
			linkReceipts = append(linkReceipts, row)
		case storage.GraphPublicationKind:
			graphReceipts = append(graphReceipts, row)
		case storage.GraphPrepareKind, storage.GraphFailureKind:
			if err := storage.ValidateGraphBuildReceipt(receipt.CommandKey, receipt.Receipt); err != nil {
				return nil, nil, err
			}
			graphBuildReceipts = append(graphBuildReceipts, row)
		default:
			branchReceipts = append(branchReceipts, row)
		}
	}
	const receiptColumns = "project_id principal_id kind request_id fingerprint credential_fingerprint body"
	for _, batch := range []struct {
		name string
		rows [][]any
	}{
		{"repository_command_receipts", branchReceipts},
		{"repository_link_receipts", linkReceipts},
		{"repository_ref_policy_receipts", policyReceipts},
		{"graph_publication_receipts", graphReceipts},
		{"graph_build_receipts", graphBuildReceipts},
	} {
		if len(batch.rows) == 0 {
			continue
		}
		table := scyllaStageTable(batch.name, receiptColumns, batch.rows)
		table.Relation = "command_receipts"
		tables = append(tables, table)
		counts[batch.name] = int64(len(batch.rows))
	}
	return tables, counts, nil
}

func runtimeStageGraphBuilds(image storage.RuntimeArchive) ([]storage.CutoverTable, map[string]int64) {
	var builds, targets [][]any
	for _, project := range image.Projects {
		for _, row := range project.GraphBuilds {
			builds = append(builds, []any{image.Tenant, project.Project.ID, row.RepositoryID, row.ID, row.Branch,
				row.Commit, row.IndexerVersion, row.IndexConfigSHA256, row.State, scyllaOptionalText(row.SnapshotID), row.FailureCode, row.CreatedAt})
		}
		for _, target := range project.GraphTargets {
			targets = append(targets, []any{image.Tenant, project.Project.ID, target.RepositoryID, target.Branch,
				target.DesiredBuildID, scyllaOptionalText(target.CurrentSnapshotID)})
		}
	}
	return []storage.CutoverTable{
		scyllaStageTable("repository_graph_builds", "project_id repository_id id branch commit_oid indexer_version config_sha256 state snapshot_id failure_code created_at", builds),
		scyllaStageTable("repository_graph_targets", "project_id repository_id branch desired_build_id current_snapshot_id", targets),
	}, map[string]int64{"repository_graph_builds": int64(len(builds)), "repository_graph_targets": int64(len(targets))}
}
