// SPDX-License-Identifier: GPL-3.0-only
package postgres

import "mantis.local/mantis/hub/storage"

// mongoStageRepositoryRefs imports inventories, ACLs, and their command receipts from the same backup.
func mongoStageRepositoryRefs(image storage.RuntimeArchive) (mongoStageProjection, error) {
	tables, counts, err := runtimeStageRepositoryRefs(image)
	if err != nil {
		return mongoStageProjection{}, err
	}
	out := mongoStageProjection{oldDeferred: map[string]int64{
		"repository_branch_inventories": counts["repository_branch_inventories"],
		"repository_ref_policies":       counts["repository_ref_policies"],
		"command_receipts":              counts["repository_command_receipts"] + counts["repository_ref_policy_receipts"] + counts["repository_link_receipts"],
	}}
	for _, table := range tables {
		if table.Name == "graph_publication_receipts" || table.Name == "graph_build_receipts" {
			continue
		}
		if count := counts[table.Name]; count != 0 {
			out.batches = append(out.batches, mongoStageBatch{table: table, count: count})
		}
	}
	return out, nil
}
