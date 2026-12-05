// SPDX-License-Identifier: GPL-3.0-only
package postgres

import "mantis.local/mantis/hub/storage"

// mongoStageModernRules groups the rule catalog, its policies and its workspace
// history as one increment of the authenticated MongoDB staging projection.
func mongoStageModernRules(image storage.RuntimeArchive) (mongoStageProjection, error) {
	tables, counts, err := runtimeStageModernRules(image)
	if err != nil {
		return mongoStageProjection{}, err
	}
	out := mongoStageProjection{oldDeferred: counts}
	for _, table := range tables {
		if count := counts[table.Name]; count > 0 {
			out.batches = append(out.batches, mongoStageBatch{table: table, count: count})
		}
	}
	if count := out.oldDeferred["rule_catalog_receipts"]; count > 0 {
		// Mongo stores the catalog keys in its shared receipt collection.
		out.oldDeferred["command_receipts"] = count
		delete(out.oldDeferred, "rule_catalog_receipts")
	}
	if len(image.RuleSyncReceipts) > 0 {
		rows := make([][]any, 0, len(image.RuleSyncReceipts))
		for _, prior := range image.RuleSyncReceipts {
			rows = append(rows, scyllaReceiptRow(image.Tenant, prior.CommandKey, prior.Receipt))
		}
		count := int64(len(rows))
		out.batches = append(out.batches, mongoStageBatch{table: scyllaReceiptTable("mongo_rule_sync_receipts", rows), count: count})
		out.oldDeferred["command_receipts"] += count
	}
	return out, nil
}
