// SPDX-License-Identifier: GPL-3.0-only
package postgres

import "mantis.local/mantis/hub/storage"

// mongoStageLegacyRules groups rules and bindings for one atomic stage update
// and accounts for the source heads previously marked as deferred.
func mongoStageLegacyRules(image storage.RuntimeArchive) mongoStageProjection {
	if len(image.LegacyRules) == 0 {
		return mongoStageProjection{}
	}
	tables := runtimeStageLegacyRules(image)
	heads := make(map[string]struct{})
	for _, row := range image.LegacyRules {
		heads[row.Slug] = struct{}{}
	}
	var bindings int64
	for _, project := range image.Projects {
		bindings += int64(len(project.LegacyBindings))
	}
	versions := int64(len(image.LegacyRules))
	batches := []mongoStageBatch{{table: tables[0], count: versions}}
	if bindings != 0 {
		batches = append(batches, mongoStageBatch{table: tables[1], count: bindings})
	}
	return mongoStageProjection{batches: batches, oldDeferred: map[string]int64{
		"legacy_rule_heads": int64(len(heads)), "legacy_rule_versions": versions, "legacy_rule_bindings": bindings,
	}}
}
