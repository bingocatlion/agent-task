// SPDX-License-Identifier: GPL-3.0-only
package postgres

import "mantis.local/mantis/hub/storage"

func mongoStageRunner(image storage.RuntimeArchive) (mongoStageProjection, error) {
	tables, err := runtimeStageRunner(image)
	if err != nil {
		return mongoStageProjection{}, err
	}
	counts := map[string]int64{
		"runner_bindings":      int64(len(image.Runner.Bindings)),
		"runner_auto_policies": int64(len(image.Runner.Policies)),
		"runner_dispatches":    int64(len(image.Runner.Dispatches)),
	}
	for _, dispatch := range image.Runner.Dispatches {
		if len(dispatch.TerminalResponse) != 0 {
			counts["runner_terminal_receipts"]++
		}
	}
	projection := mongoStageProjection{oldDeferred: map[string]int64{
		"runner_bindings": counts["runner_bindings"], "projects.runner_policy": counts["runner_auto_policies"],
		"runner_dispatches": counts["runner_dispatches"], "tasks.runner": int64(image.Runner.RetryTasks),
	}}
	for _, table := range tables {
		if count := counts[table.Name]; count != 0 {
			projection.batches = append(projection.batches, mongoStageBatch{table, count})
		}
	}
	return projection, nil
}
