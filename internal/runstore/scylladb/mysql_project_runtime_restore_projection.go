// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func (d *scyllaRuntimeRestoreDelta) project(ctx context.Context, intent MySQLScyllaProjectMigration, firstRunID string,
	baseline []executionstorage.ScyllaMySQLNativeRow, collect scyllaRuntimeRestoreRootCollector,
	inventory *scyllaRuntimeRestoreNativeInventory,
) ([]MySQLScyllaRuntimeRestoreRun, string, error) {
	if err := intent.Validate(); err != nil {
		return nil, "", err
	}
	dispatches, err := d.settledDispatches(firstRunID)
	if err != nil {
		return nil, "", err
	}
	snapshot := executionstorage.MySQLMongoProjectSnapshot{Plan: executionstorage.MySQLMongoProjectExportPlan{
		Version: executionstorage.MySQLMongoIssueDispatchExportVersion, ProjectID: intent.ProjectID,
		SourceIdentitySHA256: intent.SourceIdentitySHA256, SourceSHA256: intent.SourceSHA256,
		OriginalRunID: dispatches[0].runID,
		Counts:        executionstorage.MySQLMongoProjectCounts{RootRuns: len(dispatches)},
	}}
	rowBudget := mySQLStageMaxRows
	artifactBudget := scyllaReverseMaxNativeBytes
	proofBudget := scyllaReverseMaxNativeBytes
	for _, dispatch := range dispatches {
		record, proof, err := collect(ctx, dispatch.dispatchKey)
		if err != nil {
			return nil, "", err
		}
		if record.Root == nil || record.Root.Run.ID != dispatch.runID || record.Root.Dispatch.RunID != dispatch.runID ||
			record.Root.Dispatch.Key != dispatch.dispatchKey || record.Root.Dispatch.Fingerprint != dispatch.fingerprint ||
			record.Root.Dispatch.Disposition != "present" || record.Root.DispatchCreatedAt.IsZero() {
			return nil, "", errScyllaRuntimeRestorePlan
		}
		rowBudget -= len(proof)
		for _, row := range proof {
			proofBudget -= len(row.Encoded)
			if proofBudget < 0 {
				return nil, "", errors.New("SQL 065 restore exceeds its bounded history proof")
			}
		}
		for _, artifact := range record.Artifacts {
			for _, chunk := range artifact.Chunks {
				artifactBudget -= len(chunk)
				if artifactBudget < 0 {
					return nil, "", errors.New("SQL 065 restore exceeds its bounded artifact projection")
				}
			}
		}
		if rowBudget < 0 {
			return nil, "", errors.New("SQL 065 restore exceeds its bounded timeline projection")
		}
		snapshot.Roots = append(snapshot.Roots, record)
		snapshot.ProofRows = append(snapshot.ProofRows, proof...)
		snapshot.Dispatches = append(snapshot.Dispatches, executionstorage.MySQLMongoDispatch{
			Key: dispatch.dispatchKey, RunID: dispatch.runID, Fingerprint: dispatch.fingerprint,
			Disposition: "present", CreatedAt: record.Root.DispatchCreatedAt,
		})
	}
	projection, err := projectMySQLScyllaStage(intent, snapshot)
	if err != nil {
		return nil, "", err
	}
	if err := checkScyllaRuntimeRestoreNativeCoordinates(intent.batchUUID(), projection, baseline); err != nil {
		return nil, "", err
	}
	if err := d.checkRunnerRunBindings(projection); err != nil {
		return nil, "", err
	}
	if inventory != nil {
		if err := inventory.addExecution(intent, projection, snapshot.ProofRows); err != nil {
			return nil, "", err
		}
	}
	return summarizeScyllaRuntimeRestoreProjection(projection, snapshot.ProofRows)
}

func (d *scyllaRuntimeRestoreDelta) settledDispatches(firstRunID string) ([]scyllaRuntimeRestoreRow, error) {
	runs := make(map[string]bool, len(d.added["runs"]))
	for _, row := range d.added["runs"] {
		runs[row.runID] = true
	}
	dispatches := slices.Clone(d.added["run_dispatch_keys"])
	if !runs[firstRunID] || len(dispatches) == 0 || len(dispatches) != len(runs) {
		return nil, errors.New("SQL 065 restore requires exactly one committed key per new Run")
	}
	seen := map[string]bool{}
	for _, dispatch := range dispatches {
		if !runs[dispatch.runID] || seen[dispatch.runID] {
			return nil, errors.New("SQL 065 restore cannot attach a new dispatch to historical or repeated Run history")
		}
		seen[dispatch.runID] = true
	}
	tasks := map[string]bool{}
	for _, row := range d.added["runner_tasks"] {
		tasks[row.recordID] = true
	}
	for table, rows := range d.added {
		for _, row := range rows {
			if row.runID != "" && !runs[row.runID] ||
				table == "runner_task_events" && !tasks[row.recordID] {
				return nil, errors.New("SQL 065 restore has new execution evidence outside the additive Run cohort")
			}
		}
	}
	slices.SortFunc(dispatches, func(a, b scyllaRuntimeRestoreRow) int { return cmp.Compare(a.runID, b.runID) })
	return dispatches, nil
}

func checkScyllaRuntimeRestoreNativeCoordinates(batch gocql.UUID, projection mySQLStageProjection, baseline []executionstorage.ScyllaMySQLNativeRow) error {
	commands := make(map[string]bool, len(projection.commands))
	aliases := make(map[string]bool, len(projection.commands))
	for _, command := range projection.commands {
		if commands[command.address] || aliases[command.run.ID] {
			return errScyllaRuntimeRestorePlan
		}
		commands[command.address], aliases[command.run.ID] = true, true
	}
	artifactKeys := make(map[string]bool, len(projection.artifacts))
	uploads := make(map[string]bool, len(projection.artifacts))
	for _, artifact := range projection.artifacts {
		if artifactKeys[artifact.Key] || uploads[string(artifact.Upload[:])] {
			return errScyllaRuntimeRestorePlan
		}
		artifactKeys[artifact.Key], uploads[string(artifact.Upload[:])] = true, true
	}
	for _, raw := range baseline {
		row := ScyllaMySQLReverseNativeRow(raw)
		var occupied bool
		switch row.Table {
		case runCommandTable:
			id := row.text("command_id")
			occupied = commands[id] || aliases[runIDPrefix+id]
		case mySQLRunAliasTable:
			occupied = aliases[row.text("run_id")] || commands[row.text("command_id")]
		case runIndexTable:
			occupied = commands[row.text("command_id")]
		case mySQLStageRowsTable, mySQLRunPublicationTable:
			occupied = string(row.cell("batch_id")) == string(batch[:])
		case artifactBlobTable:
			occupied = artifactKeys[row.text("artifact_key")] || uploads[string(row.cell("upload_id"))]
		case artifactChunkTable:
			occupied = uploads[string(row.cell("upload_id"))]
		}
		if occupied {
			return errors.New("SQL 065 restore would reuse an occupied coordinate in sealed ScyllaDB table " + row.Table)
		}
	}
	return nil
}

func (d *scyllaRuntimeRestoreDelta) checkRunnerRunBindings(projection mySQLStageProjection) error {
	runners := make(map[string]string, len(projection.commands))
	for _, command := range projection.commands {
		runners[command.run.ID] = command.run.ExecutionContext.ExecutionRunnerID
	}
	for _, row := range d.added["runner_tasks"] {
		if row.runnerID != runners[row.runID] {
			return errors.New("SQL 065 restore found a terminal Runner task outside its pinned Run assignment")
		}
	}
	return nil
}

func summarizeScyllaRuntimeRestoreProjection(projection mySQLStageProjection,
	proof []executionstorage.MySQLMongoProofRow,
) ([]MySQLScyllaRuntimeRestoreRun, string, error) {
	type commandEvidence struct {
		CommandSHA256 string
		GraphSHA256   string
		HeaderSHA256  string
	}
	runs := make([]MySQLScyllaRuntimeRestoreRun, 0, len(projection.commands))
	for _, command := range projection.commands {
		if command.state != commandActive || command.mySQLOrigin == nil || command.mySQLOrigin.OriginalRunID != command.run.ID {
			return nil, "", errScyllaRuntimeRestorePlan
		}
		graph, err := encodeRunGraphProjection(command.run, true)
		if err != nil {
			return nil, "", err
		}
		header, err := encodeRunHeader(command.run)
		if err != nil {
			return nil, "", err
		}
		stateSHA, err := hashMySQLScyllaReport(commandEvidence{
			CommandSHA256: mySQLDispatchIdentityDigest(command), GraphSHA256: artifactDigest(graph), HeaderSHA256: artifactDigest(header),
		})
		if err != nil {
			return nil, "", err
		}
		run := MySQLScyllaRuntimeRestoreRun{RunID: command.run.ID, DispatchKey: command.key,
			Fingerprint: command.fingerprint, CommandAddress: command.address, StateSHA256: stateSHA, Artifacts: len(command.run.Artifacts)}
		for _, node := range command.run.Nodes {
			if node.Approval != nil {
				run.Approvals++
			}
		}
		runs = append(runs, run)
	}
	proofSHA, err := executionstorage.HashMySQLMongoProjectRowsForVersion(executionstorage.MySQLMongoIssueDispatchExportVersion, proof)
	if err != nil {
		return nil, "", err
	}
	digest, err := hashMySQLScyllaReport(struct {
		Runs      []MySQLScyllaRuntimeRestoreRun
		Artifacts []mySQLStageArtifact
		ProofSHA  string
	}{runs, projection.artifacts, proofSHA})
	return runs, digest, err
}
