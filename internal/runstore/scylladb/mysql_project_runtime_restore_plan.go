// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

const (
	scyllaRuntimeRestorePlanKind    = "scylladb-mysql-runtime-restore-plan"
	scyllaRuntimeRestorePlanVersion = 3
)

var errScyllaRuntimeRestorePlan = errors.New("SQL 065 restore planning requires an exact independently verified audit and additive settled execution history")

type MySQLScyllaRuntimeRestoreIntent struct {
	Return          executionstorage.ScyllaMySQLReturnIntent
	AuthoritySHA256 string
	AuditSHA256     string
}

type MySQLScyllaRuntimeRestorePlan struct {
	Kind                    string                                    `json:"kind"`
	Version                 int                                       `json:"version"`
	Binding                 executionstorage.ScyllaMySQLReturnBinding `json:"binding"`
	AuthoritySHA256         string                                    `json:"authoritySha256"`
	AuditSHA256             string                                    `json:"auditSha256"`
	SourceBindingSHA256     string                                    `json:"sourceBindingSha256"`
	NativeBaselineSHA256    string                                    `json:"nativeBaselineSha256"`
	CandidateRowsSHA256     string                                    `json:"candidateRowsSha256"`
	AddedRowsSHA256         string                                    `json:"addedRowsSha256"`
	ProjectionSHA256        string                                    `json:"projectionSha256"`
	NativeRowsSHA256        string                                    `json:"nativeRowsSha256"`
	ArchivedHistorySHA256   string                                    `json:"archivedHistorySha256,omitempty"`
	PlanSHA256              string                                    `json:"planSha256"`
	BatchID                 string                                    `json:"batchId"`
	FirstRunID              string                                    `json:"firstRunId"`
	Runs                    []MySQLScyllaRuntimeRestoreRun            `json:"runs"`
	Checkpoints             []MySQLScyllaRuntimeRestoreCheckpoint     `json:"checkpoints,omitempty"`
	AddedRowCounts          map[string]int                            `json:"addedRowCounts"`
	NativeRowCounts         map[string]int                            `json:"nativeRowCounts"`
	ArchivedHistoryRows     map[string]int                            `json:"archivedHistoryRows,omitempty"`
	RequiresNativeMapping   []string                                  `json:"requiresNativeMapping"`
	RuntimeWriterAuthorized bool                                      `json:"runtimeWriterAuthorized"`
}

type MySQLScyllaRuntimeRestoreRun struct {
	RunID          string `json:"runId"`
	DispatchKey    string `json:"dispatchKey"`
	Fingerprint    string `json:"fingerprint"`
	CommandAddress string `json:"commandAddress"`
	StateSHA256    string `json:"stateSha256"`
	Approvals      int    `json:"approvals"`
	Artifacts      int    `json:"artifacts"`
}

type scyllaRuntimeRestoreTableReader func(context.Context, string, func(executionstorage.MySQLReverseStageRow) error) error
type scyllaRuntimeRestoreRootReader func(context.Context, string, func(*executionstorage.MySQLSettledMigrationRoot) error) error
type scyllaRuntimeRestoreRootCollector func(context.Context, string) (executionstorage.MySQLMongoProjectRoot, []executionstorage.MySQLMongoProofRow, error)

type scyllaRuntimeRestorePrepared struct {
	plan   MySQLScyllaRuntimeRestorePlan
	native *scyllaRuntimeRestoreNativeInventory
}

// PlanMySQLScyllaRuntimeRestore consumes an independently verified frozen audit
// while both the candidate SQL transaction and the source proofs are pinned.
// The returned plan confers no ScyllaDB or MySQL writer authority.
func PlanMySQLScyllaRuntimeRestore(ctx context.Context, candidate *sql.DB, intent MySQLScyllaRuntimeRestoreIntent,
	source executionstorage.ScyllaMySQLReturnSource,
) (MySQLScyllaRuntimeRestorePlan, error) {
	var zero, plan MySQLScyllaRuntimeRestorePlan
	if !validMySQLHistorySHA256(intent.AuthoritySHA256) || !validMySQLHistorySHA256(intent.AuditSHA256) {
		return zero, errScyllaRuntimeRestorePlan
	}
	_, err := executionstorage.InspectScyllaMySQLRuntimePostWrite(ctx, candidate, intent.Return, intent.AuthoritySHA256, source,
		func(report executionstorage.ScyllaMySQLRuntimePostWriteAudit, input executionstorage.ScyllaMySQLReverseCandidateInput,
			readTable func(context.Context, string, func(executionstorage.MySQLReverseStageRow) error) error,
			readRoot func(context.Context, string, func(*executionstorage.MySQLSettledMigrationRoot) error) error,
		) error {
			prepared, err := prepareMySQLScyllaRuntimeRestore(ctx, intent, report, input, readTable, readRoot)
			plan = prepared.plan
			return err
		})
	if err != nil || plan.PlanSHA256 == "" {
		return zero, errors.Join(errScyllaRuntimeRestorePlan, err)
	}
	return plan, nil
}

func prepareMySQLScyllaRuntimeRestore(ctx context.Context, intent MySQLScyllaRuntimeRestoreIntent,
	report executionstorage.ScyllaMySQLRuntimePostWriteAudit, input executionstorage.ScyllaMySQLReverseCandidateInput,
	readTable scyllaRuntimeRestoreTableReader, readRoot scyllaRuntimeRestoreRootReader,
) (scyllaRuntimeRestorePrepared, error) {
	digest, err := hashMySQLScyllaReport(report)
	if err != nil || !validMySQLHistorySHA256(intent.AuthoritySHA256) || !validMySQLHistorySHA256(intent.AuditSHA256) ||
		digest != intent.AuditSHA256 || report.AuthoritySHA256 != intent.AuthoritySHA256 ||
		report.Binding != intent.Return.Binding() || input.Proof != report.Binding.Source || readRoot == nil {
		return scyllaRuntimeRestorePrepared{}, errScyllaRuntimeRestorePlan
	}
	collect := func(ctx context.Context, key string) (record executionstorage.MySQLMongoProjectRoot, proof []executionstorage.MySQLMongoProofRow, err error) {
		err = readRoot(ctx, key, func(root *executionstorage.MySQLSettledMigrationRoot) error {
			var collectErr error
			record, proof, collectErr = executionstorage.CollectScyllaMySQLRuntimeRestoreRoot(ctx, root)
			return collectErr
		})
		return record, proof, err
	}
	return buildMySQLScyllaRuntimeRestorePlan(ctx, report, intent.AuditSHA256, input, readTable, collect)
}

type scyllaRuntimeRestoreRow struct {
	key, digest string
	runID       string
	dispatchKey string
	fingerprint string
	recordID    string
	runnerID    string
}

type scyllaRuntimeRestoreDelta struct {
	previous    map[string]map[string]string
	added       map[string][]scyllaRuntimeRestoreRow
	checkpoints *scyllaRuntimeRestoreCheckpoints
	historical  map[string][]scyllaRuntimeRestoreHistoricalRow
}

func buildMySQLScyllaRuntimeRestorePlan(ctx context.Context, report executionstorage.ScyllaMySQLRuntimePostWriteAudit, auditSHA string,
	input executionstorage.ScyllaMySQLReverseCandidateInput, readTable scyllaRuntimeRestoreTableReader, collect scyllaRuntimeRestoreRootCollector,
) (scyllaRuntimeRestorePrepared, error) {
	var zero scyllaRuntimeRestorePrepared
	if readTable == nil || collect == nil || report.FirstRunID == "" || len(input.Native) == 0 ||
		!validMySQLHistorySHA256(auditSHA) || !validMySQLHistorySHA256(input.NativeSnapshotSHA256) ||
		!validMySQLHistorySHA256(report.CandidateRowsSHA256) || input.Proof != report.Binding.Source {
		return zero, errScyllaRuntimeRestorePlan
	}
	proof := input.Proof
	sourceSHA, _, _, err := executionstorage.BindScyllaMySQLReverseStageRows(proof, input.NativeSnapshotSHA256, input.Rows)
	if err != nil || sourceSHA != proof.SourceSHA256 {
		return zero, errScyllaRuntimeRestorePlan
	}
	nativeSHA, err := executionstorage.HashScyllaMySQLNativeRows(input.Native)
	if err != nil || nativeSHA != proof.NativeEvidenceSHA256 {
		return zero, errScyllaRuntimeRestorePlan
	}
	baseline, err := scyllaRuntimeRestoreBaseline(input)
	if err != nil {
		return zero, err
	}
	delta := scyllaRuntimeRestoreDelta{previous: map[string]map[string]string{}, added: map[string][]scyllaRuntimeRestoreRow{}}
	if err := delta.compare(ctx, proof, baseline, report.RowCounts, readTable); err != nil {
		return zero, err
	}
	addedHash, rowCounts, err := delta.addedDigest()
	if err != nil {
		return zero, err
	}
	migration := MySQLScyllaProjectMigration{
		BatchID: "sql065_" + auditSHA[:24], ProjectID: proof.ProjectID,
		SourceIdentitySHA256: report.Binding.CandidateIdentitySHA256, SourceSHA256: report.CandidateRowsSHA256,
		TargetIdentitySHA256: proof.ScyllaCandidateSHA256,
	}
	native, err := newScyllaRuntimeRestoreNativeInventory(proof.Format, input.Native)
	if err != nil {
		return zero, err
	}
	runs, projection, err := delta.project(ctx, migration, report.FirstRunID, input.Native, collect, native)
	if err != nil {
		return zero, err
	}
	checkpoints, err := delta.checkpoints.project(ctx, migration, runs, input.Native, native)
	if err != nil {
		return zero, err
	}
	historyHash, historyCounts, err := native.addHistorical(migration, delta.historical)
	if err != nil {
		return zero, err
	}
	nativeHash, nativeCounts, err := native.digest()
	if err != nil {
		return zero, err
	}
	plan := MySQLScyllaRuntimeRestorePlan{
		Kind: scyllaRuntimeRestorePlanKind, Version: scyllaRuntimeRestorePlanVersion, Binding: report.Binding, AuthoritySHA256: report.AuthoritySHA256,
		AuditSHA256: auditSHA, SourceBindingSHA256: report.SourceBindingSHA256,
		NativeBaselineSHA256: input.NativeSnapshotSHA256, CandidateRowsSHA256: report.CandidateRowsSHA256,
		AddedRowsSHA256: addedHash, ProjectionSHA256: projection, NativeRowsSHA256: nativeHash, BatchID: migration.BatchID, FirstRunID: report.FirstRunID,
		Runs: runs, Checkpoints: checkpoints, AddedRowCounts: rowCounts, NativeRowCounts: nativeCounts,
		ArchivedHistorySHA256: historyHash, ArchivedHistoryRows: historyCounts, RequiresNativeMapping: delta.requiresNativeMapping(),
	}
	plan.PlanSHA256, err = hashMySQLScyllaReport(plan)
	if err != nil {
		return zero, err
	}
	return scyllaRuntimeRestorePrepared{plan: plan, native: native}, nil
}

func scyllaRuntimeRestoreBaseline(input executionstorage.ScyllaMySQLReverseCandidateInput) ([]executionstorage.MySQLReverseStageRow, error) {
	plan := ScyllaMySQLReconciliationPlan{Source: input.Proof, RequiredTextWidths: map[string]int{}}
	archive, err := reconcileScyllaRunnerEvidence(input.Proof.ProjectID, input.Native, &plan)
	if err != nil {
		return nil, err
	}
	projection, err := projectScyllaMySQLRunnerHistory(plan, archive)
	if err != nil {
		return nil, err
	}
	return append(slices.Clone(input.Rows), projection.Rows...), nil
}

func (d *scyllaRuntimeRestoreDelta) compare(ctx context.Context, proof executionstorage.ScyllaMySQLReverseSourceProof,
	baseline []executionstorage.MySQLReverseStageRow, counts map[string]int, read scyllaRuntimeRestoreTableReader,
) error {
	for _, row := range baseline {
		key, digest, err := executionstorage.ScyllaMySQLRestoreRowEvidence(proof.Format, row)
		if err != nil {
			return err
		}
		if d.previous[row.Table] == nil {
			d.previous[row.Table] = map[string]string{}
		}
		if _, exists := d.previous[row.Table][key]; exists {
			return errScyllaRuntimeRestorePlan
		}
		d.previous[row.Table][key] = digest
	}
	remaining := mySQLStageMaxRows
	historyBudget := maxMySQLProofBytes
	tables := slices.Sorted(maps.Keys(counts))
	if index := slices.Index(tables, scyllaRuntimeRestoreCheckpointHead); index > 0 {
		// Validate manifests before their bodies, whose table name sorts first.
		tables = append([]string{scyllaRuntimeRestoreCheckpointHead}, slices.Delete(tables, index, index+1)...)
	}
	for _, table := range tables {
		expected := counts[table]
		remaining -= expected
		if expected < 0 || remaining < 0 {
			return errors.New("SQL 065 restore exceeds the bounded audited row inventory")
		}
		seen := map[string]bool{}
		if err := read(ctx, table, func(row executionstorage.MySQLReverseStageRow) error {
			key, digest, err := executionstorage.ScyllaMySQLRestoreRowEvidence(proof.Format, row)
			if err != nil || row.Table != table || seen[key] || len(seen) >= expected {
				return errScyllaRuntimeRestorePlan
			}
			seen[key] = true
			if prior, found := d.previous[table][key]; found {
				if prior != digest {
					return fmt.Errorf("SQL 065 restore does not support changes to existing %s rows", table)
				}
				delete(d.previous[table], key)
				return nil
			}
			addition, err := identifyScyllaRuntimeRestoreAddition(proof.ProjectID, row, key, digest)
			if err != nil {
				return err
			}
			if table == scyllaRuntimeRestoreCheckpointHead || table == scyllaRuntimeRestoreCheckpointChunk {
				if d.checkpoints == nil {
					d.checkpoints = &scyllaRuntimeRestoreCheckpoints{byRun: map[string]*scyllaRuntimeRestoreCheckpoint{}, remaining: scyllaReverseMaxNativeBytes}
				}
				if err := d.checkpoints.capture(row, addition); err != nil {
					return err
				}
			}
			if scyllaRuntimeRestoreHistoricalTable(table) {
				payload, err := executionstorage.EncodeScyllaMySQLRuntimeHistory(proof.Format, row)
				if err != nil {
					return err
				}
				historyBudget -= len(payload)
				if len(payload) > maxMySQLProofRowBytes || historyBudget < 0 {
					return errors.New("SQL 065 restore exceeds its bounded historical evidence projection")
				}
				if d.historical == nil {
					d.historical = make(map[string][]scyllaRuntimeRestoreHistoricalRow)
				}
				d.historical[table] = append(d.historical[table], scyllaRuntimeRestoreHistoricalRow{key, digest, payload})
			}
			d.added[table] = append(d.added[table], addition)
			return nil
		}); err != nil {
			return err
		}
		if len(seen) != expected {
			return errScyllaRuntimeRestorePlan
		}
	}
	for _, table := range slices.Sorted(maps.Keys(d.previous)) {
		if len(d.previous[table]) != 0 {
			return fmt.Errorf("SQL 065 restore does not support deletion of existing %s rows", table)
		}
	}
	return nil
}

func identifyScyllaRuntimeRestoreAddition(project string, row executionstorage.MySQLReverseStageRow, key, digest string) (scyllaRuntimeRestoreRow, error) {
	added := scyllaRuntimeRestoreRow{key: key, digest: digest}
	switch row.Table {
	case "runs":
		added.runID = scyllaRuntimeRestoreText(row, "id")
	case "run_dispatch_keys":
		added.runID = scyllaRuntimeRestoreText(row, "run_id")
		added.dispatchKey = scyllaRuntimeRestoreText(row, "dispatch_key")
		added.fingerprint = scyllaRuntimeRestoreText(row, "fingerprint")
		if scyllaRuntimeRestoreText(row, "project_id") != project || added.dispatchKey == "" ||
			!validMySQLHistorySHA256(added.fingerprint) {
			return added, errScyllaRuntimeRestorePlan
		}
	case "run_nodes", "run_events", "run_logs", "run_telemetry", "run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks", "run_asset_pins",
		scyllaRuntimeRestoreCheckpointHead, scyllaRuntimeRestoreCheckpointChunk:
		added.runID = scyllaRuntimeRestoreText(row, "run_id")
	case "runner_tasks":
		added.recordID = scyllaRuntimeRestoreText(row, "id")
		added.runnerID = scyllaRuntimeRestoreText(row, "runner_id")
		status := scyllaRuntimeRestoreText(row, "status")
		if added.recordID == "" || !validRunnerID(added.runnerID) ||
			status != domain.RunnerTaskSuccess && status != domain.RunnerTaskFailed && status != domain.RunnerTaskCanceled ||
			scyllaRuntimeRestoreText(row, "lease_owner") != "" || scyllaRuntimeRestoreCell(row, "lease_until") != nil {
			return added, errScyllaRuntimeRestorePlan
		}
		var task struct {
			RunID string `json:"runId"`
		}
		data, _ := scyllaRuntimeRestoreCell(row, "payload").(json.RawMessage)
		if json.Unmarshal(data, &task) != nil || task.RunID == "" {
			return added, errScyllaRuntimeRestorePlan
		}
		added.runID = task.RunID
	case "runners":
		added.recordID = scyllaRuntimeRestoreText(row, "id")
		var shares []string
		data, _ := scyllaRuntimeRestoreCell(row, "shared_project_ids").(json.RawMessage)
		if !validRunnerID(added.recordID) || len(data) != 0 && json.Unmarshal(data, &shares) != nil ||
			slices.ContainsFunc(shares, func(id string) bool { return id != project }) {
			return added, errScyllaRuntimeRestorePlan
		}
		return added, nil
	case "runner_task_events":
		added.recordID = scyllaRuntimeRestoreText(row, "task_id")
		if added.recordID == "" {
			return added, errScyllaRuntimeRestorePlan
		}
		return added, nil
	case "run_admission_locks", "engine_instances":
		return added, nil
	default:
		return added, fmt.Errorf("SQL 065 restore does not support new rows in %s", row.Table)
	}
	if !validMySQLRunID(added.runID) {
		return added, errScyllaRuntimeRestorePlan
	}
	return added, nil
}

func scyllaRuntimeRestoreCell(row executionstorage.MySQLReverseStageRow, field string) any {
	if index := slices.Index(row.Columns, field); index >= 0 && index < len(row.Values) {
		return row.Values[index]
	}
	return nil
}

func scyllaRuntimeRestoreText(row executionstorage.MySQLReverseStageRow, field string) string {
	value, _ := scyllaRuntimeRestoreCell(row, field).(string)
	return value
}

func (d *scyllaRuntimeRestoreDelta) addedDigest() (string, map[string]int, error) {
	hashes := make(map[string][][2]string, len(d.added))
	counts := make(map[string]int, len(d.added))
	for table, rows := range d.added {
		counts[table] = len(rows)
		rows = slices.Clone(rows)
		slices.SortFunc(rows, func(a, b scyllaRuntimeRestoreRow) int {
			return cmp.Compare(a.key, b.key)
		})
		for _, row := range rows {
			hashes[table] = append(hashes[table], [2]string{row.key, row.digest})
		}
	}
	digest, err := hashMySQLScyllaReport(hashes)
	return digest, counts, err
}

func (d *scyllaRuntimeRestoreDelta) requiresNativeMapping() []string {
	var tables []string
	for _, table := range []string{"run_asset_pins", scyllaRuntimeRestoreCheckpointHead, "runner_task_events", "runner_tasks", "runners"} {
		if len(d.added[table]) != 0 {
			tables = append(tables, table)
		}
	}
	return tables
}
