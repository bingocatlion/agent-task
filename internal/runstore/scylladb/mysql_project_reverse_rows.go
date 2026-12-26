// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"agentflow/internal/executionstorage"
)

const scyllaMySQLReverseFormat = executionstorage.ScyllaMySQLReverseDigestFormat
const scyllaReverseMaxNativeBytes = 256 << 20

type ScyllaMySQLReversePlan struct {
	Kind                        string         `json:"kind"`
	Version                     int            `json:"version"`
	Format                      string         `json:"format"`
	Keyspace                    string         `json:"keyspace"`
	CatalogVersion              int            `json:"catalogVersion"`
	ProjectID                   string         `json:"projectId"`
	ForwardBatchID              string         `json:"forwardBatchId"`
	OriginalMySQLIdentitySHA256 string         `json:"originalMySqlIdentitySha256"`
	OriginalMySQLSHA256         string         `json:"originalMySqlSha256"`
	AuthorizationSHA256         string         `json:"authorizationSha256"`
	FenceSHA256                 string         `json:"fenceSha256"`
	NativeSnapshotSHA256        string         `json:"nativeSnapshotSha256"`
	NativeEvidenceSHA256        string         `json:"nativeEvidenceSha256"`
	OriginalRunID               string         `json:"originalRunId"`
	OriginalRunIDs              []string       `json:"originalRunIds,omitempty"`
	NewRunIDs                   []string       `json:"newRunIds"`
	SourceSHA256                string         `json:"sourceSha256"`
	MySQLRows                   map[string]int `json:"mysqlRows"`
	RequiredNativeRows          map[string]int `json:"requiredNativeRows"`
	ProjectedDateTimeCells      map[string]int `json:"projectedDateTimeCells"`
	RequiredMySQLTextWidths     map[string]int `json:"requiredMySqlTextWidths"`
	ObservedIdentityWidths      map[string]int `json:"observedIdentityWidths"`
	GeneratedIdentityWidths     map[string]int `json:"generatedIdentityWidths"`
	RequiredMySQLDateTimeScale  int            `json:"requiredMySqlDateTimeScale"`
	RequiresReconciliation      bool           `json:"requiresReconciliation"`
	ReportApprovalSHA256        string         `json:"reportApprovalSha256,omitempty"`
	OriginalSQLSHA256           string         `json:"originalSqlSha256,omitempty"`
	OriginalDeliverySHA256      string         `json:"originalDeliverySha256,omitempty"`
	OriginalInsightSources      int            `json:"originalInsightSources,omitempty"`
	OriginalInsightExecutions   int            `json:"originalInsightExecutions,omitempty"`
}

// ScyllaMySQLReverseRows couples a typed MySQL history projection with the
// full native wire evidence. It is an export, with no standalone MySQL import
// contract. The two sections must remain together so later reconciliation can
// preserve Runner authority, operation history and nanosecond values.
// Native rows can contain sensitive execution and account data.
type ScyllaMySQLReverseRows struct {
	Plan           ScyllaMySQLReversePlan
	MySQLRows      []executionstorage.MySQLReverseStageRow
	RequiredNative []ScyllaMySQLReverseNativeRow
}

type ScyllaMySQLReverseNativeRow executionstorage.ScyllaMySQLNativeRow

type scyllaReverseRowCapture func(string, []string, []reverseSourceCell) error

func (row ScyllaMySQLReverseNativeRow) cell(column string) []byte {
	if i := slices.Index(row.Columns, `"`+column+`"`); i >= 0 {
		return row.Cells[i]
	}
	return nil
}

func (row ScyllaMySQLReverseNativeRow) text(column string) string { return string(row.cell(column)) }

func (row ScyllaMySQLReverseNativeRow) number(column string) int64 {
	switch raw := row.cell(column); len(raw) {
	case 8:
		return int64(binary.BigEndian.Uint64(raw))
	case 4:
		return int64(int32(binary.BigEndian.Uint32(raw)))
	default:
		return -1
	}
}

type scyllaReverseArchive struct {
	byTable       map[string][]ScyllaMySQLReverseNativeRow
	bytes         int
	issueDispatch bool
}

func (archive *scyllaReverseArchive) capture(table string, columns []string, cells []reverseSourceCell) error {
	// Checkpoint cells belong to the offline archive only. Keep the ordinary
	// recommission allowlist closed to these records.
	if table != checkpointArchiveChunkTable && !scyllaReverseSupportedTable(table) &&
		!(archive.issueDispatch && (table == mysqlIssueDispatchImportTable || table == issueIndexTable || table == issueCounterTable)) {
		return fmt.Errorf("ScyllaDB reverse history has unsupported records in %s", table)
	}
	values := make([][]byte, len(cells))
	for i, cell := range cells {
		if len(cell.data) > scyllaReverseMaxNativeBytes-archive.bytes {
			return errors.New("ScyllaDB reverse native evidence exceeds its bounded export size")
		}
		archive.bytes += len(cell.data)
		values[i] = slices.Clone(cell.data)
	}
	archive.byTable[table] = append(archive.byTable[table], ScyllaMySQLReverseNativeRow{Table: table, Columns: columns, Cells: values})
	return nil
}

func scyllaReverseSupportedTable(table string) bool {
	switch table {
	case catalogHistoryTable, mySQLHandoffTable, mySQLStageClaimTable, mySQLStageRowsTable, mySQLRunPublicationTable,
		mySQLRunAliasTable, accountsTable, projectTable, workflowTable, issueContentTable, runCommandTable,
		runIndexTable, runIndexBucketsTable, artifactBlobTable, artifactChunkTable, fixedAdmissionQueueTable,
		runnerRegistryTable, runnerSessionTable, runnerByScopeTable, taskAuthorityTable, taskQueueTable,
		taskByRunTable, taskCatalogTable, taskActiveTable:
		return true
	default:
		return false
	}
}

func (archive scyllaReverseArchive) ordered() ([]ScyllaMySQLReverseNativeRow, map[string]int) {
	counts := make(map[string]int, len(archive.byTable))
	var all []ScyllaMySQLReverseNativeRow
	for table, rows := range archive.byTable {
		counts[table] = len(rows)
		all = append(all, rows...)
	}
	sort.Slice(all, func(i, j int) bool {
		if first := strings.Compare(all[i].Table, all[j].Table); first != 0 {
			return first < 0
		}
		return slices.CompareFunc(all[i].Cells, all[j].Cells, func(a, b []byte) int {
			if a == nil && b != nil {
				return -1
			}
			if a != nil && b == nil {
				return 1
			}
			return bytes.Compare(a, b)
		}) < 0
	})
	return all, counts
}

func (codec *scyllaReverseCodec) checkOriginalIssueDispatch() error {
	project := codec.original.Plan.ProjectID
	anchors := make(map[string]json.RawMessage)
	for _, anchor := range codec.original.IssueDispatchAnchors {
		if anchor.Exists {
			anchors[anchor.ID] = anchor.Payload
		}
	}
	if codec.nativeIssues != nil {
		if err := codec.readNativeIssueDispatches(anchors); err != nil {
			return err
		}
	}
	if err := codec.archive.checkIssueAnchorRoster(project, anchors, codec.nativeIssues); err != nil {
		return err
	}
	imported, err := projectMySQLScyllaIssueDispatchLedger(project, codec.original.Plan.Counts, codec.original.ProofRows)
	if err != nil {
		return err
	}
	wanted := make(map[mysqlIssueDispatchArchiveKey]mysqlIssueDispatchArchiveRow, len(imported))
	for _, row := range imported {
		wanted[row.key] = row
	}
	for _, row := range codec.archive.byTable[mysqlIssueDispatchImportTable] {
		key := mysqlIssueDispatchArchiveKey{issue: row.text("issue_id"), entry: row.text("entry_id"), kind: int(row.number("kind"))}
		expected, found := wanted[key]
		if !found || row.text("project_id") != expected.project || !bytes.Equal(row.cell("payload"), expected.payload) {
			return errors.New("ScyllaDB reverse history has detached or changed original Issue dispatch archive rows")
		}
		delete(wanted, key)
	}
	if len(wanted) != 0 {
		return errors.New("ScyllaDB reverse history is missing original Issue dispatch archive rows")
	}
	return checkScyllaReverseOriginalIssueSQLRows(codec.rows, codec.original.IssueDispatch)
}

func (archive scyllaReverseArchive) checkOriginalIssueAnchors(project string, anchors map[string]json.RawMessage) error {
	return archive.checkIssueAnchorRoster(project, anchors, nil)
}

func (archive scyllaReverseArchive) checkIssueAnchorRoster(project string, anchors map[string]json.RawMessage, native *scyllaReverseNativeIssueHistory) error {
	issues := make(map[string]bool, len(anchors))
	type issueIndexKey struct{ scope, issue string }
	indexes := make(map[issueIndexKey]bool, 2*len(anchors))
	var maxNumber int64
	for _, row := range archive.byTable[issueContentTable] {
		id := row.text("issue_id")
		if native != nil && row.number("kind") != 0 {
			continue // Exact receipt and authority row coverage was already checked.
		}
		original, found := anchors[id]
		changed := native != nil && len(native.byIssue[id]) != 0
		if !found || issues[id] || row.number("kind") != 0 || row.text("entry_id") != "" || row.text("project_id") != project ||
			row.text("deletion_state") != "" || row.text("dispatch_reservation") != "" || len(row.cell("images")) != 0 ||
			!changed && (!sameMySQLScyllaJSON(row.cell("payload"), original) || !emptyScyllaIssueExecution(row)) {
			return errors.New("ScyllaDB reverse history contains an Issue change outside the original frozen anchors")
		}
		var scope struct {
			ID        string `json:"id"`
			ProjectID string `json:"projectId"`
			Number    int64  `json:"number"`
		}
		if json.Unmarshal(original, &scope) != nil || scope.ID != id || scope.ProjectID != project || scope.Number != row.number("issue_number") {
			return errors.New("ScyllaDB reverse history has inconsistent original Issue coordinates")
		}
		issues[id] = true
		maxNumber = max(maxNumber, scope.Number)
		indexes[issueIndexKey{scope: issueIndexGlobal, issue: id}] = true
		indexes[issueIndexKey{scope: issueProjectScope(project), issue: id}] = true
	}
	if len(issues) != len(anchors) {
		return errors.New("ScyllaDB reverse history is missing original Issue anchors")
	}
	for _, row := range archive.byTable[issueIndexTable] {
		key := issueIndexKey{scope: row.text("scope"), issue: row.text("issue_id")}
		if !indexes[key] || row.number("bucket") != int64(issueCandidateBucket(key.issue)) {
			return errors.New("ScyllaDB reverse history has a detached or mismatched original Issue index row")
		}
		delete(indexes, key)
	}
	if len(indexes) != 0 {
		return errors.New("ScyllaDB reverse history is missing original Issue index rows")
	}
	counters := archive.byTable[issueCounterTable]
	if maxNumber == 0 && len(counters) == 0 {
		return nil
	}
	if maxNumber <= 0 || len(counters) != 1 || counters[0].text("project_id") != issueProjectScope(project) ||
		counters[0].number("value") != maxNumber || len(counters[0].cell("operation_id")) != 16 ||
		bytes.Equal(counters[0].cell("operation_id"), make([]byte, 16)) {
		return errors.New("ScyllaDB reverse history has a detached or mismatched original Issue counter")
	}
	return nil
}

func emptyScyllaIssueExecution(row ScyllaMySQLReverseNativeRow) bool {
	for _, field := range []string{"execution_links", "execution_pending"} {
		if row.cell(field) != nil && row.number(field) != 0 {
			return false
		}
	}
	return true
}

func checkScyllaReverseOriginalIssueSQLRows(rows []executionstorage.MySQLReverseStageRow, ledger executionstorage.MySQLIssueDispatchLedger) error {
	type attemptKey struct {
		task       string
		generation int64
	}
	attempts := make(map[attemptKey]executionstorage.MySQLIssueDispatchAttempt, len(ledger.Attempts))
	for _, attempt := range ledger.Attempts {
		attempts[attemptKey{task: attempt.TaskID, generation: attempt.Generation}] = attempt
	}
	tasks := make(map[string]executionstorage.MySQLIssueDispatchTask, len(ledger.Tasks))
	for _, task := range ledger.Tasks {
		tasks[task.ID] = task
	}
	for _, row := range rows {
		if row.Table != "issue_dispatch_attempts" && row.Table != "tasks" {
			continue
		}
		if len(row.Columns) != len(row.Values) {
			return errors.New("ScyllaDB reverse original SQL Task or attempt row is incomplete")
		}
		cells := make(map[string]any, len(row.Columns))
		for i, column := range row.Columns {
			cells[column] = row.Values[i]
		}
		if row.Table == "tasks" {
			id, _ := cells["id"].(string)
			expected, ok := tasks[id]
			body, _ := cells["payload"].(json.RawMessage)
			created, _ := cells["created_at"].(time.Time)
			updated, _ := cells["updated_at"].(time.Time)
			if !ok || cells["issue_id"] != expected.IssueID || cells["run_id"] != expected.RunID || cells["status"] != expected.Status ||
				!created.Equal(expected.CreatedAt) || !updated.Equal(expected.UpdatedAt) || !sameMySQLScyllaJSON(body, expected.Payload) {
				return errors.New("ScyllaDB reverse original SQL Task row differs from its exact frozen proof")
			}
			delete(tasks, id)
			continue
		}
		task, _ := cells["task_id"].(string)
		generation, _ := cells["generation"].(int64)
		key := attemptKey{task: task, generation: generation}
		expected, ok := attempts[key]
		body, _ := cells["reservation"].(json.RawMessage)
		if !ok || cells["issue_id"] != expected.IssueID || cells["project_id"] != expected.ProjectID || cells["workflow_id"] != expected.WorkflowID ||
			cells["run_id"] != expected.RunID || cells["state"] != expected.State || cells["actor_id"] != expected.ActorID || cells["reason"] != expected.Reason ||
			cells["issue_sequence"] != expected.IssueSequence || cells["finished_at"] != expected.FinishedAt || !sameMySQLScyllaJSON(body, expected.Reservation) {
			return errors.New("ScyllaDB reverse original SQL Issue dispatch attempt differs from its exact frozen proof")
		}
		delete(attempts, key)
	}
	if len(attempts) != 0 || len(tasks) != 0 {
		return errors.New("ScyllaDB reverse history is missing original SQL Issue dispatch rows")
	}
	return nil
}

func reverseGeneratedWidths(rework, chain bool) map[string]int {
	widths := make(map[string]int)
	runWidth := len(runIDPrefix) + commandDigest.EncodedLen(sha256.Size)
	for _, field := range []string{"runs.id", "run_dispatch_keys.run_id", "run_nodes.run_id", "run_events.run_id",
		"run_logs.run_id", "run_telemetry.run_id", "run_artifacts.run_id", "run_artifact_blobs.run_id", "run_artifact_blob_chunks.run_id"} {
		widths[field] = runWidth
	}
	digestWidth := sha256.Size * 2
	// Runner output uses the bare digest. A native approval prefixes its
	// digest before both the blob key and the public artifact ID are made.
	blobWidth := len(fixedNativeApprovalBlobPrefix) + digestWidth
	widths["run_artifacts.id"] = len("artifact-sc-") + blobWidth
	widths["run_artifacts.blob_id"] = blobWidth
	widths["run_artifact_blobs.id"] = blobWidth
	widths["run_artifact_blob_chunks.blob_id"] = blobWidth
	widths["run_events.event_id"] = len("node.succeeded:"+fixedNativeScriptTaskPrefix) + digestWidth
	widths["runner_tasks.id"] = len(fixedNativeCleanupTaskPrefix) + digestWidth
	if rework {
		widths["runner_tasks.id"] = max(widths["runner_tasks.id"], len(fixedNativeReworkTaskPrefix)+digestWidth)
		widths["run_events.event_id"] = max(widths["run_events.event_id"], len("node.succeeded:"+fixedNativeReworkTaskPrefix)+digestWidth)
	}
	if chain {
		taskWidth := max(len(fixedNativeChainPrefix), len(fixedNativeNextPrefix)) + digestWidth
		widths["runner_tasks.id"] = max(widths["runner_tasks.id"], taskWidth)
		widths["run_events.event_id"] = max(widths["run_events.event_id"], len("node.succeeded:")+taskWidth)
	}
	widths["runner_task_events.task_id"] = widths["runner_tasks.id"]
	return widths
}

func PlanScyllaMySQLReverse(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
) (ScyllaMySQLReversePlan, error) {
	result, err := readScyllaMySQLReverseRows(ctx, candidate, readerPassword, mysql, intent, authorization, fenceSHA256)
	return result.Plan, err
}

func ReadScyllaMySQLReverseRows(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256, sourceSHA256 string,
) (ScyllaMySQLReverseRows, error) {
	if !validMySQLHistorySHA256(sourceSHA256) {
		return ScyllaMySQLReverseRows{}, errors.New("ScyllaDB reverse rows require the exact source SHA-256 from the reverse plan")
	}
	result, err := readScyllaMySQLReverseRows(ctx, candidate, readerPassword, mysql, intent, authorization, fenceSHA256)
	if err != nil {
		return ScyllaMySQLReverseRows{}, err
	}
	if result.Plan.SourceSHA256 != sourceSHA256 {
		return ScyllaMySQLReverseRows{}, errors.New("ScyllaDB reverse typed rows and required native evidence differ from the supplied source SHA-256")
	}
	return result, nil
}

func readScyllaMySQLReverseRows(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
) (ScyllaMySQLReverseRows, error) {
	var result ScyllaMySQLReverseRows
	err := withScyllaMySQLReverseRows(ctx, candidate, readerPassword, mysql, intent, authorization, fenceSHA256,
		func(_ string, input ScyllaMySQLReverseRows, recheck func(context.Context) error) error {
			result = input
			return recheck(ctx)
		})
	if err != nil {
		return ScyllaMySQLReverseRows{}, err
	}
	return result, nil
}

func withScyllaMySQLReverseRows(ctx context.Context, candidate MySQLScyllaCandidate, readerPassword string, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
	consume func(string, ScyllaMySQLReverseRows, func(context.Context) error) error,
) error {
	if intent.Stage.ReportHistory {
		return errors.New("ScyllaDB report handoff requires a report-aware reverse source format")
	}
	if err := intent.validateCandidate(candidate); err != nil {
		return err
	}
	if mysql == nil || !validMySQLHistorySHA256(authorization) || !validMySQLHistorySHA256(fenceSHA256) {
		return errors.New("ScyllaDB reverse export requires original frozen MySQL and exact authorization and fence receipts")
	}
	target, err := openMySQLScyllaHandoff(ctx, candidate, readerPassword, intent.Stage.TargetIdentitySHA256)
	if err != nil {
		return err
	}
	defer target.close()
	target.handoff = &mySQLScyllaHandoffRoles{runtime: intent.RuntimeRole, retiredRuntime: true}
	return target.withReverseRows(ctx, mysql, intent, authorization, fenceSHA256, consume)
}

func (target *mySQLScyllaTarget) withReverseRows(ctx context.Context, mysql *sql.DB,
	intent MySQLScyllaHandoffIntent, authorization, fenceSHA256 string,
	consume func(string, ScyllaMySQLReverseRows, func(context.Context) error) error,
) error {
	return executionstorage.WithMySQLMongoReverseBaselineWithIssueDispatch(ctx, mysql, intent.sourceBinding(),
		func(uuid string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow, checkSource func(context.Context) error) error {
			fence, err := target.sealOrVerifyReverseSource(ctx, intent, authorization, fenceSHA256, false, checkSource)
			if err != nil {
				return err
			}
			result, err := target.collectScyllaReverseRows(ctx, fence, fenceSHA256, original, baseline)
			if err != nil {
				return err
			}
			return consume(uuid, result, func(ctx context.Context) error {
				_, err := target.sealOrVerifyReverseSource(ctx, intent, authorization, fenceSHA256, false, checkSource)
				return err
			})
		})
}

func (target *mySQLScyllaTarget) collectScyllaReverseRows(ctx context.Context, fence MySQLScyllaReverseSourceReceipt, fenceSHA256 string,
	original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
) (ScyllaMySQLReverseRows, error) {
	format := fence.Version
	if format == 1 {
		format = 0
	}
	return target.collectScyllaReverseRowsForFormat(ctx, fence, fenceSHA256, original, baseline, format)
}

func (target *mySQLScyllaTarget) collectScyllaReverseRowsForFormat(ctx context.Context, fence MySQLScyllaReverseSourceReceipt, fenceSHA256 string,
	original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow, format int,
) (ScyllaMySQLReverseRows, error) {
	var zero ScyllaMySQLReverseRows
	stage, manifest, err := target.proveScyllaReverseOriginalImport(ctx, fence, original, format)
	if err != nil {
		return zero, err
	}
	tables, err := reverseSourceTablesForCatalog(fence.CatalogVersion)
	if err != nil {
		return zero, err
	}
	archive := scyllaReverseArchive{byTable: make(map[string][]ScyllaMySQLReverseNativeRow), issueDispatch: stage.Version == executionstorage.MySQLMongoIssueDispatchExportVersion}
	scan, err := target.digestReverseSnapshotForFormat(ctx, fence.CatalogVersion, fence.Version, tables, archive.capture)
	if err != nil {
		return zero, err
	}
	if scan.digest != fence.NativeSnapshotSHA256 || scan.rows != fence.Rows {
		return zero, errors.New("ScyllaDB reverse export input changed from the sealed native source")
	}
	return target.projectScyllaReverseArchive(ctx, fence, fenceSHA256, original, baseline, format, stage, manifest, archive)
}

func (target *mySQLScyllaTarget) proveScyllaReverseOriginalImport(ctx context.Context, fence MySQLScyllaReverseSourceReceipt,
	original executionstorage.MySQLMongoProjectSnapshot, format int,
) (MySQLScyllaProjectReceipt, map[string]string, error) {
	var zero MySQLScyllaProjectReceipt
	stage, proof, saved, err := target.checkStageReceipt(ctx, fence.Handoff)
	if err != nil {
		return zero, nil, err
	}
	legacy := format == 0 || format == 1
	nativeIssues := format == executionstorage.ScyllaMySQLReverseNativeIssueFormat || format == executionstorage.ScyllaMySQLReverseReportFormat
	ledger := stage.Version == executionstorage.MySQLMongoIssueDispatchExportVersion
	if legacy {
		format = 0
	}
	if (!legacy && !nativeIssues && format != executionstorage.ScyllaMySQLReverseIssueDispatchFormat) ||
		legacy && fence.Version != 1 || !legacy && fence.Version != format || ledger == legacy ||
		stage.Version != original.Plan.Version || ledger != (fence.CatalogVersion == catalogMySQLIssueDispatchVersion) ||
		stage.OriginalRunID != original.Plan.OriginalRunID || !slices.EqualFunc(proof, original.ProofRows, func(a, b executionstorage.MySQLMongoProofRow) bool {
		return a.Kind == b.Kind && a.ID == b.ID && bytes.Equal(a.Encoded, b.Encoded)
	}) {
		return zero, nil, errors.New("ScyllaDB reverse export could not prove the exact original MySQL history")
	}
	anchorProof := proof
	if nativeIssues {
		// Project, workflow and account authority is unchanged. The native
		// Issue projection validates touched heads against their SQL anchors.
		anchorProof = slices.DeleteFunc(slices.Clone(proof), func(row executionstorage.MySQLMongoProofRow) bool {
			return row.Kind == "issue_dispatch_anchor"
		})
	}
	if err := target.verifyAnchors(ctx, fence.Handoff.Stage.ProjectID, anchorProof); err != nil {
		return zero, nil, err
	}
	manifest, native, err := target.digestNative(ctx, stage, proof)
	if err != nil || native != stage.NativeSHA256 {
		return zero, nil, errors.New("ScyllaDB reverse export found altered imported history")
	}
	expected, err := json.Marshal(manifest)
	if err != nil || !bytes.Equal(expected, saved) {
		return zero, nil, errors.New("ScyllaDB reverse export found altered imported dispatch identities")
	}
	return stage, manifest, nil
}

func (target *mySQLScyllaTarget) projectScyllaReverseArchive(ctx context.Context, fence MySQLScyllaReverseSourceReceipt, fenceSHA256 string,
	original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow, format int,
	stage MySQLScyllaProjectReceipt, manifest map[string]string, archive scyllaReverseArchive,
) (ScyllaMySQLReverseRows, error) {
	var zero ScyllaMySQLReverseRows
	if format == 1 {
		format = 0
	}
	report := format == executionstorage.ScyllaMySQLReverseReportFormat
	nativeIssues := format == executionstorage.ScyllaMySQLReverseNativeIssueFormat || report
	codec := newScyllaReverseCodec(target, original, archive, baseline)
	if nativeIssues {
		codec.nativeIssues = newScyllaReverseNativeIssueHistory()
		// A report-bearing handoff can add standalone Runs without creating
		// new Issue dispatches. Still examine every Issue head and link.
		codec.nativeIssues.allowEmpty = report
	}
	if err := codec.collect(ctx, manifest); err != nil {
		return zero, err
	}
	archiveRows, archiveCounts := archive.ordered()
	plan := ScyllaMySQLReversePlan{Kind: "scylladb-mysql-reverse-plan", Format: scyllaMySQLReverseFormat, Version: 1,
		Keyspace: fence.Keyspace, CatalogVersion: fence.CatalogVersion, ProjectID: stage.ProjectID, ForwardBatchID: stage.BatchID,
		OriginalMySQLIdentitySHA256: stage.SourceIdentitySHA256, OriginalMySQLSHA256: stage.SourceSHA256,
		AuthorizationSHA256: fence.AuthorizationSHA256, FenceSHA256: fenceSHA256, NativeSnapshotSHA256: fence.NativeSnapshotSHA256,
		OriginalRunID: stage.OriginalRunID, NewRunIDs: codec.runIDs, RequiredNativeRows: archiveCounts, ProjectedDateTimeCells: codec.projection, RequiredMySQLTextWidths: codec.widening,
		ObservedIdentityWidths: codec.widths, GeneratedIdentityWidths: reverseGeneratedWidths(codec.hasRework, codec.hasChain), RequiredMySQLDateTimeScale: 6,
		RequiresReconciliation: true}
	if archive.issueDispatch {
		plan.Version, plan.Format = executionstorage.ScyllaMySQLReverseIssueDispatchFormat, executionstorage.ScyllaMySQLReverseIssueDispatchDigestFormat
		for _, root := range original.Roots {
			plan.OriginalRunIDs = append(plan.OriginalRunIDs, root.Root.Run.ID)
		}
	}
	if nativeIssues {
		plan.Version, plan.Format = executionstorage.ScyllaMySQLReverseNativeIssueFormat, executionstorage.ScyllaMySQLReverseNativeIssueDigestFormat
	}
	var err error
	plan.NativeEvidenceSHA256, err = executionstorage.HashScyllaMySQLNativeRows(scyllaReverseNativeInput(archiveRows))
	if err != nil {
		return zero, err
	}
	sourceProof := intentCandidateSourceProof(fence.Handoff, plan.Keyspace, plan.AuthorizationSHA256, fenceSHA256, "", plan.NativeEvidenceSHA256)
	sourceProof.Format = format
	if report {
		plan.Version, plan.Format = format, executionstorage.ScyllaMySQLReverseReportDigestFormat
		plan.ReportApprovalSHA256, plan.OriginalSQLSHA256 = fence.ReportApprovalSHA256, fence.OriginalSQLSHA256
		plan.OriginalDeliverySHA256 = fence.OriginalDeliverySHA256
		plan.OriginalInsightSources = target.reportReverse.Insight.SourceCount
		plan.OriginalInsightExecutions = target.reportReverse.Insight.ExecutionCount
		codec.rows = append(codec.rows, original.OriginalDeliveryRows...)
		plan.SourceSHA256, plan.MySQLRows, codec.rows, err = executionstorage.BindScyllaMySQLReportReverseRows(
			sourceProof, plan.NativeSnapshotSHA256, plan.OriginalSQLSHA256, plan.ReportApprovalSHA256, codec.rows)
	} else {
		plan.SourceSHA256, plan.MySQLRows, codec.rows, err = executionstorage.BindScyllaMySQLReverseStageRows(sourceProof, plan.NativeSnapshotSHA256, codec.rows)
	}
	if err != nil {
		return zero, err
	}
	return ScyllaMySQLReverseRows{Plan: plan, MySQLRows: codec.rows, RequiredNative: archiveRows}, nil
}
