// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const cutoverFamilyMySQLProjectionKind = "scylladb-mysql-cutover-family-projection-v2"

type MySQLScyllaCutoverFamilyProjectionReceipt struct {
	Kind                 string         `json:"kind"`
	NativeSnapshotSHA256 string         `json:"nativeSnapshotSha256"`
	DependencySHA256     string         `json:"dependencySha256,omitempty"`
	PlanSHA256           string         `json:"planSha256"`
	ArchiveSHA256        string         `json:"archiveSha256"`
	RowsSHA256           string         `json:"rowsSha256"`
	AttemptsSHA256       string         `json:"attemptsSha256"`
	RunnerHistorySHA256  string         `json:"runnerHistorySha256"`
	RunnerReceiptsSHA256 string         `json:"runnerReceiptsSha256"`
	RunnerReceipts       int            `json:"runnerReceipts"`
	RunnerRelations      map[string]int `json:"runnerRelations"`
	Relations            map[string]int `json:"relations"`
	ApproverAccounts     []int64        `json:"approverAccounts"`
	RunOwnerAccounts     []int64        `json:"runOwnerAccounts"`
	RequiredTextWidths   map[string]int `json:"requiredTextWidths"`
	ProjectedTimeCells   map[string]int `json:"projectedTimeCells"`
}

// These coordinates are also needed by the target's native family runtime.
// Sealed attempted publications are retained even when no child graph exists.
type MySQLScyllaCutoverFamilyAttempt struct {
	RootRunID, ChildRunID, ParentRunID, NodeID, ProjectID, WorkflowID string
	Attempt                                                           int
	Operation                                                         gocql.UUID
	WorkflowGeneration                                                int64
	WorkflowFingerprint                                               string
	Sealed, CurrentAttachment                                         bool
}

type MySQLScyllaCutoverFamilyProjection struct {
	Receipt    MySQLScyllaCutoverFamilyProjectionReceipt
	Rows       []executionstorage.MySQLReverseStageRow `json:"-"`
	Attempts   []MySQLScyllaCutoverFamilyAttempt       `json:"-"`
	RunnerRows []executionstorage.MySQLReverseStageRow `json:"-"`
}

// ProjectMySQLFamilyRows builds the ordinary Run, dispatch, node, event and
// artifact rows and settled Runner history from an authenticated archive. Destination startup remains
// subject to an independent staged readback and account/role checks.
func (archive MySQLScyllaCutoverFamilyArchive) ProjectMySQLFamilyRows(planSHA256, archiveSHA256 string) (MySQLScyllaCutoverFamilyProjection, error) {
	var zero MySQLScyllaCutoverFamilyProjection
	if !validMySQLHistorySHA256(archiveSHA256) {
		return zero, errors.New("ScyllaDB family projection requires the verified archive file digest")
	}
	if err := archive.Verify(planSHA256); err != nil {
		return zero, err
	}
	native, inventory, err := archive.familyProjectionRows()
	if err != nil {
		return zero, err
	}
	codec := &scyllaReverseCodec{projection: map[string]int{}, widths: map[string]int{}, widening: map[string]int{}}
	runs := make(map[string]domain.Run, len(inventory.graphs))
	approvers, owners := map[int64]bool{}, map[int64]bool{}
	generations := make(map[string]int, len(inventory.heads))
	for _, row := range native[runFamilyTable] {
		if row.number("kind") == runFamilyHeadKind {
			generation := row.number("lease_generation")
			if generation <= 0 || generation > math.MaxInt32 {
				return zero, errCutoverFamilyReturnLineage
			}
			generations[row.text("root_id")] = int(generation)
		}
	}
	for _, row := range native[runFamilyTable] {
		if row.number("kind") != runFamilyGraphKind {
			continue
		}
		payload := row.cell("payload")
		var run domain.Run
		if decodeRunGraph(payload, &run) != nil || run.ID != row.text("entry_id") || run.ExecutionContext.RunID != run.ID ||
			!domain.TerminalRunStatus(run.Status) || run.HasActiveNode() || run.Revision <= 0 || run.ExecutionContext.ResponsibleUserID <= 0 ||
			run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() || run.CreatedAt.IsZero() || run.UpdatedAt.Before(run.CreatedAt) {
			return zero, errCutoverFamilyReturnLineage
		}
		canonical, err := encodeRunGraphPayload(run, false, true)
		if err != nil || !bytes.Equal(canonical, payload) {
			return zero, errCutoverFamilyReturnLineage
		}
		root := inventory.graphs[run.ID]
		run.Generation = generations[root]
		if root == run.ID {
			if !validFamilyRoot(run) || run.AdmissionState != FixedAdmissionReleased {
				return zero, errCutoverFamilyReturnLineage
			}
		} else if loc := inventory.locators[run.ID]; run.ExecutionContext.ParentRunID != loc.Attempt.Parent ||
			run.ExecutionContext.ParentNodeID != loc.Attempt.Node || run.ExecutionContext.WorkspaceRunID != root || run.ExecutionContext.ProjectID != loc.Project {
			return zero, errCutoverFamilyReturnLineage
		}
		bucket := runstore.PlatformAdmissionBucketKey
		if run.ConcurrencyExempt {
			bucket = runstore.RunnerAdmissionBucketKey(run.ExecutionContext.ExecutionRunnerID)
		}
		if err := codec.addRunRow(run, payload, bucket, run.ExecutionContext.ParentRunID, run.TelemetrySequence, run.LogSequence); err != nil {
			return zero, err
		}
		if err := codec.addRunGraphTimeline(run, true); err != nil {
			return zero, err
		}
		codec.requiresTextWidth("runs.id", run.ID, 64)
		codec.requiresTextWidth("runs.quota_parent_run_id", run.ExecutionContext.ParentRunID, 64)
		codec.requiresTextWidth("run_nodes.run_id", run.ID, 64)
		codec.requiresTextWidth("run_events.run_id", run.ID, 64)
		owners[run.ExecutionContext.ResponsibleUserID] = true
		for _, node := range run.Nodes {
			if node.Approval != nil {
				approvers[node.Approval.UserID] = true
			}
		}
		runs[run.ID] = run
	}
	for _, row := range native[runCommandTable] {
		if row.text("command_state") != commandFamily {
			continue
		}
		root, project, key, fingerprint := runIDPrefix+row.text("command_id"), row.text("project_id"), row.text("dispatch_key"), row.text("fingerprint")
		derived, err := runIDForCommand(project, key)
		run := runs[root]
		if err != nil || derived != root || run.ID != root || run.ExecutionContext.ProjectID != project || !validMySQLHistorySHA256(fingerprint) {
			return zero, errCutoverFamilyReturnLineage
		}
		if err := codec.add("run_dispatch_keys", map[string]any{"project_id": project, "dispatch_key": key,
			"run_id": root, "fingerprint": fingerprint, "created_at": codec.date("run_dispatch_keys.created_at", run.CreatedAt)}); err != nil {
			return zero, err
		}
		codec.requiresTextWidth("run_dispatch_keys.run_id", root, 64)
		codec.requiresTextWidth("run_dispatch_keys.dispatch_key", key, 128)
	}
	if err := codec.projectCutoverFamilyArtifacts(runs, native[artifactBlobTable], native[artifactChunkTable]); err != nil {
		return zero, err
	}
	attempts, err := projectCutoverFamilyAttempts(runs, inventory, native[runFamilyTable])
	if err != nil {
		return zero, err
	}
	attemptsSHA, err := hashMySQLScyllaReport(attempts)
	if err != nil {
		return zero, err
	}
	binding := []string{cutoverFamilyMySQLProjectionKind, planSHA256, archiveSHA256, archive.Plan.NativeSnapshotSHA256, attemptsSHA}
	runner, err := projectCutoverFamilyRunnerHistory(runs, inventory.graphs, native[runFamilyTable])
	if err != nil {
		return zero, err
	}
	cleanupRows, err := projectCutoverFamilyCleanup(runs, inventory.heads, native[runFamilyTable], native[taskAuthorityTable])
	if err != nil {
		return zero, err
	}
	runner.rows = append(runner.rows, cleanupRows...)
	binding = append(binding, runner.receiptsSHA)
	runnerSHA, runnerRelations, runnerRows, err := executionstorage.BindScyllaMySQLRunnerHistoryRows(binding, runner.rows)
	if err != nil {
		return zero, err
	}
	binding = append(binding, runnerSHA)
	digest, relations, ordered, err := executionstorage.BindMySQLReverseStageRows(binding, codec.rows)
	if err != nil {
		return zero, err
	}
	return MySQLScyllaCutoverFamilyProjection{Receipt: MySQLScyllaCutoverFamilyProjectionReceipt{Kind: cutoverFamilyMySQLProjectionKind,
		PlanSHA256: planSHA256, ArchiveSHA256: archiveSHA256, NativeSnapshotSHA256: archive.Plan.NativeSnapshotSHA256,
		DependencySHA256: archive.Plan.DependencySHA256, RowsSHA256: digest, AttemptsSHA256: attemptsSHA,
		RunnerHistorySHA256: runnerSHA, RunnerReceiptsSHA256: runner.receiptsSHA, RunnerReceipts: runner.receipts, RunnerRelations: runnerRelations,
		Relations: relations, ApproverAccounts: slices.Sorted(maps.Keys(approvers)),
		RunOwnerAccounts: slices.Sorted(maps.Keys(owners)), RequiredTextWidths: codec.widening, ProjectedTimeCells: codec.projection},
		Rows: ordered, Attempts: attempts, RunnerRows: runnerRows}, nil
}

func (archive MySQLScyllaCutoverFamilyArchive) familyProjectionRows() (map[string][]ScyllaMySQLReverseNativeRow, cutoverFamilyReturnInventory, error) {
	tables, err := cutoverFamilyReturnTables()
	if err != nil {
		return nil, cutoverFamilyReturnInventory{}, err
	}
	inventory := cutoverFamilyReturnInventory{commands: map[string]bool{}, heads: map[string]bool{}, partitions: map[string]bool{},
		graphs: map[string]string{}, receipts: map[string]string{}, locators: map[string]familyChildLocator{}}
	native := make(map[string][]ScyllaMySQLReverseNativeRow)
	for i, table := range tables {
		keys, values, err := reverseSourceColumns(table)
		if err != nil {
			return nil, inventory, err
		}
		columns := append(keys, values...)
		for _, cells := range archive.Tables[i].Rows {
			row := ScyllaMySQLReverseNativeRow{Table: table.name, Columns: columns, Cells: cells}
			if err := inventory.capture(table.name, columns, recommissionCells(row)); err != nil {
				return nil, inventory, err
			}
			native[table.name] = append(native[table.name], row)
		}
	}
	if len(inventory.commands) != archive.Plan.RootRuns || len(inventory.graphs) != archive.Plan.RootRuns+archive.Plan.ChildRuns ||
		len(inventory.receipts) != archive.Plan.ChildRuns+archive.Plan.SealedUnpublishedAttempts {
		return nil, inventory, errCutoverFamilyReturnLineage
	}
	return native, inventory, inventory.verifyCoordinates()
}

func projectCutoverFamilyAttempts(runs map[string]domain.Run, inventory cutoverFamilyReturnInventory, rows []ScyllaMySQLReverseNativeRow) ([]MySQLScyllaCutoverFamilyAttempt, error) {
	attempts := make([]MySQLScyllaCutoverFamilyAttempt, 0, len(inventory.receipts))
	for _, row := range rows {
		if row.number("kind") != runFamilyReceiptKind {
			continue
		}
		child := row.text("entry_id")
		locator := inventory.locators[child]
		var receipt runFamilyReceipt
		if err := json.Unmarshal(row.cell("payload"), &receipt); err != nil || receipt.Attempt != locator.Attempt ||
			receipt.Sealed != (runs[child].ID == "") || receipt.Operation == (gocql.UUID{}) || receipt.Workflow == "" ||
			!receipt.Sealed && receipt.Workflow != runs[child].WorkflowID {
			return nil, errCutoverFamilyReturnLineage
		}
		parent := runs[locator.Attempt.Parent]
		node := parent.Nodes[locator.Attempt.Node]
		if node == nil || node.Attempt < locator.Attempt.Number || receipt.Sealed && node.ChildRunID == child {
			return nil, errCutoverFamilyReturnLineage
		}
		attempt := MySQLScyllaCutoverFamilyAttempt{RootRunID: locator.Root, ChildRunID: child,
			ParentRunID: locator.Attempt.Parent, NodeID: locator.Attempt.Node, Attempt: locator.Attempt.Number, ProjectID: locator.Project,
			WorkflowID: receipt.Workflow, Operation: receipt.Operation, Sealed: receipt.Sealed, CurrentAttachment: node.ChildRunID == child}
		if receipt.Reference != nil {
			if !receipt.Reference.valid() {
				return nil, errCutoverFamilyReturnLineage
			}
			attempt.WorkflowGeneration, attempt.WorkflowFingerprint = receipt.Reference.Generation, receipt.Reference.Fingerprint
		}
		attempts = append(attempts, attempt)
	}
	slices.SortFunc(attempts, func(a, b MySQLScyllaCutoverFamilyAttempt) int { return strings.Compare(a.ChildRunID, b.ChildRunID) })
	return attempts, nil
}

func (codec *scyllaReverseCodec) projectCutoverFamilyArtifacts(runs map[string]domain.Run, manifests, chunks []ScyllaMySQLReverseNativeRow) error {
	blobs := make(map[string]ScyllaMySQLReverseNativeRow)
	for _, row := range manifests {
		if _, known := runs[row.text("run_id")]; known {
			blobs[row.text("artifact_key")] = row
		}
	}
	byUpload := make(map[gocql.UUID][]ScyllaMySQLReverseNativeRow)
	for _, row := range chunks {
		if raw := row.cell("upload_id"); len(raw) == len(gocql.UUID{}) {
			id := gocql.UUID(raw)
			byUpload[id] = append(byUpload[id], row)
		}
	}
	used := make(map[string]artifactManifest)
	for id, run := range runs {
		for _, artifact := range run.Artifacts {
			node := run.Nodes[artifact.NodeID]
			if artifact.RunID != id || artifact.ID == "" || artifact.BlobID == "" || artifact.Content != "" || node == nil ||
				artifact.Attempt <= 0 || artifact.Attempt > node.Attempt || artifact.CreatedAt.IsZero() {
				return errCutoverFamilyReturnLineage
			}
			key := artifactAddress(id, artifact.BlobID)
			manifest, found := used[key]
			if !found {
				row := blobs[key]
				raw := row.cell("upload_id")
				if len(raw) != len(gocql.UUID{}) {
					return errCutoverFamilyReturnLineage
				}
				manifest = artifactManifest{runID: row.text("run_id"), blobID: row.text("blob_id"), digest: row.text("digest"),
					upload: gocql.UUID(raw), size: row.number("size"), chunks: int(row.number("chunks"))}
				if !manifest.validFor(id, artifact.BlobID) {
					return errCutoverFamilyReturnLineage
				}
				if err := codec.addArtifactBlob(manifest, byUpload[manifest.upload]); err != nil {
					return err
				}
				used[key] = manifest
			}
			if artifact.Size != manifest.size || artifact.SHA256 != manifest.digest {
				return errCutoverFamilyReturnLineage
			}
			if err := codec.addArtifactRow(artifact); err != nil {
				return err
			}
		}
	}
	return nil
}
