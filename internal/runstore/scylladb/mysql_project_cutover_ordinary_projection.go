// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"
)

const cutoverOrdinaryMySQLProjectionKind = "scylladb-mysql-cutover-ordinary-projection-v5"

type MySQLScyllaCutoverOrdinaryProjectionReceipt struct {
	Kind                 string         `json:"kind"`
	PlanSHA256           string         `json:"planSha256"`
	ArchiveSHA256        string         `json:"archiveSha256"`
	NativeSnapshotSHA256 string         `json:"nativeSnapshotSha256"`
	RowsSHA256           string         `json:"rowsSha256"`
	Relations            map[string]int `json:"relations"`
	WorkflowRevisions    int            `json:"workflowRevisions"`
	InlineWorkflowRuns   int            `json:"inlineWorkflowRuns"`
	WorkflowsSHA256      string         `json:"workflowsSha256"`
	RunnerRowsSHA256     string         `json:"runnerRowsSha256"`
	RunnerRelations      map[string]int `json:"runnerRelations"`
	ImportedCommands     int            `json:"importedCommands"`
	FamilyCommands       int            `json:"familyCommands"`
	UnsettledCommands    int            `json:"unsettledCommands"`
	SealedCommands       int            `json:"sealedCommands"`
	ProjectedSeals       int            `json:"projectedSeals,omitempty"`
	DeletedCommands      int            `json:"deletedCommands"`
	ProjectedDeletions   int            `json:"projectedDeletions,omitempty"`
	AbandonedCommands    int            `json:"abandonedCommands"`
	RunnerTimelineRuns   int            `json:"runnerTimelineRuns"`
	RunnerDeferredRuns   int            `json:"runnerDeferredRuns"`
	RequiredTextWidths   map[string]int `json:"requiredTextWidths"`
	ProjectedTimeCells   map[string]int `json:"projectedTimeCells"`
}

type MySQLScyllaCutoverOrdinaryProjection struct {
	Receipt       MySQLScyllaCutoverOrdinaryProjectionReceipt
	Rows          []executionstorage.MySQLReverseStageRow `json:"-"`
	RunnerRows    []executionstorage.MySQLReverseStageRow `json:"-"`
	Workflows     []domain.WorkflowDefinition             `json:"-"`
	DeletedRunIDs []string                                `json:"-"`
}

var errCutoverOrdinaryProjection = errors.New("ScyllaDB native ordinary Run projection differs from its archived dispatch or graph")

func isCutoverNativeDeleted(row ScyllaMySQLReverseNativeRow) bool {
	return row.text("command_state") == commandDeleted && len(row.cell("mysql_dispatch_origin")) == 0
}

// ProjectMySQLOrdinaryRows binds settled native ordinary Runs to the verified
// archive. Historical SQL aliases remain in their original SQL history. The
// receipt binds Runner history present in the archive and counts runs that
// require additional native evidence. This projection grants no runtime authority.
func (archive MySQLScyllaCutoverFamilyArchive) ProjectMySQLOrdinaryRows(planSHA256, archiveSHA256 string) (MySQLScyllaCutoverOrdinaryProjection, error) {
	var zero MySQLScyllaCutoverOrdinaryProjection
	if !validMySQLHistorySHA256(archiveSHA256) {
		return zero, errors.New("ScyllaDB ordinary projection requires the verified archive file digest")
	}
	if err := archive.Verify(planSHA256); err != nil {
		return zero, err
	}
	native, family, err := archive.familyProjectionRows()
	if err != nil {
		return zero, err
	}
	proof := MySQLScyllaCutoverOrdinaryProjectionReceipt{Kind: cutoverOrdinaryMySQLProjectionKind,
		PlanSHA256: planSHA256, ArchiveSHA256: archiveSHA256, NativeSnapshotSHA256: archive.Plan.NativeSnapshotSHA256}
	codec := &scyllaReverseCodec{projection: map[string]int{}, widths: map[string]int{}, widening: map[string]int{}}
	ordinary := make(map[string]domain.Run)
	ordinaryCommands := make(map[string]ScyllaMySQLReverseNativeRow)
	imported := make(map[string]bool)
	deleted := make(map[string]bool)
	sealClocks := make(map[string]int64, len(archive.OrdinarySealClocks))
	for _, seal := range archive.OrdinarySealClocks {
		sealClocks[seal.Address] = seal.WriteMicros
	}
	for _, row := range native[runCommandTable] {
		command := runCommand{address: row.text("command_id"), projectID: row.text("project_id"),
			key: row.text("dispatch_key"), fingerprint: row.text("fingerprint"), state: row.text("command_state"),
			version: row.number("command_version")}
		if command.version < 1 {
			return zero, errCutoverOrdinaryProjection
		}
		if origin := row.cell("mysql_dispatch_origin"); len(origin) != 0 {
			command.mySQLOrigin, err = decodeMySQLDispatchOrigin(origin, command)
			if err != nil {
				return zero, fmt.Errorf("ordinary Run imported command: %w", err)
			}
		}
		id, err := command.publicRunID()
		if err != nil {
			return zero, fmt.Errorf("ordinary Run command identity: %w", err)
		}
		switch {
		case command.mySQLOrigin != nil:
			proof.ImportedCommands++
			if id != "" {
				imported[id] = true
			}
		case command.state == commandFamily:
			proof.FamilyCommands++
		case command.state == commandSealed:
			proof.SealedCommands++
			if clock := sealClocks[command.address]; clock > 0 {
				codec.requiresTextWidth("run_dispatch_keys.dispatch_key", command.key, 128)
				if err := codec.add("run_dispatch_keys", map[string]any{"project_id": command.projectID, "dispatch_key": command.key,
					"run_id": "", "fingerprint": "", "created_at": time.UnixMicro(clock).UTC()}); err != nil {
					return zero, err
				}
				proof.ProjectedSeals++
			}
		case command.state == commandDeleted:
			proof.DeletedCommands++
			if archive.Plan.OrdinaryDeletedDispatches == 0 {
				continue
			}
			run, pending, err := decodeCutoverOrdinaryRun(command, id, row)
			if err != nil || pending || family.graphs[id] != "" || ordinary[id].ID != "" || deleted[id] {
				return zero, errors.Join(errCutoverOrdinaryProjection, err)
			}
			// A deleted Issue Run may also have a durable Issue deletion
			// receipt. Keep the combined handoff closed until it is covered.
			if run.ExecutionContext.IssueID != "" || issueRunKeyPattern.MatchString(command.key) || len(row.cell("issue_deletion_id")) != 0 {
				continue
			}
			if err := codec.add("run_dispatch_keys", map[string]any{"project_id": command.projectID, "dispatch_key": command.key,
				"run_id": id, "fingerprint": command.fingerprint, "created_at": codec.date("run_dispatch_keys.created_at", run.CreatedAt)}); err != nil {
				return zero, err
			}
			ordinaryCommands[id] = row
			deleted[id] = true
			proof.ProjectedDeletions++
		case command.state == commandAbandoned:
			proof.AbandonedCommands++
		case command.state == commandActive:
			run, pending, err := projectCutoverOrdinaryRun(codec, command, id, row, &proof)
			if err != nil {
				return zero, fmt.Errorf("ordinary Run graph projection: %w", err)
			}
			if pending {
				proof.UnsettledCommands++
				continue
			}
			if family.graphs[id] != "" || ordinary[id].ID != "" || deleted[id] {
				return zero, errCutoverOrdinaryProjection
			}
			ordinary[id] = run
			ordinaryCommands[id] = row
		default:
			return zero, errCutoverOrdinaryProjection
		}
	}
	for id := range imported {
		if ordinary[id].ID != "" || family.graphs[id] != "" || deleted[id] {
			return zero, errCutoverOrdinaryProjection
		}
	}
	if err := codec.projectCutoverRunArtifacts(ordinary, native[artifactBlobTable], native[artifactChunkTable]); err != nil {
		return zero, fmt.Errorf("ordinary Run artifact projection: %w", err)
	}
	workflows, inline, err := cutoverOrdinaryWorkflowRevisions(ordinary, native[workflowTable])
	if err != nil {
		return zero, err
	}
	proof.WorkflowRevisions, proof.InlineWorkflowRuns = len(workflows), inline
	proof.WorkflowsSHA256, err = hashMySQLScyllaReport(workflows)
	if err != nil {
		return zero, err
	}
	binding := []string{proof.Kind, planSHA256, archiveSHA256, proof.NativeSnapshotSHA256, proof.WorkflowsSHA256}
	runnerRows, err := codec.projectCutoverOrdinaryRunnerHistory(ordinaryCommands, native, &proof)
	if err != nil {
		return zero, fmt.Errorf("ordinary Run Runner history: %w", err)
	}
	proof.RunnerRowsSHA256, proof.RunnerRelations, runnerRows, err = executionstorage.BindScyllaMySQLRunnerHistoryRows(binding, runnerRows)
	if err != nil {
		return zero, fmt.Errorf("ordinary Run Runner row binding: %w", err)
	}
	digest, relations, ordered, err := executionstorage.BindScyllaMySQLCutoverRunRows(append(binding, proof.RunnerRowsSHA256), codec.rows)
	if err != nil {
		return zero, fmt.Errorf("ordinary Run graph row binding: %w", err)
	}
	proof.RowsSHA256, proof.Relations = digest, relations
	proof.RequiredTextWidths, proof.ProjectedTimeCells = codec.widening, codec.projection
	return MySQLScyllaCutoverOrdinaryProjection{Receipt: proof, Rows: ordered, RunnerRows: runnerRows, Workflows: workflows,
		DeletedRunIDs: slices.Sorted(maps.Keys(deleted))}, nil
}

func decodeCutoverOrdinaryRun(command runCommand, id string, row ScyllaMySQLReverseNativeRow) (domain.Run, bool, error) {
	var run domain.Run
	payload := row.cell("run_payload")
	generation := row.number("lease_generation")
	if !validMySQLHistorySHA256(command.fingerprint) || generation < 0 || generation > math.MaxInt32 ||
		decodeRunGraph(payload, &run) != nil || run.ID != id || run.ExecutionContext.RunID != id ||
		run.ExecutionContext.ProjectID != command.projectID || run.ExecutionContext.ParentRunID != "" ||
		run.Status != row.text("run_status") || !validRunStatus(run.Status) || run.CreatedAt.IsZero() ||
		run.UpdatedAt.Before(run.CreatedAt) || run.Generation != 0 || run.OwnerInstanceID != "" || !run.LeaseUntil.IsZero() {
		return domain.Run{}, false, errCutoverOrdinaryProjection
	}
	if !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() ||
		row.text("lease_owner") != "" || row.number("lease_until_ms") != 0 ||
		(run.AdmissionState != "" && run.AdmissionState != FixedAdmissionReleased) {
		return domain.Run{}, true, nil
	}
	canonical, err := encodeRunGraph(run)
	if err != nil || !bytes.Equal(canonical, payload) {
		return domain.Run{}, false, errors.Join(errors.New("ScyllaDB ordinary Run graph differs from its canonical archived bytes"), err)
	}
	run.Generation = int(generation)
	return run, false, nil
}

func projectCutoverOrdinaryRun(codec *scyllaReverseCodec, command runCommand, id string, row ScyllaMySQLReverseNativeRow,
	proof *MySQLScyllaCutoverOrdinaryProjectionReceipt,
) (domain.Run, bool, error) {
	run, pending, err := decodeCutoverOrdinaryRun(command, id, row)
	if err != nil || pending {
		return run, pending, err
	}
	var cursor int64
	if script := row.cell("native_script"); len(script) != 0 {
		evidence, err := readFixedNativeScriptEvidence(script)
		if err != nil || evidence.Result == nil || evidence.Result.RunnerLeaseExpired {
			return domain.Run{}, false, errCutoverOrdinaryProjection
		}
		_, cursor, err = scyllaReverseScriptSpans(evidence)
		if err != nil {
			return domain.Run{}, false, err
		}
		proof.RunnerTimelineRuns++
	}
	bucket := runstore.PlatformAdmissionBucketKey
	if run.ConcurrencyExempt {
		bucket = runstore.RunnerAdmissionBucketKey(run.ExecutionContext.ExecutionRunnerID)
	}
	if err := codec.addRunRow(run, row.cell("run_payload"), bucket, "", cursor, cursor); err != nil {
		return domain.Run{}, false, err
	}
	if err := codec.add("run_dispatch_keys", map[string]any{"project_id": command.projectID,
		"dispatch_key": command.key, "fingerprint": command.fingerprint, "run_id": id,
		"created_at": codec.date("run_dispatch_keys.created_at", run.CreatedAt)}); err != nil {
		return domain.Run{}, false, err
	}
	if err := codec.addRunGraphTimeline(run, true); err != nil {
		return domain.Run{}, false, err
	}
	return run, false, nil
}

func cutoverOrdinaryWorkflowRevisions(runs map[string]domain.Run, rows []ScyllaMySQLReverseNativeRow) ([]domain.WorkflowDefinition, int, error) {
	ids := make(map[string]bool)
	required := make(map[cutoverFamilyWorkflowKey]bool)
	inline := make(map[string]bool)
	for _, run := range runs {
		snapshot, scope := run.WorkflowSnapshot, run.ExecutionContext
		if !validProjectID(run.WorkflowID) || run.WorkflowID != snapshot.ID {
			return nil, 0, fmt.Errorf("ordinary Run workflow projection: %w: Run workflow coordinates", errCutoverFamilyWorkflow)
		}
		// Earlier native submissions kept the coordinates only in the
		// verified graph. Preserve that context while rejecting partial or
		// inconsistent coordinates when a submitter supplied them.
		legacy := scope.WorkflowID == "" && scope.WorkflowVersion == 0
		if !legacy && (scope.WorkflowID != run.WorkflowID || scope.WorkflowVersion != snapshot.Version) {
			return nil, 0, fmt.Errorf("ordinary Run workflow projection: %w: Run workflow coordinates", errCutoverFamilyWorkflow)
		}
		// The original offline Worker could submit a complete inline
		// workflow. It has no published catalog revision to install.
		if legacy && snapshot.Version == 0 && snapshot.Revision == 0 && snapshot.PublishedRevision == 0 &&
			snapshot.Status == "" && !snapshot.Generic && snapshot.ProjectID == scope.ProjectID && len(snapshot.Nodes) > 0 {
			inline[run.ID] = true
			continue
		}
		if snapshot.Version < 1 || snapshot.Revision < 1 {
			return nil, 0, fmt.Errorf("ordinary Run workflow projection: %w: invalid catalog revision", errCutoverFamilyWorkflow)
		}
		ids[snapshot.ID] = true
		required[familyWorkflowKey(snapshot)] = true
	}
	selected := make(map[cutoverFamilyWorkflowKey]domain.WorkflowDefinition)
	for _, row := range rows {
		if !ids[row.text("workflow_id")] {
			continue
		}
		definition, present, err := cutoverFamilyWorkflowDefinition(row)
		if err != nil {
			return nil, 0, fmt.Errorf("ordinary Run workflow projection: %w", err)
		}
		key := familyWorkflowKey(definition)
		if !present || !required[key] {
			continue
		}
		if prior, exists := selected[key]; exists && !workflowstore.SameRevision(prior, definition) {
			return nil, 0, fmt.Errorf("ordinary Run workflow projection: %w: conflicting copies of exact workflow revision", errCutoverFamilyWorkflow)
		}
		selected[key] = definition
	}
	for _, run := range runs {
		if inline[run.ID] {
			continue
		}
		definition, found := selected[familyWorkflowKey(run.WorkflowSnapshot)]
		if !found || !matchesFamilyWorkflowRun(definition, run) {
			return nil, 0, fmt.Errorf("ordinary Run workflow projection: %w: missing or conflicting archived revision", errCutoverFamilyWorkflow)
		}
	}
	return sortedCutoverWorkflowDefinitions(selected), len(inline), nil
}
