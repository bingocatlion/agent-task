// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/domain"
)

var errScyllaReverseCheckpointHistory = errors.New("ScyllaDB reverse history requires verified retained workspace checkpoint evidence")

type scyllaReverseScriptSpan struct {
	script fixedNativeScriptEvidence
	nativeRunTimelineSpan
}

// Match the live Scylla timeline. A task-local sequence and its task ID
// survive intact. Each later task begins after its predecessor's high water mark.
func scyllaReverseScriptSpans(script fixedNativeScriptEvidence) ([]scyllaReverseScriptSpan, int64, error) {
	if isChainTask(script.TaskID) && len(script.Reworks) != 0 || !isChainTask(script.TaskID) && len(script.Prior) != 0 {
		return nil, 0, errors.New("ScyllaDB reverse history contains incompatible Shell chain or rework records")
	}
	attempts := make([]scyllaReverseScriptSpan, 0, len(script.Prior)+script.nodeAttempt())
	var cursor int64
	appendSpan := func(attempt fixedNativeScriptEvidence, nodeAttempt int) error {
		if attempt.Result == nil || attempt.Result.EventCursor < 0 || attempt.Result.EventCursor > math.MaxInt64-cursor {
			return errors.New("ScyllaDB reverse history cannot prove a settled Run timeline cursor")
		}
		attempts = append(attempts, scyllaReverseScriptSpan{script: attempt, nativeRunTimelineSpan: nativeRunTimelineSpan{
			taskID: attempt.TaskID, nodeID: attempt.NodeID, attempt: nodeAttempt, offset: cursor, cursor: attempt.Result.EventCursor}})
		cursor += attempt.Result.EventCursor
		return nil
	}
	for _, prior := range script.Prior {
		if err := appendSpan(prior, 1); err != nil {
			return nil, 0, err
		}
	}
	for i, prior := range script.Reworks {
		if err := appendSpan(prior.Script, i+1); err != nil {
			return nil, 0, err
		}
	}
	if err := appendSpan(script, script.nodeAttempt()); err != nil {
		return nil, 0, err
	}
	return attempts, cursor, nil
}

func (span scyllaReverseScriptSpan) timeline(run domain.Run) nativeRunTimeline {
	return nativeRunTimeline{run: run, task: span.taskID, node: span.nodeID, cursor: span.cursor,
		attempt: span.attempt, offset: span.offset}
}

func (span scyllaReverseScriptSpan) matchesTask(row scyllaTaskRow) bool {
	result := span.script.Result
	return row.id == span.taskID && row.node == span.nodeID && row.runner == span.script.RunnerID &&
		row.maxAttempts == fixedNativeScriptAttempt && bytes.Equal(row.input, span.script.Input) &&
		row.version == result.TaskVersion && row.operation == result.TaskOperation &&
		row.eventCursor == result.EventCursor && row.attempt == result.RunnerAttempt
}

// Validate the Run-side chain before projecting any of its Runner attempts.
// Task authorities and blob bytes are verified independently against the chain.
func checkScyllaReverseRework(command runCommand, rawScript []byte, checkpoints reverseCheckpointInventory) error {
	script := command.nativeScript
	if (script.lastReworkCheckpoint() != nil) != checkpoints.runs[command.run.ID] {
		return errScyllaReverseCheckpointHistory
	}
	if len(script.Reworks) == 0 {
		return nil
	}
	run, approval, cleanup := command.run, command.nativeApproval, command.workspaceCleanup
	definition, gate, err := fixedNativeWorkflowNodes(run)
	if err != nil || run.WorkflowSnapshot.Status != "published" || definition.ID != script.NodeID ||
		gate.RejectTo != definition.ID || gate.MaxReworks > 0 && len(script.Reworks) > gate.MaxReworks ||
		len(run.RepositoryContexts()) != 0 || run.Status != "succeeded" || command.nativeCheckpoint != nil && !checkpoints.runs[run.ID] ||
		approval == nil || approval.Decision == nil || cleanup == nil || cleanup.Receipt == nil ||
		script.Result == nil || script.Result.Generation != run.Generation ||
		validateFixedNativeReworkHistory(command, *script, true) != nil || validateFixedNativeApproval(command, true) != nil {
		return errors.New("ScyllaDB reverse history requires exact settled fixed Runner Shell rework and final approval")
	}
	current := run.Nodes[script.NodeID]
	if current.Status != "succeeded" || current.Attempt != script.nodeAttempt() || current.ReworkCount != len(script.Reworks) {
		return errors.New("ScyllaDB reverse history cannot prove the final reworked Shell attempt")
	}
	encoded, err := encodeFixedNativeScriptEvidence(*script)
	if err != nil || !bytes.Equal(encoded, rawScript) {
		return errors.New("ScyllaDB reverse history found unsupported native rework evidence fields")
	}
	gateHistory := make([]domain.Artifact, 0, script.nodeAttempt())
	rejections := make(map[string]int, len(script.Reworks))
	for i, prior := range script.Reworks {
		decision := prior.Decision
		body := decision.body(definition.ID, i+1)
		if decision.WorkspaceIdentity != cleanup.WorkspaceIdentity || decision.Blob.Size != int64(len(body)) ||
			decision.Blob.SHA256 != artifactDigest([]byte(body)) {
			return errors.New("ScyllaDB reverse history has changed rejection actor, feedback or workspace evidence")
		}
		gateHistory = append(gateHistory, prior.artifact(run.ID, i+1))
		rejections["gate.rejected:"+prior.Script.TaskID] = i + 1
	}
	gateHistory = append(gateHistory, approval.artifact(run.ID))
	var auditAttempt int
	for _, event := range run.Events {
		if event.Type != "gate.rejected" {
			continue
		}
		next := rejections[event.ID]
		if next != auditAttempt+1 || event.RunID != run.ID || event.NodeID != gate.ID {
			return errors.New("ScyllaDB reverse history has missing, detached or out-of-order rejection audit")
		}
		decision := script.Reworks[next-1].Decision
		if event.Message != "打回到 "+definition.ID+"："+decision.Reason ||
			event.Timestamp.Before(time.UnixMilli(decision.DecidedMS)) {
			return errors.New("ScyllaDB reverse history has mismatched prior rejection audit")
		}
		auditAttempt = next
	}
	var actual []domain.Artifact
	for _, artifact := range run.Artifacts {
		if artifact.NodeID == gate.ID {
			actual = append(actual, artifact)
		}
	}
	if auditAttempt != len(script.Reworks) || !slices.Equal(gateHistory, actual) {
		return errors.New("ScyllaDB reverse history is missing exact rejection or final approval artifacts and audit")
	}
	return nil
}

// Validate the original task action, workspace and complete attempt-scoped
// output set, including each task's immutable upload IDs.
func (span scyllaReverseScriptSpan) checkContinuedTask(run domain.Run, row scyllaTaskRow, task domain.RunnerTask,
	current fixedNativeScriptEvidence, workspaceIdentity string,
) error {
	if len(current.Reworks) == 0 && !isChainTask(current.TaskID) {
		return nil
	}
	var definition domain.WorkflowNode
	if isChainTask(current.TaskID) {
		// The chain graph validator has already rebuilt each exact input.
		index := slices.IndexFunc(run.WorkflowSnapshot.Nodes, func(node domain.WorkflowNode) bool { return node.ID == span.nodeID })
		if index < 0 || run.WorkflowSnapshot.Nodes[index].Type != "script" {
			return errors.New("ScyllaDB reverse history found a detached Shell chain task")
		}
		definition = run.WorkflowSnapshot.Nodes[index]
	} else {
		var expectedIdentity, feedback string
		if span.attempt > 1 {
			decision := current.Reworks[span.attempt-2].Decision
			expectedIdentity, feedback = decision.WorkspaceIdentity, decision.feedback()
		}
		expected, err := buildFixedNativeScriptTask(run, span.attempt, expectedIdentity, feedback)
		if err != nil {
			return err
		}
		input, err := encodeTaskInput(expected)
		if err != nil || !bytes.Equal(input, row.input) {
			return errors.New("ScyllaDB reverse history found a changed original or reworked Shell input")
		}
		definition, err = fixedNativeScriptNode(run)
		if err != nil {
			return err
		}
	}
	result, err := encodeTaskSnapshot(scyllaTaskResult{task.ExitCode, task.Result, task.Error, task.Artifacts, task.Outputs})
	if err != nil || !bytes.Equal(result, row.result) || task.Status != domain.RunnerTaskSuccess ||
		task.ExitCode == nil || *task.ExitCode != 0 || task.StartedAt == nil || task.CompletedAt == nil ||
		task.Outputs == nil || task.Outputs.WorkspaceIdentity != workspaceIdentity || len(task.Artifacts) != 0 ||
		len(task.Outputs.Patches) != 0 || len(task.Outputs.Files) != 0 {
		return errors.New("ScyllaDB reverse history found a changed terminal Shell task or workspace")
	}
	if span.attempt <= len(current.Reworks) && row.completed > current.Reworks[span.attempt-1].Gate.PendingMS {
		return errors.New("ScyllaDB reverse history found a rework receipt before its Runner task finished")
	}
	reported := make([]domain.Artifact, 0, len(task.Outputs.FileBlobs))
	for _, contract := range definition.ArtifactOutputs {
		blob, found := task.Outputs.FileBlobs[contract.Path]
		if !found {
			if contract.Required {
				return errors.New("ScyllaDB reverse history is missing a required prior or final Shell output")
			}
			continue
		}
		if blob.ID != domain.RunnerOutputBlobID(task.ID, contract.Path, task.Attempt) ||
			!validMySQLHistorySHA256(blob.SHA256) || blob.Size < 0 {
			return errors.New("ScyllaDB reverse history has a detached Shell output blob")
		}
		media := contract.MediaType
		if media == "" {
			media = "text/markdown"
		}
		reported = append(reported, domain.Artifact{ID: "artifact-sc-" + blob.ID, RunID: run.ID, NodeID: task.NodeID,
			Attempt: span.attempt, Name: contract.Name, Path: contract.Path, MediaType: media, BlobID: blob.ID,
			Size: blob.Size, SHA256: blob.SHA256, CreatedAt: *task.CompletedAt})
	}
	actual := make([]domain.Artifact, 0, len(reported))
	for _, artifact := range run.Artifacts {
		if artifact.NodeID == task.NodeID && artifact.Attempt == span.attempt {
			actual = append(actual, artifact)
		}
	}
	if len(reported) != len(task.Outputs.FileBlobs) || !slices.Equal(reported, actual) {
		return errors.New("ScyllaDB reverse history did not preserve the exact attempt-scoped Shell outputs")
	}
	return nil
}
