// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

// CompleteFixedNativeScript projects an immutable Runner receipt into the run
// while the exact Worker still holds the lease. The caller supplies stores,
// never an exit status, event cursor or artifact reference to persist.
func (r *RunsRepo) CompleteFixedNativeScript(ctx context.Context, fence FixedWorkerLeaseFence,
	tasks *RunnerTasksRepo, artifacts *ArtifactsRepo,
) (domain.Run, error) {
	prefix := strings.TrimSuffix(r.table, runCommandTable)
	if !r.nativeScripts || tasks == nil || artifacts == nil || artifacts.runs == nil ||
		tasks.session != r.session || tasks.authority != prefix+taskAuthorityTable ||
		artifacts.runs.session != r.session || artifacts.runs.table != r.table {
		return domain.Run{}, ErrFixedNativeScriptConflict
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range fixedNativeScriptCASAttempts {
		command, err := r.loadFixedWorkerLeaseCommand(ctx, fence.FirstClaim, true)
		if err != nil {
			return domain.Run{}, err
		}
		if command.nativeScript == nil {
			return domain.Run{}, ErrFixedNativeScriptConflict
		}
		intent := *command.nativeScript
		if result := intent.Result; result != nil {
			if result.WorkerID == fence.WorkerID && result.Generation == fence.Generation && command.state == commandActive {
				return command.run, nil
			}
			return domain.Run{}, runstore.ErrRunLeaseLost
		}
		if err := validateFixedWorkerLeaseCommand(command, fence); err != nil {
			return domain.Run{}, err
		}
		row, err := tasks.readTask(ctx, intent.TaskID, true)
		if err != nil {
			return domain.Run{}, err
		}
		if command.run.CancelRequested && !row.terminal() {
			if err := tasks.cancelNativeTask(ctx, command, row); err != nil {
				return domain.Run{}, err
			}
			row, err = tasks.readTask(ctx, intent.TaskID, true)
			if err != nil {
				return domain.Run{}, err
			}
		}
		if row.version == 0 || !row.terminal() {
			return domain.Run{}, ErrFixedNativeScriptPending
		}
		run, err := projectFixedNativeResult(ctx, command, intent, row, artifacts)
		if err != nil {
			return domain.Run{}, err
		}
		intent.Result = &fixedNativeScriptResult{RunnerAttempt: row.attempt, TaskVersion: row.version, TaskOperation: row.operation,
			EventCursor: row.eventCursor, WorkerID: fence.WorkerID, Generation: fence.Generation, RunnerLeaseExpired: row.leaseExpired}
		var pendingApproval *fixedNativeApprovalEvidence
		var approval domain.WorkflowNode
		var resumeIdentity string
		if isChainTask(intent.TaskID) {
			nodes, gates, err := nativeChain(run)
			if err != nil {
				return domain.Run{}, err
			}
			stage := len(intent.Prior) + 1
			approval = gates.at(stage).WorkflowNode
			if run.Status == "succeeded" && stage < len(nodes) {
				task, err := row.task()
				if err != nil {
					return domain.Run{}, err
				}
				if approval.ID != "" {
					resumeIdentity = task.Outputs.WorkspaceIdentity
				} else {
					intent, err = advanceNativeChain(&run, nodes, intent, task.Outputs.WorkspaceIdentity, command.serverNow)
					if err != nil {
						return domain.Run{}, err
					}
				}
			}
		} else {
			_, approval, err = fixedNativeWorkflowNodes(run)
		}
		if err != nil {
			return domain.Run{}, err
		}
		if approval.ID != "" && run.Status == "succeeded" {
			if !r.nativeApprovals || !r.nativeCleanup {
				return domain.Run{}, ErrFixedNativeScriptUnsupported
			}
			gate := run.Nodes[approval.ID]
			if gate.Status != "pending" || gate.Attempt != intent.nodeAttempt()-1 || gate.ReworkCount != 0 || gate.Approval != nil ||
				!gate.StartedAt.IsZero() || !gate.FinishedAt.IsZero() || gate.ChildRunID != "" {
				return domain.Run{}, ErrFixedNativeScriptConflict
			}
			now := laterTime(time.UnixMilli(intent.PreparedMS).UTC(), command.serverNow)
			pendingApproval = &fixedNativeApprovalEvidence{NodeID: approval.ID, TaskID: intent.TaskID,
				Source: *intent.Result, PendingMS: now.UnixMilli(), ResumeIdentity: resumeIdentity}
			gate.Status, gate.Attempt, gate.StartedAt = "waiting_approval", intent.nodeAttempt(), now
			run.Status = "waiting"
			run.OwnerInstanceID, run.LeaseUntil = "", time.Time{}
			appendFixedNativeApprovalEvent(&run, *pendingApproval, now, "gate.waiting", "等待人工审批")
		}
		if applied, err := r.writeFixedNativeScript(ctx, command, intent, &run, pendingApproval, liveLease); err != nil {
			return domain.Run{}, err
		} else if applied {
			return run, nil
		}
	}
	return domain.Run{}, ErrFixedNativeScriptConflict
}

func projectFixedNativeResult(ctx context.Context, command runCommand, intent fixedNativeScriptEvidence, row scyllaTaskRow,
	artifacts *ArtifactsRepo,
) (domain.Run, error) {
	run := command.run
	if row.run != run.ID || row.id != intent.TaskID || row.runner != intent.RunnerID || row.node != intent.NodeID ||
		row.maxAttempts != fixedNativeScriptAttempt || !bytes.Equal(row.input, intent.Input) ||
		row.completed <= 0 || row.attempt < intent.StartedAttempt || row.attempt > fixedNativeScriptAttempt {
		return domain.Run{}, ErrFixedNativeScriptConflict
	}
	task, err := row.task()
	if err != nil {
		return domain.Run{}, err
	}
	var definition, approval domain.WorkflowNode
	lastScript := true
	if isChainTask(intent.TaskID) {
		nodes, _, err := nativeChain(run)
		if err != nil || len(intent.Prior) >= len(nodes) || nodes[len(intent.Prior)].ID != intent.NodeID {
			return domain.Run{}, ErrFixedNativeScriptConflict
		}
		definition = nodes[len(intent.Prior)]
		lastScript = len(intent.Prior)+1 == len(nodes)
	} else {
		definition, approval, err = fixedNativeWorkflowNodes(run)
	}
	if err != nil {
		return domain.Run{}, err
	}
	if task.Status == domain.RunnerTaskSuccess && (row.leaseExpired || intent.StartedAttempt != row.attempt ||
		row.attempt != fixedNativeScriptAttempt || row.started <= 0 || task.ExitCode == nil || *task.ExitCode != 0) {
		return domain.Run{}, ErrFixedNativeScriptConflict
	}
	var reported []domain.Artifact
	var state, message string
	if run.CancelRequested {
		if row.leaseExpired {
			return domain.Run{}, ErrFixedAdmissionCleanupRequired
		}
		if row.attempt == 0 && (task.Status != domain.RunnerTaskCanceled || row.started != 0 || row.eventCursor != 0) {
			return domain.Run{}, ErrFixedNativeScriptConflict
		}
		state, message = "cancelled", "运行已按请求取消"
	} else {
		var missing string
		reported, missing, err = collectFixedNativeArtifacts(ctx, artifacts, run.ID, definition, task, intent.nodeAttempt())
		if err != nil {
			return domain.Run{}, err
		}
		state, message = fixedNativeResultStatus(task, missing)
	}
	if (approval.ID != "" || isChainTask(intent.TaskID)) && state == "succeeded" && (task.Invocation == nil || !task.Invocation.RequireWorkspaceIdentity ||
		task.Outputs == nil || !domain.ValidRunnerWorkspaceIdentity(task.Outputs.WorkspaceIdentity) ||
		len(intent.Prior) > 0 && task.Outputs.WorkspaceIdentity != intent.Identity || len(intent.Reworks) != 0 && task.Outputs.WorkspaceIdentity != intent.Reworks[len(intent.Reworks)-1].Decision.WorkspaceIdentity) {
		return domain.Run{}, ErrFixedAdmissionCleanupRequired
	}
	node := run.Nodes[intent.NodeID]
	node.Status, node.Output, node.FinishedAt = state, boundedNativeResult(task.Result, 8<<10), command.serverNow
	if state != "succeeded" {
		node.Error = message
	}
	run.Status, run.CancelRequested, run.PauseRequested = state, false, false
	if lastScript || state != "succeeded" {
		run.OwnerInstanceID, run.LeaseUntil = "", time.Time{}
	}
	previousCount := max(run.ArtifactCount, len(run.Artifacts))
	if len(reported) > math.MaxInt-previousCount {
		return domain.Run{}, ErrFixedNativeScriptConflict
	}
	run.Artifacts = append(run.Artifacts, reported...)
	run.ArtifactCount = previousCount + len(reported)
	appendFixedNativeScriptEvent(&run, intent, command.serverNow, "node."+state, message)
	return run, nil
}

func fixedNativeResultStatus(task domain.RunnerTask, missing string) (state, message string) {
	switch task.Status {
	case domain.RunnerTaskSuccess:
		if missing != "" {
			return "failed", "脚本退出成功，但缺少必需产物 " + boundedNativeResult(missing, 512)
		}
		return "succeeded", "执行机器已保存脚本结果"
	case domain.RunnerTaskCanceled:
		return "cancelled", "执行机器已取消脚本"
	default:
		if task.Error != "" {
			return "failed", boundedNativeResult(task.Error, 4<<10)
		}
		return "failed", "执行机器上的脚本失败"
	}
}

func boundedNativeResult(value string, limit int) string {
	if len(value) > limit {
		value = value[:limit]
	}
	return strings.ToValidUTF8(value, "�")
}

func collectFixedNativeArtifacts(ctx context.Context, artifacts *ArtifactsRepo, runID string, node domain.WorkflowNode,
	task domain.RunnerTask, nodeAttempt int,
) ([]domain.Artifact, string, error) {
	return collectNativeScriptArtifacts(ctx, artifacts.ArtifactBlob, runID, node, task, nodeAttempt)
}

func collectNativeScriptArtifacts(ctx context.Context,
	lookup func(context.Context, string, string) (domain.ArtifactBlob, error), runID string, node domain.WorkflowNode,
	task domain.RunnerTask, nodeAttempt int,
) ([]domain.Artifact, string, error) {
	if len(task.Artifacts) != 0 {
		return nil, "", ErrFixedNativeScriptConflict
	}
	var blobs map[string]domain.ArtifactBlob
	if task.Outputs != nil {
		if len(task.Outputs.Files) != 0 || len(task.Outputs.Patches) != 0 {
			return nil, "", ErrFixedNativeScriptConflict
		}
		blobs = task.Outputs.FileBlobs
	}
	reported := make([]domain.Artifact, 0, len(blobs))
	var missing string
	for _, contract := range node.ArtifactOutputs {
		claim, ok := blobs[contract.Path]
		if !ok {
			if contract.Required && missing == "" {
				missing = contract.Path
			}
			continue
		}
		id := domain.RunnerOutputBlobID(task.ID, contract.Path, task.Attempt)
		if task.Attempt != fixedNativeScriptAttempt || claim.ID != id {
			return nil, "", ErrFixedNativeScriptConflict
		}
		blob, err := lookup(ctx, runID, id)
		if errors.Is(err, runstore.ErrArtifactNotFound) || err == nil && blob != claim {
			return nil, "", fmt.Errorf("%w: output %s does not match its published manifest", ErrFixedNativeScriptConflict, contract.Path)
		}
		if err != nil {
			return nil, "", err
		}
		media := contract.MediaType
		if media == "" {
			media = "text/markdown"
		}
		reported = append(reported, domain.Artifact{ID: "artifact-sc-" + id, RunID: runID, NodeID: node.ID,
			Attempt: nodeAttempt, Name: contract.Name, Path: contract.Path, MediaType: media,
			BlobID: id, Size: blob.Size, SHA256: blob.SHA256, CreatedAt: *task.CompletedAt})
	}
	if len(reported) != len(blobs) {
		return nil, "", ErrFixedNativeScriptConflict
	}
	return reported, missing, nil
}
