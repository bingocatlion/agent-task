// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

var (
	ErrFixedNativeReworkTarget     = errors.New("ScyllaDB rework requires the exact upstream Shell configured by the waiting gate")
	ErrFixedNativeReworkLimit      = errors.New("ScyllaDB native gate rework limit reached")
	ErrFixedNativeReworkRunner     = errors.New("the original Runner must support bound script rework")
	ErrFixedNativeReworkCheckpoint = errors.New("the workspace checkpoint cannot be bound to the rejected gate")
)

// RejectFixedNativeRun archives the previous terminal attempt and prepares
// its one successor under the same command decision and held ticket.
func (r *RunsRepo) RejectFixedNativeRun(ctx context.Context, runID, projectID string, req domain.RejectRequest,
	actor FixedNativeApprovalActor, tasks *RunnerTasksRepo, artifacts *ArtifactsRepo,
) (domain.Run, error) {
	if !r.nativeApprovals || !r.nativeCleanup || artifacts == nil || artifacts.runs == nil ||
		artifacts.runs.session != r.session || artifacts.runs.table != r.table || r.validateNativeCleanupTasks(tasks) != nil {
		return domain.Run{}, ErrFixedNativeScriptUnsupported
	}
	_, validLogin := accountLogin(actor.Login)
	if actor.UserID <= 0 || actor.UserID > maxAccountID || !validLogin || strings.TrimSpace(actor.Login) != actor.Login ||
		!validProjectID(projectID) || req.Expected == nil || req.NodeID == "" || len(req.NodeID) > 191 ||
		!validFixedNativeReworkNotes(req.Reason, req.Context) {
		return domain.Run{}, ErrFixedNativeApprovalInvalid
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	if r.familyHandoff && validFamilyChildID(runID) {
		return r.rejectFamilyGate(ctx, runID, projectID, req, actor, artifacts)
	}
	address, err := commandAddress(runID)
	if err != nil {
		return domain.Run{}, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return domain.Run{}, err
	}
	var blob domain.ArtifactBlob
	for range fixedNativeScriptCASAttempts {
		command, err := r.readCommand(ctx, address)
		if errors.Is(err, ErrRunFamilyOwnsExecution) {
			return r.rejectFamilyGate(ctx, runID, projectID, req, actor, artifacts)
		}
		if err != nil {
			return domain.Run{}, err
		}
		if command.state != commandActive {
			return domain.Run{}, runstore.ErrRunDispatchNotFound
		}
		if command.projectID != projectID {
			return domain.Run{}, ErrFixedNativeApprovalScope
		}
		if _, err := r.requireFixedNativeApprovalActor(ctx, projectID, actor); err != nil {
			return domain.Run{}, err
		}
		previous, gate := command.nativeScript, command.nativeApproval
		if command.run.Status != "waiting" || gate == nil || gate.Decision != nil || previous == nil || previous.Result == nil || gate.NodeID != req.NodeID ||
			req.Expected.Status != "waiting_approval" || req.Expected.Attempt != previous.nodeAttempt() || req.Expected.ReworkCount != 0 {
			return domain.Run{}, runstore.ErrRunDecisionStale
		}
		// A chain gate has no return edge. A targeted request must never be
		// silently converted into a terminal decision. Re-read authorization,
		// expectation and checkpoint state inside the shared decision CAS.
		if isChainTask(previous.TaskID) {
			if req.TargetID != "" {
				return domain.Run{}, ErrFixedNativeReworkTarget
			}
			return r.decideFixedNativeRun(ctx, runID, projectID, domain.HumanDecision{Expected: req.Expected, NodeID: req.NodeID, Reason: req.Reason, Context: req.Context}, actor, artifacts, true)
		}
		definition, approval, err := fixedNativeWorkflowNodes(command.run)
		if err != nil || approval.RejectTo != definition.ID || req.TargetID != "" && req.TargetID != definition.ID {
			return domain.Run{}, ErrFixedNativeReworkTarget
		}
		if approval.MaxReworks > 0 && len(previous.Reworks) >= approval.MaxReworks {
			return domain.Run{}, ErrFixedNativeReworkLimit
		}
		if c := command.nativeCheckpoint; c != nil && c.activeAt(command.serverNow) {
			return domain.Run{}, ErrNativeWorkspaceCheckpointInUse
		}
		identity, err := tasks.confirmNativeScriptWorkspace(ctx, runID, *previous)
		if err != nil {
			return domain.Run{}, err
		}
		decision := fixedNativeReworkDecision{UserID: actor.UserID, Login: actor.Login, DecidedMS: max(command.serverNow.UnixMilli(), gate.PendingMS),
			Operation: op, WorkspaceIdentity: identity, Reason: req.Reason, Context: req.Context}
		var checkpoint *nativeWorkspaceCheckpointEvidence
		if current := command.nativeCheckpoint; current != nil {
			retired := *current
			decision.DecidedMS = max(decision.DecidedMS, retired.ChangedMS)
			if retired.inFlight() {
				retired.State, retired.DeadlineMS, retired.Abandoned = nativeCheckpointFailed, 0, true
				retired.ChangedMS = decision.DecidedMS
			}
			checkpoint = &retired
		}
		nextTask, err := buildFixedNativeScriptTask(command.run, previous.nodeAttempt()+1, identity, decision.feedback())
		if err != nil {
			return domain.Run{}, err
		}
		if err := tasks.authorizeBoundWorkspaceRunner(ctx, nextTask); err != nil {
			if errors.Is(err, errNativeTaskNotEligible) {
				return domain.Run{}, ErrFixedNativeReworkRunner
			}
			return domain.Run{}, err
		}
		input, err := encodeTaskInput(nextTask)
		if err != nil {
			return domain.Run{}, err
		}
		if blob.ID == "" {
			body := decision.body(previous.NodeID, previous.nodeAttempt())
			digest := artifactDigest([]byte(body))
			blob, err = artifacts.SaveArtifactBlob(ctx, runID, fixedNativeReworkBlobPrefix+digest, strings.NewReader(body))
			if err != nil {
				return domain.Run{}, err
			}
			if blob.ID != fixedNativeReworkBlobPrefix+digest || blob.SHA256 != digest || blob.Size != int64(len(body)) {
				return domain.Run{}, ErrFixedNativeScriptConflict
			}
			// Reread permission, the gate and the exact task after blob publication.
			continue
		}
		decision.Blob = blob
		past := *previous
		past.Reworks = nil
		history := append([]fixedNativeReworkProof(nil), previous.Reworks...)
		currentRejection := fixedNativeReworkProof{Script: past, Gate: *gate, Decision: decision, Checkpoint: checkpoint}
		if checkpoint != nil {
			if !currentRejection.validCheckpoint() {
				return domain.Run{}, ErrFixedNativeReworkCheckpoint
			}
			if checkpoint.Archive != nil {
				if err := r.verifyNativeCheckpointArchive(ctx, runID, *checkpoint.Archive); err != nil {
					return domain.Run{}, err
				}
			}
		}
		history = append(history, currentRejection)
		next := fixedNativeScriptEvidence{TaskID: nextTask.ID, RunnerID: nextTask.RunnerID, NodeID: nextTask.NodeID,
			PreparedMS: decision.DecidedMS, Input: input, Reworks: history}
		run := command.run
		if command.version == math.MaxInt64 || run.Revision > math.MaxInt-2 || max(run.ArtifactCount, len(run.Artifacts)) == math.MaxInt ||
			run.Generation == math.MaxInt {
			return domain.Run{}, ErrFixedNativeScriptConflict
		}
		now := time.UnixMilli(decision.DecidedMS).UTC()
		run.ArtifactCount = max(run.ArtifactCount, len(run.Artifacts)) + 1
		run.Artifacts = append(run.Artifacts, currentRejection.artifact(run.ID, previous.nodeAttempt()))
		appendFixedNativeApprovalEvent(&run, *gate, now, "gate.rejected", "打回到 "+previous.NodeID+"："+req.Reason)
		run.Nodes[gate.NodeID] = &domain.NodeRun{NodeID: gate.NodeID, Status: "pending", Attempt: previous.nodeAttempt()}
		run.Nodes[previous.NodeID] = &domain.NodeRun{NodeID: previous.NodeID, Status: "running", Provider: "terminal", Attempt: next.nodeAttempt(),
			ReworkCount: len(history), StartedAt: now, Feedback: decision.feedback()}
		run.Status = "running"
		appendFixedNativeScriptEvent(&run, next, now, "node.started", "返工脚本已排入原执行机器")
		applied, err := r.commitFixedNativeRework(ctx, command, run, next, op)
		if err != nil {
			return domain.Run{}, err
		}
		if applied {
			return run, nil
		}
	}
	return domain.Run{}, runstore.ErrRunDecisionStale
}

func (r *RunsRepo) commitFixedNativeRework(ctx context.Context, command runCommand, run domain.Run,
	next fixedNativeScriptEvidence, operation gocql.UUID,
) (bool, error) {
	graph, err := encodeRunGraph(run)
	if err != nil {
		return false, err
	}
	header, err := encodeRunHeader(run)
	if err != nil {
		return false, err
	}
	evidence, err := encodeFixedNativeScriptEvidence(next)
	if err != nil {
		return false, err
	}
	// Only reference the v16 columns when retiring a checkpoint. The same
	// command CAS archives its evidence and removes current restore authority.
	var clear, guard string
	if c := command.nativeCheckpoint; c != nil {
		clear = "native_checkpoint=null,native_checkpoint_until_ms=0,"
		if c.inFlight() {
			guard = nativeCheckpointExpiredLWT
		}
	}
	applied, err := r.cas(ctx, "UPDATE "+r.table+` SET command_version=?,operation_id=?,native_script=?,native_approval=null,`+clear+`
		run_status='running',run_payload=?,run_header=?,worker_surrender_id=? WHERE command_id=? IF command_version=?
		AND run_status='waiting' AND lease_owner='' AND lease_until_ms=0`+guard,
		command.version+1, operation, evidence, graph, header, operation, command.address, command.version)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	found, readErr := r.readCommand(proof, command.address)
	if readErr == nil && found.nativeScript != nil {
		for _, past := range found.nativeScript.Reworks {
			if past.Decision.Operation == operation {
				return true, nil
			}
		}
		if found.run.Revision != command.run.Revision {
			return false, runstore.ErrRunDecisionStale
		}
	}
	return false, errors.Join(ErrRunCommitUnknown, err)
}
