// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"math"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func (c *FixedAdmissionCoordinator) canCancelRunFamily(ctx context.Context, runID string) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	source, handoff, err := c.runs.readRunFamilyHandoff(ctx, runID)
	if err != nil {
		return false, err
	}
	run, err := c.runs.readPublicFamilyRoot(ctx, source, handoff)
	return err == nil && activeRunStatus(run.Status) && !run.CancelRequested && !run.PauseRequested, err
}

func (c *FixedAdmissionCoordinator) cancelRunFamilyForProject(ctx context.Context, runID, projectID string) error {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	source, handoff, err := c.runs.readRunFamilyHandoff(ctx, runID)
	if err != nil {
		return err
	}
	if source.project != projectID {
		return runstore.ErrRunDispatchForbidden
	}
	// The API can race the Worker between sealing the command and
	// initializing the destination. Resume the original handoff before
	// making any change to the family.
	if _, err := c.runs.ResumeRunFamilyHandoff(ctx, handoff.Handle); err != nil {
		return err
	}
	s := c.runs.families
	for range workerClaimCASAttempts {
		head, err := s.readHead(ctx, runID)
		if err != nil {
			return err
		}
		run, err := s.readGraph(ctx, head, runID)
		if err != nil {
			return err
		}
		if run.CancelRequested || run.Status == "cancelled" {
			return nil
		}
		if !activeRunStatus(run.Status) || run.PauseRequested || run.AdmissionState != FixedAdmissionHeld ||
			run.Revision == math.MaxInt || head.version == math.MaxInt64 {
			return ErrFixedRunAdmissionConflict
		}
		run.CancelRequested = true
		run.Revision++
		run.UpdatedAt = laterTime(run.UpdatedAt, head.now)
		run.Events = append(run.Events, domain.RunEvent{
			ID: "family-cancel-requested:" + run.ID, RunID: run.ID, Type: "run.cancel_requested",
			Message: "已请求取消 LOOP 和活动子流程", Timestamp: run.UpdatedAt,
		})
		applied, err := s.writeFamilyCancellation(ctx, head, run, false)
		if err != nil {
			return err
		}
		if applied {
			return nil
		}
	}
	return ErrRunCommitUnknown
}

// Cancel children before clearing their parent's active attachment. The same
// family version guards this write against a Runner report or a gate decision.
func (s runFamilyAuthority) reconcileFamilyCancellation(ctx context.Context, head runFamilyHead, run domain.Run,
	artifacts *ArtifactsRepo, depth int,
) (bool, error) {
	if depth > runstore.NativeRunnerChildMaxLineage {
		return false, runstore.ErrRunChildConflict
	}
	if domain.TerminalRunStatus(run.Status) {
		return false, nil
	}
	for _, node := range run.WorkflowSnapshot.Nodes {
		state := run.Nodes[node.ID]
		if state == nil {
			return false, runstore.ErrRunChildConflict
		}
		if state.Status != "running" {
			continue
		}
		switch {
		case node.Type == "sop" && state.ChildRunID != "":
			attempt := runFamilyAttempt{Parent: run.ID, Node: node.ID, Number: state.Attempt}
			child, err := s.readFamilyChild(ctx, head, run, attempt, state.ChildRunID, node.SOPWorkflowID)
			if err != nil {
				return false, err
			}
			if !domain.TerminalRunStatus(child.Status) {
				return s.reconcileFamilyCancellation(ctx, head, child, artifacts, depth+1)
			}
		case node.Type == "script":
			target := runFamilyTaskNode{RunID: run.ID, NodeID: node.ID, Attempt: state.Attempt}
			id, err := familyScriptTaskID(target)
			if err != nil {
				return false, err
			}
			receipt, _, err := s.readFamilyTask(ctx, runFamilyTaskCandidate{Root: head.root, TaskID: id})
			if err != nil {
				return false, err
			}
			if receipt.Claim == (gocql.UUID{}) {
				continue
			}
			// An expired Runner may have modified the original workspace or
			// still be exiting. Expiry alone never authorizes cleanup.
			if !terminalTaskStatus(receipt.Status) {
				return false, nil
			}
			return s.applyFamilyScriptResult(ctx, head, run, node, state, artifacts, true)
		}
	}
	if run.Revision == math.MaxInt || head.version == math.MaxInt64 {
		return false, runstore.ErrRunDecisionStale
	}
	for _, node := range run.Nodes {
		switch node.Status {
		case "pending", "running", "waiting_approval":
			node.Status, node.FinishedAt, node.Activity = "cancelled", laterTime(node.StartedAt, head.now), ""
		}
	}
	run.Status, run.CancelRequested = "cancelled", false
	run.Revision++
	run.UpdatedAt = laterTime(run.UpdatedAt, head.now)
	run.Events = append(run.Events, domain.RunEvent{
		ID: "family-cancelled:" + run.ID, RunID: run.ID, Type: "run.cancelled",
		Message: "已取消 LOOP", Timestamp: run.UpdatedAt,
	})
	return s.writeFamilyCancellation(ctx, head, run, true)
}

func (s runFamilyAuthority) writeFamilyCancellation(ctx context.Context, head runFamilyHead, run domain.Run, worker bool) (bool, error) {
	payload, err := encodeRunGraphPayload(run, false, true)
	if err != nil {
		return false, err
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	batch := s.batch(ctx)
	if worker {
		s.guard(batch, head, op)
	} else {
		s.guardFamilyVersion(batch, head, op)
	}
	s.updateGraph(batch, head.root, run.ID, payload)
	applied, err := s.apply(batch)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	observed, readErr := s.readGraph(proof, head, run.ID)
	if readErr == nil && (observed.Status == "cancelled" || !worker && observed.CancelRequested) {
		return true, nil
	}
	return false, errors.Join(ErrRunCommitUnknown, err, readErr)
}
