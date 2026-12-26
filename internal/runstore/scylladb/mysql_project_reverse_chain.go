// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"slices"
	"time"

	"agentflow/internal/domain"
)

// checkScyllaReverseChain binds the complete graph, continued Shell commands,
// and approval history to a cleaned-up, successful native Run.
func checkScyllaReverseChain(command runCommand, raw []byte) error {
	run, script, cleanup := command.run, command.nativeScript, command.workspaceCleanup
	if script == nil || !isChainTask(script.TaskID) {
		return nil
	}
	nodes, gates, err := nativeChain(run)
	if err != nil || script.AgentChain || run.Status != "succeeded" || command.nativeCheckpoint != nil ||
		cleanup == nil || cleanup.Receipt == nil || cleanup.WorkspaceIdentity != script.Identity || run.WorkspaceCleanedAt.IsZero() ||
		script.Result == nil || script.Result.RunnerAttempt != 1 || script.Result.Generation != run.Generation || script.Result.RunnerLeaseExpired ||
		len(script.Prior)+1 != len(nodes) || validateNativeChain(command, *script, true) != nil ||
		command.nativeApproval != nil && validateFixedNativeApproval(command, true) != nil {
		return errors.New("ScyllaDB reverse history requires a settled, successful Shell chain with exact workspace cleanup")
	}
	for _, stage := range nodes {
		node := run.Nodes[stage.ID]
		if node.Status != "succeeded" || node.Attempt != 1 || node.ReworkCount != 0 || node.FinishedAt.IsZero() {
			return errors.New("ScyllaDB reverse history has an unproved terminal Shell stage")
		}
	}
	encoded, err := encodeFixedNativeScriptEvidence(*script)
	if err != nil || !bytes.Equal(encoded, raw) {
		return errors.New("ScyllaDB reverse history has unsupported Shell chain fields")
	}
	approvals := reverseChainApprovals(*script, command.nativeApproval)
	if len(approvals) != len(gates) {
		return errors.New("ScyllaDB reverse history is missing a settled Shell chain approval")
	}
	audit := make(map[string]fixedNativeApprovalEvidence, len(approvals))
	artifacts := make(map[string]domain.Artifact, len(approvals))
	for i, gate := range gates {
		approval := approvals[i]
		if approval.Decision == nil || approval.Decision.Rejected || !approval.validDecision() ||
			!validFixedNativeApprovalNode(run, gate.ID, approval, fixedNativeScriptAttempt) {
			return errors.New("ScyllaDB reverse history could not bind an approved Shell chain gate")
		}
		audit["gate.approved:"+approval.TaskID] = approval
		artifacts[gate.ID] = approval.artifact(run.ID)
	}
	for _, event := range run.Events {
		if event.Type != "gate.approved" && event.Type != "gate.rejected" {
			continue
		}
		approval, found := audit[event.ID]
		if !found || event.Type != "gate.approved" || event.RunID != run.ID || event.NodeID != approval.NodeID ||
			event.Timestamp.Before(time.UnixMilli(approval.Decision.Decided)) {
			return errors.New("ScyllaDB reverse history has a detached or changed Shell chain approval audit")
		}
		delete(audit, event.ID)
	}
	gateNodes := make(map[string]bool, len(gates))
	for _, gate := range gates {
		gateNodes[gate.ID] = true
	}
	for _, artifact := range run.Artifacts {
		if gateNodes[artifact.NodeID] {
			if expected, ok := artifacts[artifact.NodeID]; !ok || expected != artifact {
				return errors.New("ScyllaDB reverse history has a detached or changed Shell chain approval artifact")
			}
			delete(artifacts, artifact.NodeID)
		}
	}
	if len(audit)+len(artifacts) != 0 {
		return errors.New("ScyllaDB reverse history is missing Shell chain approval evidence")
	}
	return nil
}

func reverseChainApprovals(script fixedNativeScriptEvidence, current *fixedNativeApprovalEvidence) []fixedNativeApprovalEvidence {
	var approvals []fixedNativeApprovalEvidence
	if isChainTask(script.TaskID) {
		if plan := script.ChainApprovals; plan != nil {
			approvals = slices.Clone(plan.Passed)
		} else if script.PassedGate != nil {
			approvals = append(approvals, *script.PassedGate)
		}
	}
	if current != nil {
		approvals = append(approvals, *current)
	}
	return approvals
}
