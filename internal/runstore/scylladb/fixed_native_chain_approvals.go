// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

// The version 5 plan lets narrow Runner reads validate the same gate order as
// full graph reads. Only the currently waiting or terminal gate lives in the
// command's approval column. Each continued gate follows its original receipt.
type fixedNativeChainApprovals struct {
	ScriptCount int                           `json:"scriptCount"`
	Gates       []fixedNativeChainGate        `json:"gates"`
	Passed      []fixedNativeApprovalEvidence `json:"passed,omitempty"`
}

type fixedNativeChainGate struct {
	NodeID string `json:"nodeId"`
	After  int    `json:"after"`
}

func newNativeChainApprovals(scripts int, gates nativeChainGates) *fixedNativeChainApprovals {
	if len(gates) < 2 {
		return nil
	}
	plan := &fixedNativeChainApprovals{ScriptCount: scripts, Gates: make([]fixedNativeChainGate, len(gates))}
	for i, gate := range gates {
		plan.Gates[i] = fixedNativeChainGate{NodeID: gate.ID, After: gate.after}
	}
	return plan
}

func (e fixedNativeScriptEvidence) resumesCurrentGate() bool {
	if e.ChainApprovals != nil {
		return len(e.Prior)+1 < e.ChainApprovals.ScriptCount
	}
	return e.IntermediateGate
}

func (e fixedNativeScriptEvidence) lastPassedChainGate() *fixedNativeApprovalEvidence {
	if p := e.ChainApprovals; p != nil && len(p.Passed) > 0 {
		return &p.Passed[len(p.Passed)-1]
	}
	return e.PassedGate
}

func (e *fixedNativeScriptEvidence) retainChainDecision(gate *fixedNativeApprovalEvidence) {
	if e.ChainApprovals == nil {
		e.PassedGate = gate
		return
	}
	plan := *e.ChainApprovals
	plan.Passed = append(append([]fixedNativeApprovalEvidence(nil), plan.Passed...), *gate)
	e.ChainApprovals = &plan
}

func (command runCommand) chainDecision(nodeID, taskID string) *fixedNativeApprovalDecision {
	if e := command.nativeApproval; e != nil && e.NodeID == nodeID && e.TaskID == taskID {
		return e.Decision
	}
	if e := command.nativeScript; e != nil {
		if p := e.ChainApprovals; p != nil {
			for _, gate := range p.Passed {
				if gate.NodeID == nodeID && gate.TaskID == taskID {
					return gate.Decision
				}
			}
		} else if gate := e.PassedGate; gate != nil && gate.NodeID == nodeID && gate.TaskID == taskID {
			return gate.Decision
		}
	}
	return nil
}

func validateNativeChainApprovals(command runCommand, e fixedNativeScriptEvidence, nodes []domain.WorkflowNode, gates nativeChainGates, graph bool) error {
	plan := e.ChainApprovals
	stage := len(e.Prior) + 1
	if e.IntermediateGate || e.PassedGate != nil || plan.ScriptCount < 2 || plan.ScriptCount > nativeChainLimit ||
		stage > plan.ScriptCount || len(plan.Gates) < 2 || len(plan.Gates) > plan.ScriptCount || len(plan.Passed) >= stage ||
		graph && (len(nodes) != plan.ScriptCount || len(gates) != len(plan.Gates)) {
		return ErrFixedNativeScriptConflict
	}
	current := command.nativeApproval
	var after, passed int
	foundCurrent := false
	seen := make(map[string]bool, len(plan.Gates))
	operations := make(map[gocql.UUID]bool, len(plan.Gates))
	blobs := make(map[string]bool, len(plan.Gates))
	record := func(decision *fixedNativeApprovalDecision) bool {
		if decision == nil {
			return true
		}
		if operations[decision.Operation] || blobs[decision.Blob.ID] {
			return false
		}
		operations[decision.Operation], blobs[decision.Blob.ID] = true, true
		return true
	}
	for i, gate := range plan.Gates {
		if gate.After <= after || gate.After > plan.ScriptCount || gate.NodeID == "" || len(gate.NodeID) > 191 ||
			seen[gate.NodeID] || graph && (gates[i].ID != gate.NodeID || gates[i].after != gate.After) {
			return ErrFixedNativeScriptConflict
		}
		after, seen[gate.NodeID] = gate.After, true
		switch {
		case gate.After < stage:
			if passed >= len(plan.Passed) || !validPreviousNativeChainApproval(command, e, gate, plan.Passed[passed], graph) ||
				!record(plan.Passed[passed].Decision) {
				return ErrFixedNativeScriptConflict
			}
			passed++
		case gate.After == stage && current != nil:
			if current.NodeID != gate.NodeID || !record(current.Decision) ||
				current.Decision != nil && (!validNativeApprovalAuthority(current.Decision.Authority) ||
					gate.After < plan.ScriptCount && !current.Decision.Rejected) {
				return ErrFixedNativeScriptConflict
			}
			foundCurrent = true
		default:
			if command.run.Status == "succeeded" || graph && !freshChainNode(command.run.Nodes[gate.NodeID]) {
				return ErrFixedNativeScriptConflict
			}
		}
	}
	if len(plan.Passed) != passed || (current != nil) != foundCurrent ||
		command.run.Status == "succeeded" && stage != plan.ScriptCount {
		return ErrFixedNativeScriptConflict
	}
	for _, prior := range e.Prior {
		if seen[prior.NodeID] {
			return ErrFixedNativeScriptConflict
		}
	}
	if seen[e.NodeID] {
		return ErrFixedNativeScriptConflict
	}
	return nil
}

func validPreviousNativeChainApproval(command runCommand, e fixedNativeScriptEvidence, gate fixedNativeChainGate, proof fixedNativeApprovalEvidence, graph bool) bool {
	if proof.NodeID != gate.NodeID || proof.Decision == nil || proof.Decision.Rejected || !proof.validDecision() ||
		!validNativeApprovalAuthority(proof.Decision.Authority) || proof.ResumeIdentity != e.Identity ||
		!proof.validSource(e.Prior[gate.After-1]) {
		return false
	}
	next := e
	if gate.After < len(e.Prior) {
		next = e.Prior[gate.After]
	} else if command.run.Generation == proof.Source.Generation {
		// Only the exact approve-and-surrender operation can make the
		// detached successor visible before the next Worker generation.
		if command.workerSurrenderID != proof.Decision.Operation || command.run.OwnerInstanceID != "" ||
			e.StartedAttempt != 0 || e.Result != nil {
			return false
		}
	} else if command.run.Generation < proof.Source.Generation {
		return false
	}
	return next.PreparedMS >= proof.Decision.Decided && (next.Result == nil || next.Result.Generation > proof.Source.Generation) &&
		(!graph || validFixedNativeApprovalNode(command.run, gate.NodeID, proof, fixedNativeScriptAttempt))
}
