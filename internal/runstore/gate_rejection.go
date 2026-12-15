// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"slices"

	"agentflow/internal/domain"
)

// GateRejections commits a fixed Runner rework only for the exact waiting
// approval attempt and persisted run revision.
type GateRejections interface {
	PutGateRejectionAtRevision(run domain.Run, revision int, rejection GateRejection) error
}

type GateRejection struct {
	NodeID           string
	TargetID         string
	Expected         domain.NodeDecisionExpectation
	ActorID          int64
	AllowlistedAdmin bool
}

func (rejection GateRejection) Matches(run domain.Run, node *domain.NodeRun) bool {
	return run.Status == "waiting" && !run.CancelRequested && !run.PauseRequested &&
		run.AdmissionState == "held" && run.WorkspaceCleanedAt.IsZero() &&
		run.ExecutionContext.ParentRunID == "" && !run.UsesConversationWorkspace() &&
		run.ExecutionContext.ExecutionPinned && run.ExecutionContext.ExecutionMode == domain.ExecutionModeRunner &&
		run.ExecutionContext.ExecutionRunnerID != "" &&
		node != nil && node.NodeID == rejection.NodeID && node.Approval == nil &&
		rejection.Expected.Status == "waiting_approval" && node.Status == rejection.Expected.Status &&
		rejection.Expected.Attempt > 0 && node.Attempt == rejection.Expected.Attempt &&
		node.ReworkCount == rejection.Expected.ReworkCount
}

// Target resolves the configured predecessor in the frozen graph. An explicit
// target is an assertion about that graph, not permission to reset another node.
func (rejection GateRejection) Target(frozen domain.WorkflowDefinition) string {
	gateIndex := slices.IndexFunc(frozen.Nodes, func(node domain.WorkflowNode) bool {
		return node.ID == rejection.NodeID && node.Type == "approval"
	})
	if frozen.ID == "" || gateIndex < 0 {
		return ""
	}
	target := frozen.Nodes[gateIndex].RejectTo
	if target == "" || target == rejection.NodeID || rejection.TargetID != "" && rejection.TargetID != target ||
		!slices.ContainsFunc(frozen.Nodes, func(node domain.WorkflowNode) bool { return node.ID == target }) {
		return ""
	}
	seen := map[string]bool{rejection.NodeID: true}
	ancestors := []string{rejection.NodeID}
	for len(ancestors) > 0 {
		current := ancestors[len(ancestors)-1]
		ancestors = ancestors[:len(ancestors)-1]
		for _, edge := range frozen.Edges {
			if edge.Target != current || edge.Source == "" || seen[edge.Source] {
				continue
			}
			if edge.Source == target {
				return target
			}
			seen[edge.Source] = true
			ancestors = append(ancestors, edge.Source)
		}
	}
	return ""
}
