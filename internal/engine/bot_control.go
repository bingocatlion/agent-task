package engine

import (
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

// NodeExpectation binds chat-card actions to the exact attempt displayed. The
// existing engine state lock and persistence conflict checks still apply.
type NodeExpectation struct {
	NodeID, Status       string
	Attempt, ReworkCount int
}

func checkControlDecision(run domain.Run, expected []NodeExpectation) error {
	if run.CancelRequested && (run.Status == "running" || run.Status == "waiting") {
		return controlDecisionError(runstore.ErrRunCancelPending)
	}
	if len(expected) == 0 {
		return nil
	}
	want := expected[0]
	node := run.Nodes[want.NodeID]
	if node == nil || node.Status != want.Status || node.Attempt != want.Attempt || node.ReworkCount != want.ReworkCount {
		return staleNodeDecision()
	}
	return nil
}

func staleNodeDecision() error {
	return apperr.New(apperr.Conflict, "节点状态已变化，请刷新后重试")
}
