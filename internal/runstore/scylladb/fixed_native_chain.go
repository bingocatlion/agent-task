// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"time"

	"agentflow/internal/domain"
	"github.com/gocql/gocql"
)

const (
	fixedNativeChainPrefix = "rt-sc-chain-"
	fixedNativeNextPrefix  = "rt-sc-next-"
	nativeChainLimit       = 16
)

func isChainTask(id string) bool {
	return strings.HasPrefix(id, fixedNativeChainPrefix) || strings.HasPrefix(id, fixedNativeNextPrefix)
}

func isNativeChain(run domain.Run) bool {
	count := 0
	for _, n := range run.WorkflowSnapshot.Nodes {
		if n.Type == "script" {
			count++
		}
	}
	return count > 1
}

// Resolve edges rather than relying on the editor's serialization order.
// The single-node validator remains unchanged for approval and reverse import.
func nativeChain(run domain.Run) ([]domain.WorkflowNode, error) {
	w := run.WorkflowSnapshot
	if len(w.Nodes) < 2 || len(w.Nodes) > nativeChainLimit || len(w.Nodes) != len(run.Nodes) || len(w.Edges) != len(w.Nodes)-1 || len(run.RepositoryContexts()) != 0 || run.ExecutionContext.ExecutionPool != "" {
		return nil, ErrFixedNativeScriptUnsupported
	}
	nodes := map[string]domain.WorkflowNode{}
	for _, n := range w.Nodes {
		if _, dup := nodes[n.ID]; dup || n.Type != "script" || n.MaxAttempts < 0 || n.Command != "" || n.AgentID != "" || n.ExecutorID != "" || n.SOPWorkflowID != "" || n.RetryStrategy != "" || len(n.CarryOver) != 0 || n.OnFailure != "" && n.OnFailure != "fail" {
			return nil, ErrFixedNativeScriptUnsupported
		}
		one := run
		one.WorkflowSnapshot.Nodes = []domain.WorkflowNode{n}
		one.WorkflowSnapshot.Edges = nil
		one.Nodes = map[string]*domain.NodeRun{n.ID: run.Nodes[n.ID]}
		if _, _, err := fixedNativeWorkflowNodes(one); err != nil {
			return nil, err
		}
		nodes[n.ID] = n
	}
	next := map[string]string{}
	incoming := map[string]bool{}
	for _, e := range w.Edges {
		if nodes[e.Source].ID == "" || nodes[e.Target].ID == "" || incoming[e.Target] || next[e.Source] != "" || e.When != "" && e.When != "success" {
			return nil, ErrFixedNativeScriptUnsupported
		}
		next[e.Source] = e.Target
		incoming[e.Target] = true
	}
	var id string
	for key := range nodes {
		if !incoming[key] {
			id = key
		}
	}
	var ordered []domain.WorkflowNode
	for id != "" && len(ordered) < len(nodes) {
		ordered = append(ordered, nodes[id])
		id = next[id]
	}
	if id != "" || len(ordered) != len(nodes) {
		return nil, ErrFixedNativeScriptUnsupported
	}
	return ordered, nil
}

func nativeChainID(runID, nodeID string, index int) (string, error) {
	id, err := FixedNativeScriptTaskID(runID, nodeID, 1)
	if err != nil {
		return "", err
	}
	prefix := fixedNativeChainPrefix
	if index > 0 {
		prefix = fixedNativeNextPrefix
	}
	return prefix + strings.TrimPrefix(id, fixedNativeScriptTaskPrefix), nil
}

func chainTask(run domain.Run, node domain.WorkflowNode, index int, identity string) (domain.RunnerTask, error) {
	task, err := buildNativeNodeTask(run, node, 1, "", "")
	if err != nil {
		return domain.RunnerTask{}, err
	}
	task.ID, err = nativeChainID(run.ID, node.ID, index)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	task.Invocation.InvocationID = task.ID
	if index > 0 {
		task.Action = domain.RunnerTaskActionContinueScript
		task.ExpectedWorkspaceIdentity = identity
	}
	return task, nil
}

// Budget the complete envelope at admission, including base64-encoded task
// snapshots and room for a receipt on every stage.
func buildNativeChain(run domain.Run) (domain.RunnerTask, error) {
	nodes, err := nativeChain(run)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	// Bound the graph independently of the intent. Reserve JSON escaping
	// space for every remaining output plus one terminal error.
	if run.Status == "queued" {
		payload, err := json.Marshal(run)
		if err != nil {
			return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
		}
		budget := len(payload) + 64<<10
		for _, node := range nodes {
			budget += 56 << 10
			for _, artifact := range node.ArtifactOutputs {
				contract, err := json.Marshal(artifact)
				if err != nil {
					return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
				}
				budget += len(contract) + 2048
			}
		}
		if budget > maxRunGraphBytes {
			return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
		}
	}
	var first domain.RunnerTask
	var size int
	for i, node := range nodes {
		task, err := chainTask(run, node, i, strings.Repeat("0", 64))
		if err != nil {
			return domain.RunnerTask{}, err
		}
		input, err := encodeTaskInput(task)
		if err != nil {
			return domain.RunnerTask{}, err
		}
		snapshot, err := json.Marshal(fixedNativeScriptEvidence{TaskID: task.ID, NodeID: node.ID, RunnerID: task.RunnerID, Input: input})
		size += len(snapshot) + 4096
		if err != nil || size > fixedNativeScriptMaxEvidence {
			return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
		}
		if i == 0 {
			first = task
		}
	}
	return first, nil
}

func validateNativeChain(command runCommand, e fixedNativeScriptEvidence, graph bool) error {
	if !isChainTask(e.TaskID) {
		if len(e.Prior) != 0 || e.Identity != "" || graph && isNativeChain(command.run) {
			return ErrFixedNativeScriptConflict
		}
		return nil
	}
	if len(e.Reworks) != 0 || len(e.Prior) >= nativeChainLimit || command.nativeApproval != nil || len(e.Prior) == 0 && e.Identity != "" || len(e.Prior) > 0 && !domain.ValidRunnerWorkspaceIdentity(e.Identity) {
		return ErrFixedNativeScriptConflict
	}
	var nodes []domain.WorkflowNode
	var err error
	if graph {
		nodes, err = nativeChain(command.run)
		if err != nil || len(e.Prior) >= len(nodes) || command.run.Status == "succeeded" && len(e.Prior) != len(nodes)-1 {
			return ErrFixedNativeScriptConflict
		}
		for _, n := range nodes[len(e.Prior)+1:] {
			if !freshChainNode(command.run.Nodes[n.ID]) {
				return ErrFixedNativeScriptConflict
			}
		}
	}
	var generation int
	var prepared, cursor int64
	seen := map[string]bool{}
	for i := 0; i <= len(e.Prior); i++ {
		stage := e
		if i < len(e.Prior) {
			stage = e.Prior[i]
			result := stage.Result
			if result == nil || result.Generation < max(1, generation) || result.Generation > command.run.Generation || !validWorkerClaimOwner(result.WorkerID) || result.RunnerLeaseExpired || result.RunnerAttempt != 1 || result.TaskVersion <= 0 || result.TaskOperation == (gocql.UUID{}) || result.EventCursor < 0 || result.EventCursor > math.MaxInt64-cursor || stage.StartedAttempt != 1 || len(stage.Reworks) != 0 || len(stage.Prior) != 0 || stage.Identity != "" {
				return ErrFixedNativeScriptConflict
			}
			generation = result.Generation
			cursor += result.EventCursor
		}
		id, err := nativeChainID(command.run.ID, stage.NodeID, i)
		if err != nil || id != stage.TaskID || seen[stage.NodeID] || stage.RunnerID != e.RunnerID || stage.PreparedMS <= 0 || stage.PreparedMS < prepared {
			return ErrFixedNativeScriptConflict
		}
		prepared = stage.PreparedMS
		seen[stage.NodeID] = true
		task, err := stage.task(command.run.ID)
		if err != nil || task.Invocation == nil || !task.Invocation.RequireWorkspaceIdentity || i == 0 && (task.Action != "" || task.ExpectedWorkspaceIdentity != "") || i > 0 && (task.Action != domain.RunnerTaskActionContinueScript || task.ExpectedWorkspaceIdentity != e.Identity) {
			return ErrFixedNativeScriptConflict
		}
		if graph {
			if nodes[i].ID != stage.NodeID {
				return ErrFixedNativeScriptConflict
			}
			task, err = chainTask(command.run, nodes[i], i, e.Identity)
			if err != nil {
				return ErrFixedNativeScriptConflict
			}
			n := command.run.Nodes[stage.NodeID]
			if i < len(e.Prior) && (n.Status != "succeeded" || n.Attempt != 1 || n.ReworkCount != 0 || n.FinishedAt.IsZero()) {
				return ErrFixedNativeScriptConflict
			}
		}
		input, err := encodeTaskInput(task)
		if err != nil || !bytes.Equal(input, stage.Input) {
			return ErrFixedNativeScriptConflict
		}
	}
	return nil
}

func freshChainNode(n *domain.NodeRun) bool {
	return n != nil && n.Status == "pending" && n.Attempt == 0 && n.ReworkCount == 0 && n.StartedAt.IsZero() && n.FinishedAt.IsZero() && n.ChildRunID == "" && n.Approval == nil
}

// The successful receipt and successor intent share the same run version.
// A successor Worker can publish the latter even if the first dies before Put.
func advanceNativeChain(run *domain.Run, nodes []domain.WorkflowNode, intent fixedNativeScriptEvidence, identity string, now time.Time) (fixedNativeScriptEvidence, error) {
	i := len(intent.Prior) + 1
	next, err := chainTask(*run, nodes[i], i, identity)
	if err != nil {
		return fixedNativeScriptEvidence{}, err
	}
	input, err := encodeTaskInput(next)
	if err != nil {
		return fixedNativeScriptEvidence{}, err
	}
	node := run.Nodes[next.NodeID]
	if !freshChainNode(node) {
		return fixedNativeScriptEvidence{}, ErrFixedNativeScriptConflict
	}
	prior := intent.Prior
	intent.Prior, intent.Identity = nil, ""
	now = laterTime(now, time.UnixMilli(intent.PreparedMS).UTC())
	successor := fixedNativeScriptEvidence{TaskID: next.ID, NodeID: next.NodeID, RunnerID: next.RunnerID, PreparedMS: now.UnixMilli(), Input: input, Identity: identity, Prior: append(prior, intent)}
	node.Status, node.Attempt, node.StartedAt, node.Provider = "running", 1, now, "terminal"
	run.Status = "running"
	appendFixedNativeScriptEvent(run, successor, now, "node.started", "脚本已排入执行机器")
	return successor, nil
}
