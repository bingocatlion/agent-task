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

type nativeChainGate struct {
	domain.WorkflowNode
	after int // Number of scripts that must complete before the approval.
}

// Resolve edges independently of the editor's serialization order.
func nativeChain(run domain.Run) ([]domain.WorkflowNode, nativeChainGate, error) {
	var gate nativeChainGate
	w := run.WorkflowSnapshot
	if len(w.Nodes) < 2 || len(w.Nodes) > nativeChainLimit+1 || len(w.Nodes) != len(run.Nodes) || len(w.Edges) != len(w.Nodes)-1 || len(run.RepositoryContexts()) != 0 || run.ExecutionContext.ExecutionPool != "" {
		return nil, gate, ErrFixedNativeScriptUnsupported
	}
	nodes := map[string]domain.WorkflowNode{}
	for _, n := range w.Nodes {
		if _, dup := nodes[n.ID]; dup || n.ID == "" {
			return nil, gate, ErrFixedNativeScriptUnsupported
		}
		nodes[n.ID] = n
		if n.Type == "approval" {
			if gate.ID != "" || n.RejectTo != "" || n.MaxReworks != 0 || n.MaxAttempts < 0 || n.OnFailure != "" && n.OnFailure != "fail" {
				return nil, gate, ErrFixedNativeScriptUnsupported
			}
			gate.WorkflowNode = n
			continue
		}
		if n.Type != "script" || n.MaxAttempts < 0 || n.Command != "" || n.AgentID != "" || n.ExecutorID != "" || n.SOPWorkflowID != "" || n.RetryStrategy != "" || len(n.CarryOver) != 0 || n.OnFailure != "" && n.OnFailure != "fail" {
			return nil, gate, ErrFixedNativeScriptUnsupported
		}
		one := run
		one.WorkflowSnapshot.Nodes = []domain.WorkflowNode{n}
		one.WorkflowSnapshot.Edges = nil
		one.Nodes = map[string]*domain.NodeRun{n.ID: run.Nodes[n.ID]}
		if _, _, err := fixedNativeWorkflowNodes(one); err != nil {
			return nil, gate, err
		}
	}
	next := map[string]string{}
	incoming := map[string]bool{}
	for _, e := range w.Edges {
		if nodes[e.Source].ID == "" || nodes[e.Target].ID == "" || incoming[e.Target] || next[e.Source] != "" || e.When != "" && e.When != "success" {
			return nil, gate, ErrFixedNativeScriptUnsupported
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
		return nil, gate, ErrFixedNativeScriptUnsupported
	}
	if gate.ID != "" {
		for i, node := range ordered {
			if node.ID == gate.ID {
				gate.after = i
				break
			}
		}
		if len(ordered) < 3 || gate.after == 0 {
			return nil, gate, ErrFixedNativeScriptUnsupported
		}
		// Use the existing approval definition contract for the predecessor pair.
		predecessor := ordered[gate.after-1]
		pair := run
		pair.WorkflowSnapshot.Nodes = []domain.WorkflowNode{predecessor, gate.WorkflowNode}
		pair.WorkflowSnapshot.Edges = []domain.WorkflowEdge{{Source: predecessor.ID, Target: gate.ID}}
		pair.Nodes = map[string]*domain.NodeRun{predecessor.ID: run.Nodes[predecessor.ID], gate.ID: run.Nodes[gate.ID]}
		if _, _, err := fixedNativeWorkflowNodes(pair); err != nil {
			return nil, gate, err
		}
		ordered = append(ordered[:gate.after], ordered[gate.after+1:]...)
	}
	if len(ordered) > nativeChainLimit {
		return nil, gate, ErrFixedNativeScriptUnsupported
	}
	return ordered, gate, nil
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
	nodes, _, err := nativeChain(run)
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
		if len(e.Prior) != 0 || e.Identity != "" || e.IntermediateGate || e.PassedGate != nil || graph && isNativeChain(command.run) {
			return ErrFixedNativeScriptConflict
		}
		return nil
	}
	if len(e.Reworks) != 0 || len(e.Prior) >= nativeChainLimit ||
		len(e.Prior) == 0 && e.Identity != "" || len(e.Prior) > 0 && !domain.ValidRunnerWorkspaceIdentity(e.Identity) {
		return ErrFixedNativeScriptConflict
	}
	gateIndex, err := validatePassedChainGate(command, e)
	if err != nil {
		return err
	}
	var nodes []domain.WorkflowNode
	if graph {
		var gate nativeChainGate
		nodes, gate, err = nativeChain(command.run)
		if err != nil || len(e.Prior) >= len(nodes) || command.run.Status == "succeeded" && len(e.Prior) != len(nodes)-1 ||
			e.IntermediateGate != (gate.ID != "" && gate.after < len(nodes)) {
			return ErrFixedNativeScriptConflict
		}
		if err := validateChainGatePosition(command, e, gate, gateIndex); err != nil {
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
			if result == nil || result.Generation < max(1, generation) || result.Generation > command.run.Generation || !validWorkerClaimOwner(result.WorkerID) || result.RunnerLeaseExpired || result.RunnerAttempt != 1 || result.TaskVersion <= 0 || result.TaskOperation == (gocql.UUID{}) || result.EventCursor < 0 || result.EventCursor > math.MaxInt64-cursor || stage.StartedAttempt != 1 || len(stage.Reworks) != 0 || len(stage.Prior) != 0 || stage.Identity != "" || stage.IntermediateGate || stage.PassedGate != nil {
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

func validatePassedChainGate(command runCommand, e fixedNativeScriptEvidence) (int, error) {
	gate := e.PassedGate
	if gate == nil {
		return -1, nil
	}
	if !e.IntermediateGate || command.nativeApproval != nil || gate.Decision == nil ||
		gate.Decision.Rejected || !gate.validDecision() || gate.ResumeIdentity != e.Identity {
		return -1, ErrFixedNativeScriptConflict
	}
	for i, prior := range e.Prior {
		if prior.TaskID != gate.TaskID {
			continue
		}
		if !gate.validSource(prior) || gate.Decision.Decided > e.PreparedMS || gate.Source.Generation > command.run.Generation ||
			command.run.Generation == gate.Source.Generation && (command.workerSurrenderID != gate.Decision.Operation || command.run.OwnerInstanceID != "" || e.StartedAttempt != 0 || e.Result != nil) ||
			i+1 < len(e.Prior) && (e.Prior[i+1].PreparedMS < gate.Decision.Decided || e.Prior[i+1].Result == nil || e.Prior[i+1].Result.Generation <= gate.Source.Generation) {
			return -1, ErrFixedNativeScriptConflict
		}
		return i, nil
	}
	return -1, ErrFixedNativeScriptConflict
}

func validateChainGatePosition(command runCommand, e fixedNativeScriptEvidence, gate nativeChainGate, passedIndex int) error {
	stage := len(e.Prior) + 1
	if current := command.nativeApproval; current != nil {
		if current.NodeID != gate.ID || stage != gate.after || current.Decision != nil && e.IntermediateGate && !current.Decision.Rejected {
			return ErrFixedNativeScriptConflict
		}
		return nil
	}
	if e.PassedGate != nil {
		if passedIndex+1 != gate.after || !validFixedNativeApprovalNode(command.run, gate.ID, *e.PassedGate, 1) {
			return ErrFixedNativeScriptConflict
		}
		return nil
	}
	if gate.ID != "" && (stage > gate.after || command.run.Status == "succeeded" || !freshChainNode(command.run.Nodes[gate.ID])) {
		return ErrFixedNativeScriptConflict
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
	if i >= len(nodes) {
		return fixedNativeScriptEvidence{}, ErrFixedNativeScriptConflict
	}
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
	prior, intermediate, passed := intent.Prior, intent.IntermediateGate, intent.PassedGate
	intent.Prior, intent.Identity, intent.IntermediateGate, intent.PassedGate = nil, "", false, nil
	now = laterTime(now, time.UnixMilli(intent.PreparedMS).UTC())
	successor := fixedNativeScriptEvidence{TaskID: next.ID, NodeID: next.NodeID, RunnerID: next.RunnerID, PreparedMS: now.UnixMilli(), Input: input, Identity: identity, Prior: append(prior, intent), IntermediateGate: intermediate, PassedGate: passed}
	node.Status, node.Attempt, node.StartedAt, node.Provider = "running", 1, now, "terminal"
	run.Status = "running"
	appendFixedNativeScriptEvent(run, successor, now, "node.started", "脚本已排入执行机器")
	return successor, nil
}
