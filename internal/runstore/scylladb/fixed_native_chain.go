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
		if n.Type == "script" || n.Type == "agent" {
			count++
		}
	}
	return count > 1
}

type nativeChainGate struct {
	domain.WorkflowNode
	after int // Number of scripts that must complete before the approval.
}

type nativeChainGates []nativeChainGate

func (gates nativeChainGates) at(stage int) nativeChainGate {
	for _, gate := range gates {
		if gate.after == stage {
			return gate
		}
	}
	return nativeChainGate{}
}

// Resolve edges independently of the editor's serialization order.
func nativeChain(run domain.Run) ([]domain.WorkflowNode, nativeChainGates, error) {
	w := run.WorkflowSnapshot
	if len(w.Nodes) < 2 || len(w.Nodes) > nativeChainLimit*2 || len(w.Nodes) != len(run.Nodes) || len(w.Edges) != len(w.Nodes)-1 || run.ExecutionContext.ExecutionPool != "" || !validFixedNativeExecution(run) {
		return nil, nil, ErrFixedNativeScriptUnsupported
	}
	nodes := map[string]domain.WorkflowNode{}
	agentCount := 0
	for _, n := range w.Nodes {
		if _, dup := nodes[n.ID]; dup || !validFixedNativeNode(run, n) || n.MaxAttempts < 0 || n.OnFailure != "" && n.OnFailure != "fail" {
			return nil, nil, ErrFixedNativeScriptUnsupported
		}
		nodes[n.ID] = n
		switch n.Type {
		case "approval":
			if n.RejectTo != "" || n.MaxReworks != 0 || !validFixedNativeApprovalDefinition(n) {
				return nil, nil, ErrFixedNativeScriptUnsupported
			}
		case "script":
			if n.RejectTo != "" || n.MaxReworks != 0 || n.ScriptLanguage != "" && n.ScriptLanguage != "shell" ||
				strings.TrimSpace(n.Script) == "" || len(n.ArtifactOutputs) > 64 || n.Command != "" || n.AgentID != "" ||
				n.ExecutorID != "" || n.SOPWorkflowID != "" || n.RetryStrategy != "" || len(n.CarryOver) != 0 {
				return nil, nil, ErrFixedNativeScriptUnsupported
			}
		case "agent":
			if !validNativeAgentNode(run, n) {
				return nil, nil, ErrFixedNativeScriptUnsupported
			}
			agentCount++
		default:
			return nil, nil, ErrFixedNativeScriptUnsupported
		}
	}
	if agentCount != len(run.NativeAgentRoles) {
		return nil, nil, ErrFixedNativeScriptUnsupported
	}
	next := map[string]string{}
	incoming := map[string]bool{}
	for _, e := range w.Edges {
		if nodes[e.Source].ID == "" || nodes[e.Target].ID == "" || incoming[e.Target] || next[e.Source] != "" || e.When != "" && e.When != "success" {
			return nil, nil, ErrFixedNativeScriptUnsupported
		}
		next[e.Source] = e.Target
		incoming[e.Target] = true
	}
	var id string
	for key := range nodes {
		if !incoming[key] {
			if id != "" {
				return nil, nil, ErrFixedNativeScriptUnsupported
			}
			id = key
		}
	}
	var scripts []domain.WorkflowNode
	var gates nativeChainGates
	var previous domain.WorkflowNode
	if nodes[id].Type != "script" {
		return nil, nil, ErrFixedNativeScriptUnsupported
	}
	for id != "" && len(scripts)+len(gates) < len(nodes) {
		node := nodes[id]
		if node.Type == "approval" {
			if previous.Type != "script" && previous.Type != "agent" {
				return nil, nil, ErrFixedNativeScriptUnsupported
			}
			gates = append(gates, nativeChainGate{WorkflowNode: node, after: len(scripts)})
		} else {
			scripts = append(scripts, node)
		}
		previous, id = node, next[id]
	}
	if id != "" || len(scripts)+len(gates) != len(nodes) || len(scripts) < 2 || len(scripts) > nativeChainLimit {
		return nil, nil, ErrFixedNativeScriptUnsupported
	}
	return scripts, gates, nil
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
	if node.Type == "agent" {
		return buildNativeAgentTask(run, node, index, identity)
	}
	// Stage zero creates the checkout. Successors carry the completed stage's
	// workspace identity and the same frozen branch manifest in the command.
	task, err := buildNativeNodeTask(run, node, 1, "", "", index == 0)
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
	nodes, gates, err := nativeChain(run)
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
		if len(gates) > 1 {
			// Reserve space for each projected decision artifact and its events.
			budget += 4096 * len(gates)
		}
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
	size := 0
	if len(gates) > 1 {
		size = len(gates) * (fixedNativeApprovalMaxEvidence + 512)
	}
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
		if len(e.Prior) != 0 || e.Identity != "" || e.AgentChain || e.IntermediateGate || e.PassedGate != nil || e.ChainApprovals != nil || graph && isNativeChain(command.run) {
			return ErrFixedNativeScriptConflict
		}
		return nil
	}
	if len(e.Reworks) != 0 || len(e.Prior) >= nativeChainLimit ||
		len(e.Prior) == 0 && e.Identity != "" || len(e.Prior) > 0 && !domain.ValidRunnerWorkspaceIdentity(e.Identity) {
		return ErrFixedNativeScriptConflict
	}
	var nodes []domain.WorkflowNode
	var gates nativeChainGates
	if graph {
		var err error
		nodes, gates, err = nativeChain(command.run)
		if err != nil || len(e.Prior) >= len(nodes) || command.run.Status == "succeeded" && len(e.Prior) != len(nodes)-1 ||
			e.AgentChain != (len(command.run.NativeAgentRoles) != 0) ||
			(e.ChainApprovals != nil) != (len(gates) > 1) {
			return ErrFixedNativeScriptConflict
		}
		for _, n := range nodes[len(e.Prior)+1:] {
			if !freshChainNode(command.run.Nodes[n.ID]) {
				return ErrFixedNativeScriptConflict
			}
		}
	}
	if e.ChainApprovals != nil {
		if err := validateNativeChainApprovals(command, e, nodes, gates, graph); err != nil {
			return err
		}
	} else {
		gateIndex, err := validatePassedChainGate(command, e)
		if err != nil {
			return err
		}
		if graph {
			var gate nativeChainGate
			if len(gates) == 1 {
				gate = gates[0]
			}
			if e.IntermediateGate != (gate.ID != "" && gate.after < len(nodes)) {
				return ErrFixedNativeScriptConflict
			}
			if err := validateChainGatePosition(command, e, gate, gateIndex); err != nil {
				return err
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
			if result == nil || result.Generation < max(1, generation) || result.Generation > command.run.Generation || !validWorkerClaimOwner(result.WorkerID) || result.RunnerLeaseExpired || result.RunnerAttempt != 1 || result.TaskVersion <= 0 || result.TaskOperation == (gocql.UUID{}) || result.EventCursor < 0 || result.EventCursor > math.MaxInt64-cursor || stage.StartedAttempt != 1 || len(stage.Reworks) != 0 || len(stage.Prior) != 0 || stage.Identity != "" || stage.AgentChain || stage.IntermediateGate || stage.PassedGate != nil || stage.ChainApprovals != nil {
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
		if err != nil || task.Invocation == nil || !task.Invocation.RequireWorkspaceIdentity || task.Action == domain.RunnerTaskActionContinueAgent && !e.AgentChain || i == 0 && (task.Action != "" || task.ExpectedWorkspaceIdentity != "") ||
			i > 0 && (task.Action != domain.RunnerTaskActionContinueScript && task.Action != domain.RunnerTaskActionContinueAgent || task.ExpectedWorkspaceIdentity != e.Identity) {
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
	prior, agentChain, intermediate, passed, approvals := intent.Prior, intent.AgentChain, intent.IntermediateGate, intent.PassedGate, intent.ChainApprovals
	intent.Prior, intent.Identity, intent.AgentChain, intent.IntermediateGate, intent.PassedGate, intent.ChainApprovals = nil, "", false, false, nil, nil
	now = laterTime(now, time.UnixMilli(intent.PreparedMS).UTC())
	successor := fixedNativeScriptEvidence{TaskID: next.ID, NodeID: next.NodeID, RunnerID: next.RunnerID, PreparedMS: now.UnixMilli(), Input: input, Identity: identity, Prior: append(prior, intent), AgentChain: agentChain, IntermediateGate: intermediate, PassedGate: passed, ChainApprovals: approvals}
	node.Status, node.Attempt, node.StartedAt, node.Provider = "running", 1, now, next.Provider
	message := "脚本已排入执行机器"
	if next.Action == domain.RunnerTaskActionContinueAgent {
		node.Model = next.Invocation.Executor.Model
		message = "Agent 已排入执行机器"
	}
	run.Status = "running"
	appendFixedNativeScriptEvent(run, successor, now, "node.started", message)
	return successor, nil
}
