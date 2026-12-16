// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"path"
	"strings"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const (
	fixedNativeScriptTaskPrefix  = "rt-sc-"
	fixedNativeScriptAttempt     = 1
	fixedNativeScriptMaxEvidence = 2 << 20
	fixedNativeScriptCASAttempts = 8
)

var (
	ErrFixedNativeScriptConflict    = errors.New("ScyllaDB native script does not match its authoritative run intent")
	ErrFixedNativeScriptPending     = errors.New("ScyllaDB native script Runner receipt is pending")
	ErrFixedNativeScriptUnsupported = errors.New("ScyllaDB native execution requires a supported sequential workflow")
)

// FixedNativeScript holds the replayable Runner task and its durable run
// projection. Task is the original unclaimed queue request.
type FixedNativeScript struct {
	Task               domain.RunnerTask
	NodeAttempt        int
	RunnerAttempt      int
	EventCursor        int64
	Completed          bool
	RunnerLeaseExpired bool
	CancelRequested    bool
}

type fixedNativeScriptEvidence struct {
	Prior            []fixedNativeScriptEvidence  `json:"prior,omitempty"`
	Identity         string                       `json:"identity,omitempty"`
	AgentChain       bool                         `json:"agentChain,omitempty"`
	IntermediateGate bool                         `json:"intermediateGate,omitempty"`
	PassedGate       *fixedNativeApprovalEvidence `json:"passedGate,omitempty"`
	ChainApprovals   *fixedNativeChainApprovals   `json:"chainApprovals,omitempty"`
	TaskID           string                       `json:"taskId"`
	RunnerID         string                       `json:"runnerId"`
	NodeID           string                       `json:"nodeId"`
	PreparedMS       int64                        `json:"preparedMs"`
	Input            []byte                       `json:"input"`
	StartedAttempt   int                          `json:"startedAttempt,omitempty"`
	Result           *fixedNativeScriptResult     `json:"result,omitempty"`
	Reworks          []fixedNativeReworkProof     `json:"reworks,omitempty"`
}

func (e fixedNativeScriptEvidence) nodeAttempt() int { return len(e.Reworks) + 1 }

type fixedNativeScriptResult struct {
	RunnerAttempt      int        `json:"runnerAttempt"`
	TaskVersion        int64      `json:"taskVersion"`
	TaskOperation      gocql.UUID `json:"taskOperation"`
	EventCursor        int64      `json:"eventCursor"`
	WorkerID           string     `json:"workerId"`
	Generation         int        `json:"generation"`
	RunnerLeaseExpired bool       `json:"runnerLeaseExpired,omitempty"`
}

// FixedNativeScriptTaskID is independent of the Worker lease generation.
// One logical attempt keeps the same queue identity through Worker takeover.
func FixedNativeScriptTaskID(runID, nodeID string, attempt int) (string, error) {
	if _, err := commandAddress(runID); err != nil || nodeID == "" || len(nodeID) > 191 ||
		strings.TrimSpace(nodeID) != nodeID || attempt <= 0 || uint64(attempt) > math.MaxUint32 {
		return "", ErrFixedNativeScriptUnsupported
	}
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(runID)))
	frame = append(frame, runID...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(nodeID)))
	frame = append(frame, nodeID...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(attempt))
	sum := sha256.Sum256(frame)
	prefix := fixedNativeScriptTaskPrefix
	if attempt > 1 {
		prefix = fixedNativeReworkTaskPrefix
	}
	return prefix + hex.EncodeToString(sum[:]), nil
}

// ValidateFixedNativeWorkflow verifies that a keyed run can produce an exact
// Runner task before either the run or its queue position is published.
func ValidateFixedNativeWorkflow(run domain.Run) error {
	if unplacedProjectAutoRun(run) {
		run = withProjectAutoRunner(run, "project-auto-validation")
	}
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		return err
	}
	_, err = encodeTaskInput(task)
	return err
}

func fixedNativeScriptNode(run domain.Run) (domain.WorkflowNode, error) {
	node, _, err := fixedNativeWorkflowNodes(run)
	return node, err
}

func fixedNativeWorkflowNodes(run domain.Run) (domain.WorkflowNode, domain.WorkflowNode, error) {
	workflow := run.WorkflowSnapshot
	var script, approval domain.WorkflowNode
	if len(workflow.Nodes) < 1 || len(workflow.Nodes) > 2 || len(run.Nodes) != len(workflow.Nodes) ||
		len(workflow.Edges) != len(workflow.Nodes)-1 || len(run.NativeAgentRoles) != 0 || !validFixedNativeExecution(run) {
		return script, approval, ErrFixedNativeScriptUnsupported
	}
	for _, node := range workflow.Nodes {
		if !validFixedNativeNode(run, node) {
			return script, approval, ErrFixedNativeScriptUnsupported
		}
		switch node.Type {
		case "script":
			if script.ID != "" || node.RejectTo != "" || node.MaxReworks != 0 ||
				node.ScriptLanguage != "" && node.ScriptLanguage != "shell" ||
				strings.TrimSpace(node.Script) == "" || len(node.ArtifactOutputs) > 64 {
				return script, approval, ErrFixedNativeScriptUnsupported
			}
			script = node
		case "approval":
			if approval.ID != "" || !validFixedNativeApprovalDefinition(node) {
				return script, approval, ErrFixedNativeScriptUnsupported
			}
			approval = node
		default:
			return script, approval, ErrFixedNativeScriptUnsupported
		}
	}
	if script.ID == "" {
		return script, approval, ErrFixedNativeScriptUnsupported
	}
	if approval.ID != "" {
		edge := workflow.Edges[0]
		if edge.Source != script.ID || edge.Target != approval.ID || edge.When != "" && edge.When != "success" ||
			approval.RejectTo != "" && (approval.RejectTo != script.ID || len(run.RepositoryContexts()) != 0) {
			return script, approval, ErrFixedNativeScriptUnsupported
		}
	}
	return script, approval, nil
}

func validFixedNativeExecution(run domain.Run) bool {
	w, execution := run.WorkflowSnapshot, run.ExecutionContext
	return w.CollaborationMode != "group" && w.Preview == nil && !w.BrowserVerification && w.SOPCheckpoint == nil &&
		len(w.ProjectCredentialIDs) == 0 && len(w.Notifications) == 0 && execution.ExecutionPinned && execution.ExecutionMode == domain.ExecutionModeRunner &&
		validRunnerID(execution.ExecutionRunnerID) && execution.RunnerWorkspaceLayout == domain.RunnerWorkspaceLayoutShared && run.HumanContext == ""
}

func validFixedNativeNode(run domain.Run, node domain.WorkflowNode) bool {
	return node.ID != "" && len(node.ID) <= 191 && strings.TrimSpace(node.ID) == node.ID &&
		run.Nodes[node.ID] != nil && run.Nodes[node.ID].NodeID == node.ID &&
		(node.ExecutionScope == "" || node.ExecutionScope == domain.ExecutionScopeRun) && len(node.CredentialEnv) == 0 &&
		len(node.KnowledgeRefs) == 0 && !node.RunOnWorkspaceRebuild && node.OnFailure != "reject" && len(node.Notifications) == 0 && node.MaxAttempts <= 1
}

func validFixedNativeApprovalDefinition(node domain.WorkflowNode) bool {
	return node.MaxReworks >= 0 && (node.RejectTo != "" || node.MaxReworks == 0) &&
		node.ScriptLanguage == "" && node.Script == "" && node.Command == "" && node.AgentID == "" && node.ExecutorID == "" &&
		node.SOPWorkflowID == "" && len(node.ArtifactOutputs) == 0 && len(node.CarryOver) == 0 && node.RetryStrategy == ""
}

func fixedNativeOutputPaths(node domain.WorkflowNode) ([]string, error) {
	paths := make([]string, 0, len(node.ArtifactOutputs))
	seen := make(map[string]bool, len(node.ArtifactOutputs))
	for _, contract := range node.ArtifactOutputs {
		if !domain.SafeWorkspaceRelPath(contract.Path) || path.Clean(contract.Path) != contract.Path ||
			strings.TrimSpace(contract.Name) == "" || seen[contract.Path] {
			return nil, ErrFixedNativeScriptUnsupported
		}
		seen[contract.Path] = true
		paths = append(paths, contract.Path)
	}
	return paths, nil
}

// BuildFixedNativeScriptTask constructs the byte-stable Runner request from
// the only supported native workflow shape and its frozen workspace.
func BuildFixedNativeScriptTask(run domain.Run) (domain.RunnerTask, error) {
	if isNativeChain(run) {
		return buildNativeChain(run)
	}
	return buildFixedNativeScriptTask(run, 1, "", "")
}

func buildFixedNativeScriptTask(run domain.Run, attempt int, workspaceIdentity, feedback string) (domain.RunnerTask, error) {
	node, err := fixedNativeScriptNode(run)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	return buildNativeNodeTask(run, node, attempt, workspaceIdentity, feedback, true)
}

func buildNativeNodeTask(run domain.Run, node domain.WorkflowNode, attempt int, workspaceIdentity, feedback string, checkout bool) (domain.RunnerTask, error) {
	id, err := FixedNativeScriptTaskID(run.ID, node.ID, attempt)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	repositories, err := fixedNativeGitRepositories(run)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	paths, err := fixedNativeOutputPaths(node)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	sandbox, err := normalizeNativeTaskSandbox(run.WorkflowSnapshot.SandboxSnapshot)
	if err != nil {
		return domain.RunnerTask{}, err
	}
	task := domain.RunnerTask{ID: id, RunID: run.ID, NodeID: node.ID, RunnerID: run.ExecutionContext.ExecutionRunnerID,
		Provider: "terminal", Status: domain.RunnerTaskQueued, MaxAttempts: fixedNativeScriptAttempt,
		Command: domain.BindRunCheckoutScript(node.Script, run.RepositoryContexts()), Workspace: "runs/" + run.ID + "/workspace", Sandbox: sandbox,
		Invocation: &domain.RunnerInvocation{RunID: run.ID, NodeID: node.ID, InvocationID: id,
			ReportOutputs: true, ArtifactTransfer: true, OutputFiles: paths, RequireWorkspaceIdentity: true}}
	if attempt > 1 {
		if len(repositories) != 0 || !domain.ValidRunnerWorkspaceIdentity(workspaceIdentity) {
			return domain.RunnerTask{}, ErrFixedNativeScriptUnsupported
		}
		task.Action, task.ExpectedWorkspaceIdentity = domain.RunnerTaskActionReworkScript, workspaceIdentity
		task.Invocation.HumanContext = feedback
	}
	if checkout && len(repositories) != 0 {
		task.Invocation.VerifiedGitHTTPS = true
		task.Invocation.GitHTTPUserID = run.ExecutionContext.ResponsibleUserID
		task.Invocation.Repositories = repositories
	}
	return task, nil
}

func validateFixedNativeScriptInput(run domain.Run, task domain.RunnerTask) error {
	expected, err := BuildFixedNativeScriptTask(run)
	if task.Action == domain.RunnerTaskActionReworkScript {
		node := run.Nodes[task.NodeID]
		if node == nil || node.Attempt <= 1 || task.Invocation == nil {
			return ErrFixedNativeScriptConflict
		}
		expected, err = buildFixedNativeScriptTask(run, node.Attempt, task.ExpectedWorkspaceIdentity, task.Invocation.HumanContext)
	}
	if err != nil {
		return err
	}
	if task.ID != expected.ID || task.RunID != expected.RunID || task.NodeID != expected.NodeID || task.RunnerID != expected.RunnerID ||
		task.Provider != expected.Provider || task.MaxAttempts != expected.MaxAttempts || len(task.ProjectCredentialIDs) != 0 ||
		len(task.ProjectCredentialEnv) != 0 || task.GitSSHKnownHosts != nil || task.WorkBranchMessage != "" || task.IntegrationLabel != "" {
		return ErrFixedNativeScriptConflict
	}
	// Existing v11 intents did not require a Runner workspace identity.
	if !isChainTask(task.ID) {
		expected.Invocation.RequireWorkspaceIdentity = task.Invocation != nil && task.Invocation.RequireWorkspaceIdentity
	}
	authoritative, err := encodeTaskInput(expected)
	if err != nil {
		return err
	}
	payload, err := encodeTaskInput(task)
	if err != nil || !bytes.Equal(payload, authoritative) {
		return ErrFixedNativeScriptConflict
	}
	return nil
}

func (e fixedNativeScriptEvidence) task(runID string) (domain.RunnerTask, error) {
	var input scyllaTaskInput
	if len(e.Input) == 0 || len(e.Input) > taskSnapshotLimit || json.Unmarshal(e.Input, &input) != nil {
		return domain.RunnerTask{}, ErrFixedNativeScriptConflict
	}
	provider := input.Provider
	if provider == "" {
		provider = "terminal"
	}
	task := domain.RunnerTask{ID: e.TaskID, RunnerID: e.RunnerID, RunID: runID, NodeID: e.NodeID, Provider: provider,
		Status: domain.RunnerTaskQueued, MaxAttempts: fixedNativeScriptAttempt, CreatedAt: time.UnixMilli(e.PreparedMS).UTC()}
	return input.apply(task), nil
}

func (e fixedNativeScriptEvidence) snapshot(runID string) (FixedNativeScript, error) {
	task, err := e.task(runID)
	if err != nil {
		return FixedNativeScript{}, err
	}
	script := FixedNativeScript{Task: task, NodeAttempt: e.nodeAttempt(), RunnerAttempt: e.StartedAttempt}
	if e.Result != nil {
		script.RunnerAttempt, script.EventCursor, script.Completed = e.Result.RunnerAttempt, e.Result.EventCursor, true
		script.RunnerLeaseExpired = e.Result.RunnerLeaseExpired
	}
	return script, nil
}

// A legacy reader ignores unknown proof fields and would drop them on the
// next Runner write. Keep the old wire shape for unaffected Runs. Wrapping
// checkpoint-bearing history removes the required top-level task coordinates,
// so a pre-v2 reader fails closed before it can rewrite the evidence.
type checkpointReworkEnvelope struct {
	Version int                       `json:"version"`
	Script  fixedNativeScriptEvidence `json:"script"`
}

func encodeFixedNativeScriptEvidence(evidence fixedNativeScriptEvidence) ([]byte, error) {
	var value any = evidence
	if evidence.AgentChain {
		value = checkpointReworkEnvelope{Version: 6, Script: evidence}
	} else if evidence.ChainApprovals != nil {
		value = checkpointReworkEnvelope{Version: 5, Script: evidence}
	} else if evidence.IntermediateGate {
		value = checkpointReworkEnvelope{Version: 4, Script: evidence}
	} else if isChainTask(evidence.TaskID) {
		value = checkpointReworkEnvelope{Version: 3, Script: evidence}
	} else if evidence.lastReworkCheckpoint() != nil {
		value = checkpointReworkEnvelope{Version: 2, Script: evidence}
	}
	data, err := json.Marshal(value)
	if err != nil || len(data) > fixedNativeScriptMaxEvidence {
		return nil, ErrFixedNativeScriptConflict
	}
	return data, nil
}

func readFixedNativeScriptEvidence(data []byte) (fixedNativeScriptEvidence, error) {
	var wire struct {
		fixedNativeScriptEvidence
		Version int                        `json:"version"`
		Script  *fixedNativeScriptEvidence `json:"script"`
	}
	if len(data) == 0 || len(data) > fixedNativeScriptMaxEvidence || json.Unmarshal(data, &wire) != nil {
		return fixedNativeScriptEvidence{}, ErrFixedNativeScriptConflict
	}
	if wire.Version == 0 && wire.Script == nil && wire.lastReworkCheckpoint() == nil && !isChainTask(wire.TaskID) && len(wire.Prior) == 0 && wire.Identity == "" && !wire.AgentChain && !wire.IntermediateGate && wire.PassedGate == nil && wire.ChainApprovals == nil {
		return wire.fixedNativeScriptEvidence, nil
	}
	if wire.Script == nil || !(wire.Version == 2 && wire.Script.lastReworkCheckpoint() != nil || wire.Version == 3 && isChainTask(wire.Script.TaskID) ||
		wire.Version == 4 && isChainTask(wire.Script.TaskID) && wire.Script.IntermediateGate ||
		wire.Version == 5 && isChainTask(wire.Script.TaskID) && wire.Script.ChainApprovals != nil ||
		wire.Version == 6 && isChainTask(wire.Script.TaskID) && wire.Script.AgentChain) {
		return fixedNativeScriptEvidence{}, ErrFixedNativeScriptConflict
	}
	canonical, err := encodeFixedNativeScriptEvidence(*wire.Script)
	if err != nil || !bytes.Equal(canonical, data) {
		return fixedNativeScriptEvidence{}, ErrFixedNativeScriptConflict
	}
	return *wire.Script, nil
}

func decodeFixedNativeScriptEvidence(data []byte, command runCommand, withGraph bool) (*fixedNativeScriptEvidence, error) {
	evidence, err := readFixedNativeScriptEvidence(data)
	if err != nil ||
		command.fixedAdmission == nil || command.fixedAdmission.Held == nil || command.workerClaim == nil ||
		command.workerClaim.State != FixedWorkerClaimGranted || command.run.Generation < 1 || evidence.PreparedMS <= 0 ||
		evidence.RunnerID != command.fixedAdmission.Held.RunnerID || evidence.StartedAttempt < 0 || evidence.StartedAttempt > fixedNativeScriptAttempt {
		return nil, ErrFixedNativeScriptConflict
	}
	id, err := FixedNativeScriptTaskID(command.run.ID, evidence.NodeID, evidence.nodeAttempt())
	if isChainTask(evidence.TaskID) {
		id, err = nativeChainID(command.run.ID, evidence.NodeID, len(evidence.Prior))
	}
	if err != nil || id != evidence.TaskID || len(evidence.Input) == 0 || len(evidence.Input) > taskSnapshotLimit {
		return nil, ErrFixedNativeScriptConflict
	}
	if result := evidence.Result; result != nil {
		if !domain.TerminalRunStatus(command.run.Status) && !(command.run.Status == "waiting" && command.nativeApproval != nil) || result.RunnerAttempt < evidence.StartedAttempt || result.RunnerAttempt > fixedNativeScriptAttempt ||
			result.TaskVersion <= 0 || result.TaskOperation == (gocql.UUID{}) || result.EventCursor < 0 ||
			!validWorkerClaimOwner(result.WorkerID) || result.Generation != command.run.Generation || command.run.OwnerInstanceID != "" {
			return nil, ErrFixedNativeScriptConflict
		}
	} else if command.state != commandActive || command.run.Status != "running" {
		return nil, ErrFixedNativeScriptConflict
	}
	if err := validateNativeChain(command, evidence, withGraph); err != nil {
		return nil, err
	}
	if err := validateFixedNativeReworkHistory(command, evidence, withGraph); err != nil {
		return nil, err
	}
	if withGraph {
		task, err := evidence.task(command.run.ID)
		if err != nil || !isChainTask(task.ID) && validateFixedNativeScriptInput(command.run, task) != nil {
			return nil, ErrFixedNativeScriptConflict
		}
		canonical, err := encodeTaskInput(task)
		node := command.run.Nodes[evidence.NodeID]
		expectedStatus := command.run.Status
		if command.nativeApproval != nil {
			expectedStatus = "succeeded"
		}
		if err != nil || !bytes.Equal(canonical, evidence.Input) || node.Attempt != evidence.nodeAttempt() || node.ReworkCount != len(evidence.Reworks) ||
			evidence.Result == nil && node.Status != "running" || evidence.Result != nil && node.Status != expectedStatus {
			return nil, ErrFixedNativeScriptConflict
		}
	}
	return &evidence, nil
}
