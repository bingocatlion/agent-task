// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
	"agentflow/internal/workflowstore"
)

var ErrFixedRunnerFeatureUnavailable = errors.New("this operation is unavailable in fixed Runner execution")

// NewFixedRunnerRuntime creates a worker or API-mode Engine with no legacy
// SQL store. The caller supplies the same execution backend to the Runner
// transport, lifecycle, admission, workspace and artifact boundaries.
func NewFixedRunnerRuntime(sm *runtime.Manager, workflows workflowstore.Reader, assets assetstore.RuntimeReader,
	config ExecutionConfiguration, stores ExecutionRuntimeStores,
) (*Engine, error) {
	if stores.Workspaces == nil {
		stores.Workspaces, _ = stores.Lifecycle.(runstore.Workspaces)
	}
	for _, dependency := range []struct {
		name  string
		value any
	}{
		{"staging workspace manager", sm}, {"workflow catalog", workflows}, {"runtime asset catalog", assets},
		{"project store", config.Projects}, {"account store", config.Accounts}, {"project credential vault", config.ProjectCredentials},
		{"Runner backend", config.Runners}, {"run lifecycle", stores.Lifecycle}, {"instance registry", stores.Instances},
		{"workspace store", stores.Workspaces}, {"artifact store", stores.Artifacts}, {"timeline store", stores.Timeline},
	} {
		if missingExecutionDependency(dependency.value) {
			return nil, fmt.Errorf("fixed Runner runtime requires %s", dependency.name)
		}
	}
	keyed, ok := stores.Lifecycle.(runstore.KeyedDispatchLifecycle)
	if !ok || !keyed.RequiresDispatchKey() {
		return nil, errors.New("fixed Runner runtime requires a keyed fixed-target lifecycle")
	}
	if _, ok := stores.Lifecycle.(runstore.FixedAdmission); !ok || stores.Admission != nil {
		return nil, errors.New("fixed Runner runtime requires admission on the keyed lifecycle")
	}
	if _, ok := stores.Workspaces.(runstore.WorkspaceResourceReader); !ok {
		return nil, errors.New("fixed Runner runtime requires checked workspace resource cleanup")
	}
	if !missingExecutionDependency(config.Repositories) {
		if _, ok := stores.Lifecycle.(fixedRunHeaderReader); !ok {
			return nil, errors.New("fixed Runner runtime requires checked run headers for repository checkout")
		}
	}
	if missingExecutionDependency(config.Issues) {
		config.Issues = nil
	}
	e := NewWithExecutionRuntime(nil, sm, workflows, assets, config, stores)
	e.fixedRunnerRuntime = true
	return e, nil
}

// FixedRunnerRuntime reports whether this Engine can serve the standalone
// fixed Runner transport without a legacy SQL store.
func (e *Engine) FixedRunnerRuntime() bool {
	return e != nil && e.fixedRunnerRuntime
}

// ProjectAutoRunnerAvailable reports whether this fixed Runner runtime can
// durably queue a project request before a machine has been selected.
func (e *Engine) ProjectAutoRunnerAvailable() bool {
	if !e.FixedRunnerRuntime() {
		return false
	}
	_, ok := e.runLifecycle.(runstore.ProjectAutoAdmission)
	return ok
}

// NestedRunnerWorkflowsAvailable reports whether the selected lifecycle can
// create a child and attach it to the running parent node atomically.
func (e *Engine) NestedRunnerWorkflowsAvailable() bool {
	if !e.FixedRunnerRuntime() {
		return false
	}
	_, ok := e.runLifecycle.(runstore.ChildLifecycle)
	return ok
}

func unboundProjectAuto(ec domain.TelemetryContext) bool {
	return ec.ExecutionPool == domain.ExecutionPoolProjectAuto && ec.ExecutionRunnerID == "" &&
		ec.ExecutionMode == "" && ec.RunnerWorkspaceLayout == "" && !ec.ExecutionPinned
}

func missingExecutionDependency(value any) bool {
	if value == nil {
		return true
	}
	v := reflect.ValueOf(value)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return v.IsNil()
	default:
		return false
	}
}

func (e *Engine) validateFixedRunnerWorkflow(wf domain.WorkflowDefinition, repositories []domain.RepositoryContext, ec domain.TelemetryContext) error {
	if !e.fixedRunnerRuntime {
		return nil
	}
	var runner domain.Runner
	if len(repositories) != 0 || slices.ContainsFunc(wf.Nodes, func(node domain.WorkflowNode) bool { return node.Type == "agent" }) {
		runner, _ = e.executionRunnerDirectory().Runner(ec.ExecutionRunnerID)
	}
	nested := ec.ParentRunID != ""
	if nested && (ec.ParentNodeID == "" || ec.WorkspaceRunID == "" || !ec.ExecutionPinned || ec.ExecutionRunnerID == "" ||
		ec.ExecutionMode != domain.ExecutionModeRunner || ec.RunnerWorkspaceLayout != domain.RunnerWorkspaceLayoutShared) {
		return fmt.Errorf("%w: nested LOOP requires an attached Runner workspace", ErrFixedRunnerFeatureUnavailable)
	}
	if nested && wf.ExecutorDefaults == nil {
		var err error
		wf.ExecutorDefaults, err = e.fixedSOPExecutorDefaults(wf, ec, runner)
		if err != nil {
			return err
		}
	}
	return e.checkFixedRunnerWorkflow(wf, repositories, ec, runner, false, nested)
}

func (e *Engine) checkFixedRunnerWorkflow(wf domain.WorkflowDefinition, repositories []domain.RepositoryContext, ec domain.TelemetryContext, runner domain.Runner, awaitingTarget, nested bool) error {
	if wf.ID == "" || !nested && (wf.Generic || ec.ParentRunID != "" || ec.WorkspaceRunID != "") ||
		nested && (!e.NestedRunnerWorkflowsAvailable() || wf.Status == "archived") ||
		wf.AutoSelectSandbox || (wf.Preview != nil && wf.Preview.Enabled) || wf.CollaborationMode != "" ||
		ec.ProjectID == "" || ec.ResponsibleUserID <= 0 || ec.ScheduleJobID != "" || ec.SharedScheduleID != "" ||
		ec.IsEvolutionReplay() || len(ec.EvolutionCanaryIDs) != 0 ||
		wf.BrowserVerification ||
		ec.KnowledgeRefs != nil && len(*ec.KnowledgeRefs) > 0 {
		return fmt.Errorf("%w: an explicit project workflow and sandbox are required", ErrFixedRunnerFeatureUnavailable)
	}
	if ec.ExecutionPool == domain.ExecutionPoolProjectAuto && (!e.ProjectAutoRunnerAvailable() ||
		!awaitingTarget && (!ec.ExecutionPinned || ec.ExecutionRunnerID == "" || ec.ExecutionMode != domain.ExecutionModeRunner)) {
		return fmt.Errorf("%w: project auto execution requires an admitted Runner", ErrFixedRunnerFeatureUnavailable)
	}
	if !wf.Generic && strings.TrimSpace(wf.ProjectID) == "" || strings.TrimSpace(wf.SandboxProfileID) == "" {
		return fmt.Errorf("%w: an explicit sandbox is required", ErrFixedRunnerFeatureUnavailable)
	}
	if !wf.Shared && !wf.Generic && wf.ProjectID != ec.ProjectID {
		return apperr.New(apperr.Forbidden, "只能在当前项目运行其私有 LOOP")
	}
	if err := validateFixedRepositoryDefinitions(repositories); err != nil {
		return err
	}
	if !awaitingTarget && len(repositories) > 0 && !fixedRunnerGitCapable(runner) {
		return fmt.Errorf("%w: HTTPS checkout requires Runner %s or newer", ErrFixedRunnerFeatureUnavailable, domain.RunnerVersionVerifiedGitCheckout)
	}
	for _, node := range wf.Nodes {
		if node.RunOnWorkspaceRebuild || len(node.KnowledgeRefs) > 0 || len(node.CredentialEnv) > 0 ||
			node.ExecutionScope == domain.ExecutionScopeRepositories && len(repositories) == 0 {
			return fmt.Errorf("%w: workflow node %q requires a repository, workspace preparation or personal credentials", ErrFixedRunnerFeatureUnavailable, node.ID)
		}
		switch node.Type {
		case "script", "command", "approval":
		case "sop":
			if !e.NestedRunnerWorkflowsAvailable() || strings.TrimSpace(node.SOPWorkflowID) == "" {
				return fmt.Errorf("%w: node %q requires nested LOOP support and a target", ErrFixedRunnerFeatureUnavailable, node.ID)
			}
		case "agent":
			agent, ok := e.runtimeAssetReader().Agent(node.AgentID)
			if wf.Generic {
				agent, ok = e.runtimeWorkflowAgent(wf, node.AgentID, ec.ProjectID)
			}
			if !ok || !domain.CatalogVisible(agent.ProjectID, agent.Shared, ec.ProjectID) {
				return apperr.New(apperr.NotFound, "当前项目角色不存在")
			}
			if err := validateFixedRunnerAgent(wf, node, agent, ec, runner, awaitingTarget); err != nil {
				return err
			}
		default:
			return fmt.Errorf("%w: workflow node type %q", ErrFixedRunnerFeatureUnavailable, node.Type)
		}
	}
	return e.checkGongfengIssue(domain.Run{ExecutionContext: ec})
}

func validateFixedRunnerAgent(wf domain.WorkflowDefinition, node domain.WorkflowNode, agent domain.AgentDefinition, ec domain.TelemetryContext, runner domain.Runner, awaitingTarget bool) error {
	if agent.KnowledgeBase || agent.PlatformMCP || len(agent.MCPServers) > 0 {
		return fmt.Errorf("%w: role %q private knowledge and MCP bindings", ErrFixedRunnerFeatureUnavailable, agent.ID)
	}
	for _, gate := range agent.Verification {
		if strings.EqualFold(gate.Mode, domain.VerificationModeMR) || gate.ExecutionScope == domain.ExecutionScopeRepositories {
			return fmt.Errorf("%w: role %q requires repository verification", ErrFixedRunnerFeatureUnavailable, agent.ID)
		}
	}
	for _, hook := range agent.Hooks {
		if hook.ExecutionScope == domain.ExecutionScopeRepositories {
			return fmt.Errorf("%w: role %q requires repository hooks", ErrFixedRunnerFeatureUnavailable, agent.ID)
		}
	}
	if awaitingTarget && agent.ExecutorID == "" && followsSOPExecutorDefault(node, agent) {
		return nil
	}
	executor, err := workflowNodeExecutor(nil, wf, node, agent)
	if err != nil {
		return err
	}
	if !domain.SupportsRunnerLogin(executor.Kind) || (!awaitingTarget &&
		(runner.ID == "" || !runner.SupportsReportedOutputs() || !runner.SupportsProvider(executor.Kind) ||
			sopRunnerAuthMode(ec, runner, executor.Kind) != domain.RuntimeAuthLocal)) {
		return fmt.Errorf("%w: role %q requires a Runner-native login and reported outputs", ErrFixedRunnerFeatureUnavailable, agent.ID)
	}
	return nil
}

func (e *Engine) checkGongfengIssue(run domain.Run) error {
	if !e.fixedRunnerRuntime {
		return forbidClosedGongfengIssue(e.repo, run)
	}
	id := strings.TrimSpace(run.ExecutionContext.IssueID)
	if id == "" {
		return nil
	}
	if e.executionConfiguration.Issues == nil {
		return fmt.Errorf("%w: issue-linked execution requires an issue reader", ErrFixedRunnerFeatureUnavailable)
	}
	issue, found := e.executionIssue(id)
	if !found || issue.ID != id || issue.ProjectID != run.ExecutionContext.ProjectID {
		return apperr.New(apperr.NotFound, "当前项目需求不存在")
	}
	if issue.GongfengClosed() {
		return errGongfengIssueClosed
	}
	return nil
}

func (e *Engine) platformRunnerPrivilegedSandbox(ctx context.Context) (bool, error) {
	if e.repo == nil {
		return false, nil
	}
	return e.admission().PlatformRunnerSettings().PlatformRunnerPrivilegedSandbox(ctx)
}
