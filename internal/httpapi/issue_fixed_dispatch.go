// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

func (d deps) fixedIssueDispatchAvailable() bool {
	if d.fixedIssueDispatchCommands() == nil {
		return false
	}
	_, ok := d.issueStore.(issuestore.DispatchSource)
	return ok
}

func (d deps) fixedIssueDispatchCommands() issuestore.Dispatches {
	if d.issueDispatch != nil {
		return d.issueDispatch
	}
	return d.engine.IssueDispatches()
}

func (h issuesHandlers) dispatchFixedIssue(c *gin.Context) {
	actor, ok := h.requestUser(c.Request, true)
	if !ok || actor == nil || actor.IsGuest || actor.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	var request struct {
		WorkflowID  string `json:"workflowId"`
		RunnerID    string `json:"runnerId"`
		DispatchKey string `json:"dispatchKey"`
		Rerun       bool   `json:"rerun"`
	}
	if !decode(c, &request) {
		return
	}
	if request.RunnerID == "" || strings.TrimSpace(request.RunnerID) != request.RunnerID ||
		!runDispatchKeyPattern.MatchString(request.DispatchKey) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "runnerId and a valid dispatchKey are required"})
		return
	}
	issueID := c.Param("id")
	projectID, ok := h.fixedIssueProject(c, issueID)
	if !ok || !h.requireProjectWriter(c, projectID) {
		return
	}
	mode := "primary"
	if request.Rerun {
		mode = "rerun"
	}
	workflow := strings.TrimSpace(request.WorkflowID)
	// Bind the selected action, not mutable defaults or a freshly loaded
	// title, so a lost response can still recover the original execution.
	fingerprint, err := dispatchFingerprint(actor.ID, workflow, mode, request.RunnerID, nil)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	intent := issuestore.DispatchIntent{IssueID: issueID, ProjectID: projectID, Key: request.DispatchKey, Fingerprint: fingerprint,
		Mode: mode, ActorID: actor.ID}
	ctx := c.Request.Context()
	store := h.fixedIssueDispatchCommands()
	receipt, err := store.LookupIssueDispatch(ctx, intent)
	if err == nil {
		c.JSON(http.StatusCreated, publicTask(receipt.Task))
		return
	}
	if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		respondFixedIssueDispatch(c, err)
		return
	}

	source := h.issueStorage().(issuestore.DispatchSource)
	issue, digest, err := source.IssueDispatchSource(ctx, issueID, projectID)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	if reason := issue.ExecutionBlockedReason(); reason != "" {
		c.JSON(http.StatusConflict, gin.H{"error": reason, "code": "issue_dispatch_blocked"})
		return
	}
	if issue.WithoutSOP() && workflow == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "该需求不使用 LOOP，请先选择要运行的 LOOP"})
		return
	}
	project, found := h.executionProject(projectID)
	if !found || project.ArchivedAt != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "当前项目不存在或已归档"})
		return
	}
	workflow = h.issueDispatchWorkflow(issue, project, workflow)
	definition, found := h.workflowCatalog().Workflow(workflow)
	if !found || definition.Status == "archived" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "issue requires an available workflow"})
		return
	}
	if !definition.Shared && !definition.Generic && definition.ProjectID != projectID {
		c.JSON(http.StatusForbidden, gin.H{"error": "只能在当前项目运行其私有 LOOP"})
		return
	}
	principal := issuestore.DispatchPrincipal(issue, workflow, project.OwnerID)
	if principal <= 0 {
		c.JSON(http.StatusConflict, gin.H{"error": "需求责任人或项目 Owner 未关联有效用户"})
		return
	}
	if _, exists, err := h.accountStorage().Identity(principal); err != nil || !exists {
		if err != nil {
			respondFixedIssueDispatch(c, err)
		} else {
			c.JSON(http.StatusConflict, gin.H{"error": "需求责任人或项目 Owner 未关联有效用户"})
		}
		return
	}
	team := h.runnerProjectAccess()
	runner, found := team.Runner(request.RunnerID)
	if !found || !team.CanUseRunner(runner, projectID, principal) {
		respondFixedIssueDispatch(c, runstore.ErrRunTargetDenied)
		return
	}
	if runner.Status != domain.RunnerStatusOnline {
		respondFixedIssueDispatch(c, runstore.ErrRunTargetUnavailable)
		return
	}
	selected, input, err := h.fixedIssueDispatchInput(ctx, issue, project, workflow)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	target := domain.TelemetryContext{ResponsibleUserID: principal, IssueNumber: issue.Number, TAPDID: issue.RequirementTAPDID(),
		ExecutionRunnerID: runner.ID, ExecutionPinned: true, ExecutionMode: domain.ExecutionModeRunner}
	command := issuestore.DispatchCommand{DispatchIntent: intent, SourceDigest: digest, TriggerOrigin: "manual"}
	if h.issueDispatch != nil {
		if definition.Generic || definition.AutoSelectSandbox || definition.SandboxProfileID == "" {
			fixedExecutionUnavailable(c)
			return
		}
		if definition.Status != "published" {
			c.JSON(http.StatusConflict, gin.H{"error": "the selected workflow must be published", "code": "workflow_unpublished"})
			return
		}
		draft, err := h.prepareNativeIssueRun(ctx, project, definition, command.DispatchIntent, input, selected, target)
		if err != nil {
			respondFixedIssueDispatch(c, err)
			return
		}
		receipt, err = store.CreateIssueDispatchedRun(ctx, command, draft)
		if err != nil {
			respondFixedIssueDispatch(c, err)
			return
		}
		c.JSON(http.StatusCreated, publicTask(receipt.Task))
		return
	}
	receipt, err = h.engine.StartIssueDispatchedRun(ctx, workflow, input, selected, target, command)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusCreated, publicTask(receipt.Task))
}

func (h issuesHandlers) prepareNativeIssueRun(ctx context.Context, project domain.Project, workflow domain.WorkflowDefinition,
	intent issuestore.DispatchIntent, input string, selected []domain.RepositoryContext, target domain.TelemetryContext,
) (domain.Run, error) {
	repositories, err := h.freezeNativeGitRepositories(ctx, project, intent.RunDispatchKey(), selected)
	if err != nil {
		return domain.Run{}, err
	}
	profile, found, err := h.sandboxStorage().LookupWorkflowSandbox(ctx, workflow.SandboxProfileID)
	if err != nil {
		return domain.Run{}, err
	}
	if !found || !domain.CatalogVisible(profile.ProjectID, profile.Shared, intent.ProjectID) || workflow.Shared && !profile.Shared {
		return domain.Run{}, HTTPError{Status: http.StatusConflict, Message: "a visible sandbox is required for this workflow"}
	}
	workflow.SandboxSnapshot = domain.RunnerSandbox(profile)
	target.ProjectID, target.IssueID, target.TaskID = intent.ProjectID, intent.IssueID, intent.TaskID(workflow.ID)
	target.WorkflowID, target.WorkflowVersion = workflow.ID, workflow.Version
	target.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
	run := domain.Run{WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "queued", Input: input,
		Nodes: map[string]*domain.NodeRun{}, ExecutionContext: target}
	bindNativeRunRepositories(&run, repositories)
	for _, node := range workflow.Nodes {
		run.Nodes[node.ID] = &domain.NodeRun{NodeID: node.ID, Status: "pending"}
	}
	return run, nil
}

func (d deps) fixedIssueDispatchInput(ctx context.Context, issue domain.Issue, project domain.Project, workflow string) ([]domain.RepositoryContext, string, error) {
	repositories, err := d.dispatchRepositories(ctx, issue, project)
	if err != nil {
		return nil, "", err
	}
	if len(repositories) > 0 && legacyIssueDefaultBranch(issue.BaseBranch, repositories[0]) {
		issue.BaseBranch = ""
	}
	if err := issuestore.NormalizeRepositoryBranches(&issue, repositories); err != nil {
		return nil, "", apperr.New(apperr.Invalid, err.Error())
	}
	selected := make([]domain.RepositoryContext, 0, len(repositories))
	for _, repository := range repositories {
		branch := issue.WorkBranchForRepository(repository.ID)
		selected = append(selected, domain.RepositoryContext{
			RepositoryID: repository.ID, WorkBranch: branch, RequireExistingWorkBranch: branch != "",
		})
	}
	return selected, appendSOPHandoff(issue, project, workflow, issueDispatchInput(issue)), nil
}

func (h issuesHandlers) fixedIssueRuns(c *gin.Context) {
	issueID := c.Param("id")
	projectID, ok := h.fixedIssueProject(c, issueID)
	if !ok || !h.requireProjectReader(c, projectID) {
		return
	}
	runs, err := h.fixedIssueDispatchCommands().IssueDispatchRuns(c.Request.Context(), issueID, projectID)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusOK, runSummaries(runs))
}

func (h issuesHandlers) fixedIssueProject(c *gin.Context, issueID string) (string, bool) {
	projectID, err := h.issueStorage().IssueProjectID(issueID)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return "", false
	}
	if projectID == "" {
		respondFixedIssueDispatch(c, issuestore.ErrIssueNotFound)
		return "", false
	}
	return projectID, true
}

func respondFixedIssueDispatch(c *gin.Context, err error) {
	switch {
	case errors.Is(err, issuestore.ErrIssueDeleting):
		respondIssueContent(c, err)
	case errors.Is(err, issuestore.ErrIssueNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case errors.Is(err, issuestore.ErrIssueScopeChanged), errors.Is(err, issuestore.ErrDispatchSourceChanged),
		errors.Is(err, issuestore.ErrDispatchPrincipal), errors.Is(err, issuestore.ErrDispatchAlreadyStarted),
		errors.Is(err, issuestore.ErrDispatchRerunMissing), errors.Is(err, issuestore.ErrDispatchBlocked):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_dispatch_conflict"})
	case errors.Is(err, engine.ErrFixedRunnerFeatureUnavailable), errors.Is(err, runstore.ErrRunDispatchRequired):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
	case errors.Is(err, scylladb.ErrFixedNativeScriptUnsupported), errors.Is(err, scylladb.ErrRunnerTaskUnsupported):
		fixedExecutionUnavailable(c)
	default:
		var domainHTTPError HTTPError
		_, appError := apperr.As(err)
		if appError || errors.As(err, &domainHTTPError) {
			respond(c, err)
			return
		}
		respondDispatchRun(c, err)
	}
}
