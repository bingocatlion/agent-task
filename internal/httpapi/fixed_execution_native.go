// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"
	"agentflow/internal/workflowstore"

	"github.com/gin-gonic/gin"
)

const executionDispatchTimingHeader = "X-Mantis-Execution-Dispatch-Timing"

// NativeFixedRunCommands is the native Worker contract for this HTTP surface.
// The native checkpoint routes are wired separately from generic Engine operations.
type NativeFixedRunCommands interface {
	ProjectAutoAvailable() bool
	ReplayDispatch(context.Context, runstore.Dispatch) (domain.Run, error)
	Submit(context.Context, domain.Run, runstore.Dispatch) (domain.Run, error)
	Cancel(context.Context, string, string) error
	Approve(context.Context, string, string, domain.HumanDecision, domain.User) error
	DispatchSettled(context.Context, domain.Run) (bool, error)
}

type scyllaFixedRunCommands struct {
	runs        *scylladb.RunsRepo
	artifacts   *scylladb.ArtifactsRepo
	coordinator *scylladb.FixedAdmissionCoordinator
	tasks       *scylladb.RunnerTasksRepo
	checkpoints *scylladb.CheckpointArchivesRepo
}

type nativeDispatchWorkflowResult struct {
	workflow domain.WorkflowDefinition
	found    bool
	err      error
	sandbox  <-chan nativeDispatchSandboxResult
}

type nativeDispatchSandboxResult struct {
	profile domain.SandboxProfile
	found   bool
	err     error
}

func NewScyllaFixedRunCommands(runs *scylladb.RunsRepo, artifacts *scylladb.ArtifactsRepo, coordinator *scylladb.FixedAdmissionCoordinator, tasks *scylladb.RunnerTasksRepo, checkpoints *scylladb.CheckpointArchivesRepo) (NativeFixedRunCommands, error) {
	if runs == nil || artifacts == nil || coordinator == nil || tasks == nil {
		return nil, errors.New("ScyllaDB native commands require run, artifact, admission and Runner task storage")
	}
	return &scyllaFixedRunCommands{runs: runs, artifacts: artifacts, coordinator: coordinator, tasks: tasks, checkpoints: checkpoints}, nil
}

func (a *scyllaFixedRunCommands) ReplayDispatch(ctx context.Context, dispatch runstore.Dispatch) (domain.Run, error) {
	return a.coordinator.ReplayFixedDispatch(ctx, dispatch)
}

func (a *scyllaFixedRunCommands) ProjectAutoAvailable() bool {
	return a.coordinator.ProjectAutoAvailable()
}

func (a *scyllaFixedRunCommands) Submit(ctx context.Context, run domain.Run, dispatch runstore.Dispatch) (domain.Run, error) {
	return a.submit(ctx, run, dispatch, nil, nil)
}

func (a *scyllaFixedRunCommands) submit(ctx context.Context, run domain.Run, dispatch runstore.Dispatch,
	snapshot *scylladb.DispatchProjectSnapshot, miss *scylladb.FixedDispatchMiss,
) (domain.Run, error) {
	id, err := scylladb.RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil {
		return domain.Run{}, err
	}
	run.ID, run.ExecutionContext.RunID, run.ExecutionContext.TraceID = id, id, id
	if err := a.runs.ValidateNativeSubmission(ctx, run); err != nil {
		return domain.Run{}, err
	}
	if err := a.tasks.AuthorizeNativeAgentRunner(ctx, run); err != nil {
		if errors.Is(err, scylladb.ErrFixedNativeScriptConflict) {
			return domain.Run{}, scylladb.ErrFixedNativeScriptUnsupported
		}
		return domain.Run{}, err
	}
	stored, _, err := a.coordinator.SubmitPreparedDispatch(ctx, run, dispatch, snapshot, miss)
	return stored, err
}

func (a *scyllaFixedRunCommands) CanCancel(ctx context.Context, runID string) (bool, error) {
	return a.coordinator.CanCancel(ctx, runID)
}

func (a *scyllaFixedRunCommands) Cancel(ctx context.Context, runID, projectID string) error {
	return a.coordinator.CancelForProject(ctx, runID, projectID)
}

func (a *scyllaFixedRunCommands) Approve(ctx context.Context, runID, projectID string, decision domain.HumanDecision, actor domain.User) error {
	_, err := a.runs.ApproveFixedNativeRun(ctx, runID, projectID, decision, scylladb.FixedNativeApprovalActor{
		UserID: actor.ID, Login: actor.LoginName, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(actor.LoginName),
	}, a.artifacts)
	return err
}

func (a *scyllaFixedRunCommands) Reject(ctx context.Context, runID, projectID string, request domain.RejectRequest, actor domain.User) error {
	_, err := a.runs.RejectFixedNativeRun(ctx, runID, projectID, request, scylladb.FixedNativeApprovalActor{
		UserID: actor.ID, Login: actor.LoginName, AllowlistedAdmin: repo.IsAllowlistedPlatformAdmin(actor.LoginName),
	}, a.tasks, a.artifacts)
	return err
}

func (a *scyllaFixedRunCommands) DispatchSettled(ctx context.Context, run domain.Run) (bool, error) {
	if !domain.TerminalRunStatus(run.Status) || run.HasActiveNode() || run.ExecutionContext.ParentRunID != "" || run.IsWorkspace() {
		return false, nil
	}
	if settled, err := a.runs.HistoricalDispatchSettled(ctx, run); settled || err != nil {
		return settled, err
	}
	proof, found, err := a.runs.ReadFixedRunAdmission(ctx, run.ID)
	if errors.Is(err, scylladb.ErrRunFamilyOwnsExecution) {
		settled, err := a.coordinator.FamilyDispatchSettled(ctx, run)
		if !settled || err != nil {
			return false, err
		}
	} else if err != nil || !found || proof.State != scylladb.FixedAdmissionReleased && proof.State != scylladb.FixedAdmissionRejected {
		return false, err
	}
	outstanding, err := a.tasks.OutstandingDispatchRunnerWork(run.ID)
	return !outstanding && err == nil, err
}

func (h *runsHandlers) nativeDispatch(c *gin.Context) {
	var input struct {
		WorkflowID    string                 `json:"workflowId"`
		Input         string                 `json:"input"`
		ProjectID     string                 `json:"projectId"`
		RunnerID      *string                `json:"runnerId,omitempty"`
		Assignment    string                 `json:"assignment,omitempty"`
		DispatchKey   string                 `json:"dispatchKey"`
		KnowledgeRefs *[]domain.KnowledgeRef `json:"knowledgeRefs,omitempty"`
	}
	if !decode(c, &input) {
		return
	}
	timing := nativeDispatchTiming(c)
	if timing != nil {
		timing.beginStage("execution_dispatch_prepare")
	}
	auto := input.Assignment == "auto"
	if input.Assignment != "" && (!auto || input.RunnerID != nil) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "自动分配需要 dispatchKey，且不能同时指定 runnerId", "code": "dispatch_assignment_invalid"})
		return
	}
	if (auto && !h.native.ProjectAutoAvailable()) || input.KnowledgeRefs != nil {
		fixedExecutionUnavailable(c)
		return
	}
	projectID, workflowID := strings.TrimSpace(input.ProjectID), strings.TrimSpace(input.WorkflowID)
	var runnerID string
	if input.RunnerID != nil {
		runnerID = strings.TrimSpace(*input.RunnerID)
	}
	if projectID == "" || !auto && runnerID == "" || workflowID == "" || !runDispatchKeyPattern.MatchString(input.DispatchKey) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "projectId, workflowId, a dispatch target and a valid dispatchKey are required", "code": "fixed_dispatch_required"})
		return
	}
	actor, ok := h.requestUser(c.Request, true)
	if !ok || actor.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	ctx := c.Request.Context()
	scyllaCommands, scylla := h.native.(*scyllaFixedRunCommands)
	stageStart := timing.markTime()
	snapshot, writer, err := h.nativeDispatchWriter(ctx, projectID, actor.LoginName, actor.ID, scylla && !auto)
	timing.recordElapsed("execution_dispatch_writer", stageStart)
	if err != nil {
		respondDispatchUnavailable(c)
		return
	}
	if !writer {
		c.JSON(http.StatusForbidden, gin.H{"error": "只有项目成员、项目 Owner 或平台管理员可以修改该项目的内容"})
		return
	}
	fingerprint, err := dispatchFingerprint(actor.ID, workflowID, input.Input, runnerID, nil)
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	dispatch := runstore.Dispatch{ProjectID: projectID, DispatchKey: input.DispatchKey, Fingerprint: fingerprint}
	catalog := h.workflowCatalog()
	catalogReader, contextualCatalog := catalog.(workflowstore.ContextReader)
	var prefetchedWorkflow <-chan nativeDispatchWorkflowResult
	if scylla && !auto && snapshot != nil && contextualCatalog {
		// Replay still wins over catalog results and cancels either read.
		catalogCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		result := make(chan nativeDispatchWorkflowResult, 1)
		prefetchedWorkflow = result
		sandboxes := h.sandboxStorage()
		go func() {
			workflow, found, err := catalogReader.WorkflowContext(catalogCtx, workflowID)
			prepared := nativeDispatchWorkflowResult{workflow: workflow, found: found, err: err}
			if err != nil || !found || catalogCtx.Err() != nil || !nativeDispatchCanReadSandbox(workflow, projectID) {
				result <- prepared
				return
			}
			sandbox := make(chan nativeDispatchSandboxResult, 1)
			prepared.sandbox = sandbox
			result <- prepared
			profile, found, err := sandboxes.LookupWorkflowSandbox(catalogCtx, workflow.SandboxProfileID)
			sandbox <- nativeDispatchSandboxResult{profile: profile, found: found, err: err}
		}()
	}
	stageStart = timing.markTime()
	var existing domain.Run
	var miss *scylladb.FixedDispatchMiss
	if scylla && !auto {
		existing, miss, err = scyllaCommands.coordinator.CheckFixedDispatchReplay(ctx, dispatch)
	} else {
		existing, err = h.native.ReplayDispatch(ctx, dispatch)
	}
	timing.recordElapsed("execution_dispatch_replay_lookup", stageStart)
	if err == nil {
		if timing != nil {
			timing.finishStage()
		}
		c.JSON(http.StatusCreated, publicRun(existing, false))
		return
	}
	if !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		respondDispatchRun(c, err)
		return
	}
	if scylla && !auto && snapshot != nil && miss != nil {
		openingCtx, cancelOpening := context.WithCancel(ctx)
		defer cancelOpening()
		miss = scyllaCommands.coordinator.PrefetchFixedDispatchRunner(openingCtx, miss, runnerID)
	}
	stageStart = timing.markTime()
	var project domain.Project
	var found bool
	var projectErr error
	reader, scopedRead := h.projectSettings.(interface {
		ReadProject(context.Context, string) (domain.Project, bool, error)
	})
	switch {
	case snapshot != nil:
		project, projectErr = snapshot.Settings(ctx)
		found = projectErr == nil
	case scopedRead:
		project, found, projectErr = reader.ReadProject(ctx, projectID)
	default:
		project, found = h.executionProject(projectID)
	}
	timing.recordElapsed("execution_dispatch_project", stageStart)
	if projectErr != nil {
		respondDispatchUnavailable(c)
		return
	}
	if !found || project.ArchivedAt != nil {
		respondDispatchRun(c, runstore.ErrRunDispatchForbidden)
		return
	}
	stageStart = timing.markTime()
	var workflow domain.WorkflowDefinition
	var workflowErr error
	var prefetchedSandbox <-chan nativeDispatchSandboxResult
	switch {
	case prefetchedWorkflow != nil:
		select {
		case result := <-prefetchedWorkflow:
			workflow, found, workflowErr = result.workflow, result.found, result.err
			prefetchedSandbox = result.sandbox
		case <-ctx.Done():
			workflowErr = ctx.Err()
		}
	case contextualCatalog:
		workflow, found, workflowErr = catalogReader.WorkflowContext(ctx, workflowID)
	default:
		workflow, found = catalog.Workflow(workflowID)
	}
	timing.recordElapsed("execution_dispatch_workflow", stageStart)
	if workflowErr != nil {
		respondDispatchUnavailable(c)
		return
	}
	if !found || !workflow.Shared && workflow.ProjectID != projectID {
		c.JSON(http.StatusNotFound, gin.H{"error": "workflow not found"})
		return
	}
	if workflow.Status != "published" {
		c.JSON(http.StatusConflict, gin.H{"error": "the selected workflow must be published", "code": "workflow_unpublished"})
		return
	}
	if !nativeDispatchUsesFixedSandbox(workflow) {
		fixedExecutionUnavailable(c)
		return
	}
	repositories, err := h.freezeNativeGitRepositories(ctx, project, dispatch.DispatchKey, nil)
	if err != nil {
		if errors.Is(err, scylladb.ErrFixedNativeScriptUnsupported) {
			fixedExecutionUnavailable(c)
		} else {
			respond(c, err)
		}
		return
	}
	stageStart = timing.markTime()
	var profile domain.SandboxProfile
	if prefetchedSandbox == nil {
		profile, found, err = h.sandboxStorage().LookupWorkflowSandbox(ctx, workflow.SandboxProfileID)
	} else {
		select {
		case result := <-prefetchedSandbox:
			profile, found, err = result.profile, result.found, result.err
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	timing.recordElapsed("execution_dispatch_sandbox", stageStart)
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	if !found || !domain.CatalogVisible(profile.ProjectID, profile.Shared, projectID) || workflow.Shared && !profile.Shared {
		c.JSON(http.StatusConflict, gin.H{"error": "a visible sandbox is required for this workflow", "code": "sandbox_required"})
		return
	}
	workflow.SandboxSnapshot = domain.RunnerSandbox(profile)
	run := domain.Run{WorkflowID: workflow.ID, WorkflowSnapshot: workflow, Status: "queued", Input: input.Input, Nodes: map[string]*domain.NodeRun{},
		ExecutionContext: domain.TelemetryContext{ProjectID: projectID, ResponsibleUserID: actor.ID,
			WorkflowID: workflow.ID, WorkflowVersion: workflow.Version}}
	bindNativeRunRepositories(&run, repositories)
	if auto {
		run.ExecutionContext.ExecutionPool = domain.ExecutionPoolProjectAuto
	} else {
		run.ExecutionContext.ExecutionRunnerID = runnerID
		run.ExecutionContext.ExecutionMode = domain.ExecutionModeRunner
		run.ExecutionContext.ExecutionPinned = true
		run.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
	}
	for _, node := range workflow.Nodes {
		run.Nodes[node.ID] = &domain.NodeRun{NodeID: node.ID, Status: "pending"}
	}
	var lookupRole func(string) (domain.AgentDefinition, bool)
	if h.assetCatalog != nil {
		lookupRole = h.assetCatalog.Agent
	}
	if err := scylladb.FreezeNativeAgentRoles(&run, lookupRole); err != nil {
		fixedExecutionUnavailable(c)
		return
	}
	if timing != nil {
		timing.finishStage()
		ctx = scylladb.WithFixedAdmissionSubmitTiming(ctx, func(phase string, elapsed time.Duration) {
			timing.addStage("execution_dispatch_"+phase, elapsed)
		})
		if c.GetHeader(executionDispatchTimingHeader) == "1" {
			ctx = scylladb.WithFixedAdmissionSubmitDetails(ctx)
		}
	}
	if snapshot != nil || miss != nil {
		run, err = scyllaCommands.submit(ctx, run, dispatch, snapshot, miss)
	} else {
		run, err = h.native.Submit(ctx, run, dispatch)
	}
	switch {
	case err == nil:
		c.JSON(http.StatusCreated, publicRun(run, false))
	case errors.Is(err, scylladb.ErrDispatchProjectChanged):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "dispatch_project_changed"})
	case errors.Is(err, scylladb.ErrFixedNativeScriptUnsupported), errors.Is(err, scylladb.ErrRunnerTaskUnsupported):
		fixedExecutionUnavailable(c)
	default:
		respondDispatchRun(c, err)
	}
}

func nativeDispatchCanReadSandbox(workflow domain.WorkflowDefinition, projectID string) bool {
	return (workflow.Shared || workflow.ProjectID == projectID) && workflow.Status == "published" &&
		nativeDispatchUsesFixedSandbox(workflow)
}

func nativeDispatchUsesFixedSandbox(workflow domain.WorkflowDefinition) bool {
	return !workflow.Generic && !workflow.AutoSelectSandbox && workflow.SandboxProfileID != ""
}

func (h *runsHandlers) nativeDispatchWriter(ctx context.Context, projectID, actorLogin string, actorID int64,
	useSnapshot bool,
) (*scylladb.DispatchProjectSnapshot, bool, error) {
	if !h.authRequired() {
		return nil, true, nil
	}
	if useSnapshot {
		reader, ok := h.projectAccessStore().(interface {
			ReadDispatchProject(context.Context, string) (*scylladb.DispatchProjectSnapshot, error)
		})
		if ok {
			snapshot, err := reader.ReadDispatchProject(ctx, projectID)
			if err != nil {
				return nil, false, err
			}
			if snapshot != nil {
				membership := snapshot.Membership()
				if membership.HasWritableMember(actorID) {
					if membership.ArchivedAt != nil {
						// An archived project may replay. On a miss, read its current state.
						return nil, true, nil
					}
					return snapshot, true, nil
				}
			}
			return nil, h.currentPlatformAdmin(actorLogin, actorID), nil
		}
	}
	project, found, err := h.projectAccessStore().ProjectMembership(projectID)
	if err != nil {
		return nil, false, err
	}
	member := !h.fixedExecution && (!found || projectOpen(project)) || found && project.HasWritableMember(actorID)
	return nil, member || h.currentPlatformAdmin(actorLogin, actorID), nil
}

func (h *runsHandlers) nativeApprove(c *gin.Context) {
	var decision domain.HumanDecision
	if !decode(c, &decision) {
		return
	}
	runID := c.Param("id")
	access, found, err := h.runAccessStore().RunAccess(runID)
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	if !found || access.ID != runID || access.ProjectID == "" || access.PersonalWorkspace {
		c.JSON(http.StatusNotFound, gin.H{"error": "run not found"})
		return
	}
	if !h.requireRunProjectAccess(c, access.ProjectID, true) || rejectBlockedIssueRun(h.deps, c, runID) {
		return
	}
	actor, ok := h.requestUser(c.Request, true)
	if !ok || actor == nil || actor.IsGuest || actor.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	err = h.native.Approve(c.Request.Context(), runID, access.ProjectID, decision, actor.ToDomain())
	switch {
	case err == nil:
		respond(c, nil)
	case errors.Is(err, runstore.ErrRunDecisionStale):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "run_decision_stale"})
	case errors.Is(err, scylladb.ErrNativeWorkspaceCheckpointInUse):
		c.Header("Retry-After", "1")
		c.JSON(http.StatusConflict, gin.H{"error": "工作区检查点正在保存，请稍后审批", "code": domain.WorkspaceErrorBusy})
	case errors.Is(err, scylladb.ErrFixedNativeApprovalInvalid):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "run_decision_invalid"})
	case errors.Is(err, scylladb.ErrFixedNativeApprovalScope):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error(), "code": "run_decision_denied"})
	default:
		respondDispatchRun(c, err)
	}
}

func (h *runsHandlers) nativeReject(c *gin.Context) {
	commands, ok := h.native.(*scyllaFixedRunCommands)
	if !ok {
		fixedExecutionUnavailable(c)
		return
	}
	var request domain.RejectRequest
	if !decode(c, &request) {
		return
	}
	runID := c.Param("id")
	access, found, err := h.runAccessStore().RunAccess(runID)
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	if !found || access.ID != runID || access.ProjectID == "" || access.PersonalWorkspace {
		c.JSON(http.StatusNotFound, gin.H{"error": "run not found"})
		return
	}
	if !h.requireRunProjectAccess(c, access.ProjectID, true) || rejectBlockedIssueRun(h.deps, c, runID) {
		return
	}
	actor, ok := h.requestUser(c.Request, true)
	if !ok || actor == nil || actor.IsGuest || actor.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	err = commands.Reject(c.Request.Context(), runID, access.ProjectID, request, actor.ToDomain())
	switch {
	case err == nil:
		respond(c, nil)
	case errors.Is(err, runstore.ErrRunDecisionStale):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "run_decision_stale"})
	case errors.Is(err, scylladb.ErrNativeWorkspaceCheckpointInUse):
		c.Header("Retry-After", "1")
		c.JSON(http.StatusConflict, gin.H{"error": "工作区检查点正在保存，请稍后打回", "code": domain.WorkspaceErrorBusy})
	case errors.Is(err, scylladb.ErrFixedNativeReworkLimit), errors.Is(err, scylladb.ErrFixedNativeReworkRunner),
		errors.Is(err, scylladb.ErrFixedNativeReworkCheckpoint), errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "run_rework_unavailable"})
	case errors.Is(err, scylladb.ErrFixedNativeApprovalInvalid), errors.Is(err, scylladb.ErrFixedNativeReworkTarget):
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "run_decision_invalid"})
	case errors.Is(err, scylladb.ErrFixedNativeApprovalScope):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error(), "code": "run_decision_denied"})
	default:
		respondDispatchRun(c, err)
	}
}

func (h *runsHandlers) nativeCancel(c *gin.Context) {
	actor, ok := h.requestUser(c.Request, true)
	if !ok || actor == nil || actor.IsGuest || actor.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	runID := c.Param("id")
	access, found, err := h.runAccessStore().RunAccess(runID)
	if err != nil {
		respondDispatchRun(c, err)
		return
	}
	if !found || access.ID != runID || access.ProjectID == "" || access.PersonalWorkspace {
		c.JSON(http.StatusNotFound, gin.H{"error": "run not found"})
		return
	}
	if !h.requireRunProjectAccess(c, access.ProjectID, true) {
		return
	}
	err = h.native.Cancel(c.Request.Context(), runID, access.ProjectID)
	switch {
	case err == nil:
		respond(c, nil)
	case errors.Is(err, scylladb.ErrFixedRunAdmissionConflict), errors.Is(err, scylladb.ErrFixedAdmissionConflict),
		errors.Is(err, scylladb.ErrFixedAdmissionCleanupRequired):
		c.JSON(http.StatusConflict, gin.H{"error": "当前运行状态无法取消，请刷新详情", "code": "run_cancel_conflict"})
	default:
		respondDispatchRun(c, err)
	}
}
