package httpapi

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/gitwork"
	"agentflow/internal/observability"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
)

type analyticsSnapshotReader interface {
	Analytics(domain.AnalyticsFilter) domain.AnalyticsSnapshot
}

type runsHandlers struct {
	analyticsReader analyticsSnapshotReader
	*deps
	dispatches        runstore.DispatchRegistry
	fixedHeaderLister runstore.FixedRunHeaderLister
	detailsReader     runstore.RunDetailsReader
	runnerTasks       runnertaskstore.RunQueue
	runnerControls    *runnerControlHub
	evalJobs          *runEvalHub
	terminals         runtime.TerminalPool
	assistant         *assistantHandlers
	native            NativeFixedRunCommands
}

func (h *runsHandlers) runDetailsReader() runstore.RunDetailsReader {
	if h.detailsReader != nil {
		return h.detailsReader
	}
	return h.runHTTPStorage()
}

func (h *runsHandlers) analytics(c *gin.Context) {
	filter := domain.AnalyticsFilter{
		Origin:           c.Query("origin"),
		ProjectID:        c.Query("projectId"),
		WorkflowID:       c.Query("workflowId"),
		Scope:            strings.TrimSpace(c.Query("scope")),
		IncludeDashboard: c.Query("dashboard") == "1",
		UserID:           strings.TrimSpace(c.Query("userId")),
		IssueSource:      strings.TrimSpace(c.Query("issueSource")),
		RequirementsOnly: c.Query("requirementsOnly") == "1",
		Grain:            strings.TrimSpace(c.Query("grain")),
		TimeZone:         strings.TrimSpace(c.Query("tz")),
	}
	if raw := c.Query("from"); raw != "" {
		value, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			c.JSON(400, map[string]string{"error": "invalid from timestamp"})
			return
		}
		filter.From = value
	}
	if raw := c.Query("to"); raw != "" {
		value, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			c.JSON(400, map[string]string{"error": "invalid to timestamp"})
			return
		}
		filter.To = value
	}
	if filter.Origin != "" && filter.Origin != "all" && filter.Origin != "internal" && filter.Origin != "external" {
		c.JSON(400, gin.H{"error": "origin 必须为 all、internal 或 external"})
		return
	}
	if projectID := strings.TrimSpace(filter.ProjectID); projectID != "" {
		if !h.requireProjectReader(c, projectID) {
			return
		}
	} else if allowedProjects, restricted := h.visibleProjectIDSet(c.Request); restricted {
		ids := make([]string, 0, len(allowedProjects))
		for id := range allowedProjects {
			ids = append(ids, id)
		}
		filter.ProjectIDs = ids
	}
	if wfID := strings.TrimSpace(filter.WorkflowID); wfID != "" {
		if wf, ok := h.workflowCatalog().Workflow(wfID); ok && !wf.Generic && !wf.Shared && !h.requireProjectReader(c, wf.ProjectID) {
			return
		}
	}
	snap := h.analyticsReader.Analytics(filter)
	if len(snap.DataErrors) > 0 {
		c.JSON(503, gin.H{"error": snap.DataErrors[0]})
		return
	}
	c.JSON(200, snap)
}

type workflowMetricsCatalog interface {
	WorkflowsContext(context.Context) ([]domain.WorkflowDefinition, error)
}

func (h *runsHandlers) workflowMetrics(c *gin.Context) {
	projectID := strings.TrimSpace(c.Query("projectId"))
	if projectID != "" && !h.requireProjectReader(c, projectID) {
		return
	}
	allowedProjects, restricted := h.visibleProjectIDSet(c.Request)
	filter := domain.AnalyticsFilter{ProjectID: projectID}
	if restricted && projectID == "" {
		// Shared workflows may include runs from projects outside the reader's scope.
		filter.ProjectIDs = make([]string, 0, len(allowedProjects))
		for id, allowed := range allowedProjects {
			if allowed {
				filter.ProjectIDs = append(filter.ProjectIDs, id)
			}
		}
	}
	var metrics []domain.WorkflowMetrics
	var err error
	var lookup func(string) (domain.WorkflowDefinition, bool)
	if reader, ok := h.runHTTPStorage().(runstore.FixedWorkflowMetricsReader); ok {
		catalog, ok := h.workflowCatalog().(workflowMetricsCatalog)
		if !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "workflow metrics are unavailable"})
			return
		}
		defs, loadErr := catalog.WorkflowsContext(c.Request.Context())
		if loadErr != nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "workflow metrics are unavailable"})
			return
		}
		byID := make(map[string]domain.WorkflowDefinition, len(defs))
		for _, def := range defs {
			byID[def.ID] = def
		}
		lookup = func(id string) (domain.WorkflowDefinition, bool) { wf, ok := byID[id]; return wf, ok }
		projects := filter.ProjectIDs
		if projectID != "" {
			projects = []string{projectID}
		}
		metrics, err = reader.FixedWorkflowMetrics(c.Request.Context(), projects, defs)
	} else if reader, ok := h.runHTTPStorage().(runstore.WorkflowMetricsReader); ok {
		metrics, err = reader.WorkflowMetricsForFilter(filter)
		if restricted {
			lookup = h.workflowCatalog().Workflow
		}
	} else {
		err = errors.New("workflow metrics are unavailable")
	}
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "workflow metrics are unavailable"})
		return
	}
	if restricted {
		visible := make([]domain.WorkflowMetrics, 0, len(metrics))
		for _, m := range metrics {
			if wf, ok := lookup(m.WorkflowID); ok && !h.workflowVisible(wf, allowedProjects, true) {
				continue
			}
			visible = append(visible, m)
		}
		metrics = visible
	}
	c.JSON(200, metrics)
}

func (h *runsHandlers) runs(c *gin.Context) {
	r := c.Request
	if r.Method == http.MethodGet {
		if h.fixedExecution {
			h.fixedRunList(c)
			return
		}
		filter := domain.AnalyticsFilter{ProjectID: c.Query("projectId")}
		if c.Query("responsible") == "me" {
			user, ok := h.requestUser(r, true)
			if !ok {
				c.JSON(401, gin.H{"error": "请先登录"})
				return
			}
			filter.UserID = fmt.Sprint(user.ID)
		}
		summaries, ok := h.runHTTPStorage().(runstore.RunSummaryReader)
		if !ok {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "run summaries are unavailable"})
			return
		}
		runs, err := summaries.RunSummariesFor(filter, "")
		if err != nil {
			respond(c, err)
			return
		}
		user, authenticated := h.requestUser(r, true)
		allowedProjects, restricted := h.visibleProjectIDSet(r)
		var issueProjects map[string]string
		if restricted {
			var issueIDs []string
			seen := make(map[string]bool)
			for _, run := range runs {
				id := run.ExecutionContext.IssueID
				if id != "" && !seen[id] && !run.IsPersonalWorkspace() && domain.RunProjectID(run, "") == "" {
					seen[id] = true
					issueIDs = append(issueIDs, id)
				}
			}
			if len(issueIDs) > 0 {
				issueProjects, err = h.issueStorage().IssueProjectIDs(issueIDs)
				if err != nil {
					c.JSON(http.StatusServiceUnavailable, gin.H{"error": "run project scopes are unavailable"})
					return
				}
			}
		}
		visible := make([]domain.Run, 0, len(runs))
		for _, run := range runs {
			if run.IsPersonalWorkspace() {
				if !authenticated || user.ID <= 0 || user.ID != run.ExecutionContext.ResponsibleUserID {
					continue
				}
			} else if restricted {
				projectID := domain.RunProjectID(run, issueProjects[run.ExecutionContext.IssueID])
				if projectID == "" {
					if !authenticated || user.ID <= 0 || run.ExecutionContext.ResponsibleUserID != user.ID {
						continue
					}
				} else if !allowedProjects[projectID] {
					continue
				}
			}
			visible = append(visible, run)
		}
		c.JSON(200, runSummaries(visible))
		return
	}
	if r.Method == http.MethodPost {
		if h.native != nil {
			h.nativeDispatch(c)
			return
		}
		var req struct {
			WorkflowID    string                 `json:"workflowId"`
			Input         string                 `json:"input"`
			ProjectID     string                 `json:"projectId"`
			RunnerID      *string                `json:"runnerId,omitempty"`
			Assignment    string                 `json:"assignment,omitempty"`
			DispatchKey   *string                `json:"dispatchKey,omitempty"`
			KnowledgeRefs *[]domain.KnowledgeRef `json:"knowledgeRefs,omitempty"`
		}
		if !decode(c, &req) {
			return
		}
		if h.executionProjectID != "" && req.ProjectID != h.executionProjectID {
			c.JSON(http.StatusForbidden, gin.H{"error": "request is outside the authorized execution project"})
			return
		}
		timing := nativeDispatchTiming(c)
		if timing != nil {
			timing.beginStage("execution_dispatch_prepare")
		}
		auto := req.Assignment == "auto"
		if req.Assignment != "" && (!auto || req.RunnerID != nil || req.DispatchKey == nil) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "自动分配需要 dispatchKey，且不能同时指定 runnerId", "code": "dispatch_assignment_invalid"})
			return
		}
		if auto && !h.engine.ProjectAutoRunnerAvailable() {
			fixedExecutionUnavailable(c)
			return
		}
		if h.fixedExecution && (req.DispatchKey == nil || (!auto && req.RunnerID == nil) || req.KnowledgeRefs != nil) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "执行需要 dispatchKey 和指定 Runner 或自动分配，知识库引用暂不可用", "code": "fixed_dispatch_required"})
			return
		}
		if c.FullPath() == "/api/runs/dispatch" && req.DispatchKey == nil {
			c.JSON(http.StatusBadRequest, gin.H{"error": "dispatchKey is required"})
			return
		}
		req.ProjectID = strings.TrimSpace(req.ProjectID)
		var project domain.Project
		stageStart := timing.markTime()
		if req.ProjectID != "" {
			var ok bool
			project, ok = h.executionProject(req.ProjectID)
			timing.recordElapsed("execution_dispatch_project", stageStart)
			if !ok {
				respond(c, fmt.Errorf("project %q not found", req.ProjectID))
				return
			}
		}
		stageStart = timing.markTime()
		workflow, workflowFound := h.workflowCatalog().Workflow(strings.TrimSpace(req.WorkflowID))
		timing.recordElapsed("execution_dispatch_workflow", stageStart)
		if h.executionProjectID != "" && (!workflowFound || workflow.ProjectID != h.executionProjectID) {
			c.JSON(http.StatusForbidden, gin.H{"error": "workflow is outside the authorized execution project"})
			return
		}
		workflowProject := ""
		if workflowFound && !workflow.Shared && !workflow.Generic {
			workflowProject = workflow.ProjectID
		}
		scope := scheduledAssetsFrom(r.Context())
		scopedWorkflow := !h.fixedExecution && scope.Version.ID != "" && scope.ProjectID == req.ProjectID &&
			scope.Version.HasAsset("sop", strings.TrimSpace(req.WorkflowID))
		if scopedWorkflow {
			if err := h.scheduleStorage().ValidateSharedScheduleAssets(scope.Version); err != nil {
				respond(c, err)
				return
			}
			workflowProject = ""
		}
		if user, ok := h.requestUser(r, true); ok && h.isDesktopDispatchUser(user.ID) {
			if !h.desktopProjectGranted(req.ProjectID, user.ID) || (workflowProject != "" && workflowProject != req.ProjectID) {
				c.JSON(http.StatusForbidden, gin.H{"error": "desktop dispatch has no write grant for this project"})
				return
			}
		}
		stageStart = timing.markTime()
		if !h.requireRunDispatchWriter(c, req.ProjectID, workflowProject, req.RunnerID != nil) {
			return
		}
		timing.recordElapsed("execution_dispatch_writer", stageStart)
		executionContext := domain.TelemetryContext{ProjectID: req.ProjectID, ResponsibleUserID: project.OwnerID}
		if current, ok := h.requestUser(r, true); ok {
			executionContext.ResponsibleUserID = current.ID
			if req.RunnerID == nil && !auto {
				executionContext.WorkspaceRunID = dispatchConversationWorkspace(h.deps, r, current.ID, req.ProjectID)
			}
		}
		if auto {
			executionContext.ExecutionPool = domain.ExecutionPoolProjectAuto
		}
		if executionContext.ResponsibleUserID == 0 {
			c.JSON(http.StatusConflict, map[string]string{"error": "手动运行需要登录用户或已配置 Owner 的项目"})
			return
		}
		var dispatch runstore.Dispatch
		if req.DispatchKey != nil {
			runnerID := ""
			if req.RunnerID != nil {
				runnerID = strings.TrimSpace(*req.RunnerID)
			}
			if req.ProjectID == "" || (!auto && runnerID == "") ||
				!runDispatchKeyPattern.MatchString(*req.DispatchKey) {
				c.JSON(http.StatusBadRequest, gin.H{"error": "projectId, a dispatch target and a valid dispatchKey are required"})
				return
			}
			req.WorkflowID = strings.TrimSpace(req.WorkflowID)
			fingerprint, err := dispatchFingerprint(executionContext.ResponsibleUserID, req.WorkflowID, req.Input, runnerID, req.KnowledgeRefs)
			if err != nil {
				respond(c, err)
				return
			}
			dispatch = runstore.Dispatch{ProjectID: req.ProjectID, DispatchKey: *req.DispatchKey, Fingerprint: fingerprint}
			stageStart = timing.markTime()
			var existing domain.Run
			if preflight, ok := h.dispatches.(interface {
				ReplayBeforeDispatch(context.Context, runstore.Dispatch) (domain.Run, error)
			}); ok {
				existing, err = preflight.ReplayBeforeDispatch(r.Context(), dispatch)
			} else {
				existing, err = h.dispatches.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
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
		}
		if req.RunnerID != nil {
			id := strings.TrimSpace(*req.RunnerID)
			team := h.runnerTeamAccess()
			stageStart = timing.markTime()
			var runner domain.Runner
			var allowed bool
			if targets, ok := team.(runnerstore.DispatchTargetReader); h.fixedExecution && ok {
				runner, allowed = targets.RunnerForDispatch(r.Context(), id, req.ProjectID, executionContext.ResponsibleUserID)
			} else {
				var found bool
				runner, found = team.Runner(id)
				allowed = req.ProjectID != "" && id != "" && found && team.CanUseRunner(runner, req.ProjectID, executionContext.ResponsibleUserID)
			}
			timing.recordElapsed("execution_dispatch_target", stageStart)
			if !allowed {
				c.JSON(http.StatusForbidden, gin.H{"error": "项目无权使用指定的执行机器", "code": "runner_denied"})
				return
			}
			if runner.Status != domain.RunnerStatusOnline {
				c.JSON(http.StatusConflict, gin.H{"error": "指定的执行机器未在线", "code": "runner_offline"})
				return
			}
			executionContext.ExecutionRunnerID = runner.ID
			executionContext.ExecutionPinned = true
			executionContext.WorkspaceRunID = ""
		}
		var runKnowledgeRefs *[]domain.KnowledgeRef
		if req.KnowledgeRefs != nil {
			if err := h.validateUserKnowledgeRefs(executionContext.ResponsibleUserID, *req.KnowledgeRefs); err != nil {
				c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
				return
			}
			copied := make([]domain.KnowledgeRef, len(*req.KnowledgeRefs))
			copy(copied, *req.KnowledgeRefs)
			runKnowledgeRefs = &copied
		}
		var repositories []domain.RepositoryContext
		if workflowFound && (h.fixedExecution || workflow.Generic) && strings.TrimSpace(project.DefaultRepositoryID) != "" {
			repoDef, found, lookupErr := h.repositoryStorage().DefaultRepository(r.Context(), req.ProjectID)
			if lookupErr != nil {
				respond(c, lookupErr)
				return
			}
			if !found {
				c.JSON(http.StatusConflict, map[string]string{"error": "项目默认代码仓库无效，请重新绑定", "code": "repository_required"})
				return
			}
			if h.fixedExecution {
				// The engine validates the selection and freezes repository
				// metadata from the same project catalog before admission.
				repositories = []domain.RepositoryContext{{RepositoryID: repoDef.ID}}
			} else {
				repositories = []domain.RepositoryContext{repositoryRunContext(repoDef)}
			}
		}
		executionContext.KnowledgeRefs = runKnowledgeRefs
		if scopedWorkflow {
			executionContext.SharedScheduleID, executionContext.SharedScheduleVersion = scope.Version.ID, scope.Version.Version
		}
		var v domain.Run
		var err error
		if dispatch.DispatchKey != "" {
			ctx := r.Context()
			if timing != nil {
				timing.finishStage()
				timing.beginStage("execution_dispatch_engine")
				ctx = runstore.WithDispatchTiming(ctx, func(stage string, elapsed time.Duration) {
					timing.addStage("execution_dispatch_"+stage, elapsed)
				})
				if c.GetHeader(executionDispatchTimingHeader) == "1" {
					ctx = runstore.WithDispatchTimingDetails(ctx)
				}
			}
			if workflowFound && workflow.ID == req.WorkflowID {
				v, err = h.engine.StartDispatchedRunWithWorkflow(ctx, workflow, req.Input, repositories, executionContext, dispatch)
			} else {
				v, err = h.engine.StartDispatchedRun(ctx, req.WorkflowID, req.Input, repositories, executionContext, dispatch)
			}
			if timing != nil {
				timing.finishStage()
			}
		} else {
			v, err = h.engine.StartWithRepositories(r.Context(), req.WorkflowID, req.Input, repositories, executionContext)
		}
		if err != nil {
			if errors.Is(err, engine.ErrFixedRunnerFeatureUnavailable) {
				fixedExecutionUnavailable(c)
				return
			}
			if errors.Is(err, runstore.ErrRunDispatchRequired) {
				c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "fixed_dispatch_required"})
				return
			}
			if errors.Is(err, runstore.ErrRunDispatchConflict) || errors.Is(err, runstore.ErrRunDispatchDeleted) ||
				errors.Is(err, runstore.ErrRunDispatchSealed) || errors.Is(err, runstore.ErrRunIDAlreadyDispatched) ||
				errors.Is(err, runstore.ErrRunDispatchForbidden) || errors.Is(err, runstore.ErrRunTargetDenied) || errors.Is(err, runstore.ErrRunTargetUnavailable) {
				respondDispatchRun(c, err)
				return
			}
			if errors.Is(err, runstore.ErrWorkspaceInUse) {
				respond(c, HTTPError{http.StatusConflict, err.Error()})
				return
			}
			respond(c, err)
			return
		}
		c.JSON(201, publicRun(v, false))
		return
	}
}

func (h *runsHandlers) fixedRunList(c *gin.Context) {
	var projects []string
	if project := strings.TrimSpace(c.Query("projectId")); project != "" {
		if !h.requireRunProjectAccess(c, project, false) {
			return
		}
		projects = []string{project}
	} else if allowed, restricted := h.visibleProjectIDSet(c.Request); restricted {
		projects = make([]string, 0, len(allowed))
		for id := range allowed {
			projects = append(projects, id)
		}
	}
	var responsibleID int64
	if c.Query("responsible") == "me" {
		if user, ok := h.requestUser(c.Request, true); ok {
			responsibleID = user.ID
		}
	}
	if h.fixedHeaderLister == nil {
		fixedExecutionUnavailable(c)
		return
	}
	runs, err := h.fixedHeaderLister.ListExecutionRunHeaders(c.Request.Context(), projects, responsibleID)
	if err != nil {
		respond(c, err)
		return
	}
	c.JSON(http.StatusOK, runSummaries(runs))
}

func (h *runsHandlers) run(c *gin.Context) {
	id := c.Param("id")
	if h.native != nil && c.FullPath() == "/api/runs/:id/approve" {
		h.nativeApprove(c)
		return
	}
	switch c.FullPath() {
	case "/api/runs/:id/approve", "/api/runs/:id/reject", "/api/runs/:id/retry", "/api/runs/:id/decline-retry", "/api/runs/:id/pause", "/api/runs/:id/resume", "/api/runs/:id/refresh-sop", "/api/runs/:id/pass":
		if h.rejectNonSOPControl(c, id) {
			return
		}
	}
	switch c.FullPath() {
	case "/api/runs/:id":
		if c.Request.Method == http.MethodGet {
			reader := h.runDetailsReader()
			var v domain.Run
			var found bool
			if selected, ok := reader.(runstore.ContextRunDetailsReader); ok {
				var err error
				v, found, err = selected.RunViewContext(c.Request.Context(), id)
				if err != nil {
					c.JSON(http.StatusServiceUnavailable, gin.H{"error": "运行详情暂不可用", "code": "run_detail_unavailable"})
					return
				}
			} else {
				v, found = reader.RunView(id)
			}
			if !found {
				c.JSON(404, map[string]string{"error": "run not found"})
				return
			}
			c.JSON(200, publicRun(v, false))
			return
		}
		if err := h.engine.DeleteRun(id); err != nil {
			respond(c, err)
			return
		}
		c.JSON(200, map[string]string{"status": "deleted"})
	case "/api/runs/:id/telemetry":
		if !h.timelineStorage().RunExists(id) {
			c.JSON(404, map[string]string{"error": "run not found"})
			return
		}
		nodeID := strings.TrimSpace(c.Query("nodeId"))
		adapter := strings.TrimSpace(c.Query("adapter"))
		page, err := h.timelineStorage().QueryRunTelemetry(id, nodeID, adapter, parseQueryInt64(c.Request, "after"), parseQueryInt64(c.Request, "before"), c.Request.URL.Query().Has("after"), c.Request.URL.Query().Has("before"), parsePageLimit(c.Request))
		if err != nil {
			respond(c, err)
			return
		}
		events := make([]domain.TelemetryEvent, 0, len(page.Events))
		for _, event := range page.Events {
			safe := slimTelemetryEvent(event)
			if c.Query("expanded") == "true" {
				safe = expandedTelemetryEvent(event)
			}
			events = append(events, safe)
		}
		c.JSON(200, map[string]any{"runId": id, "sequence": page.Sequence, "events": events, "nextAfter": page.NextAfter, "nextBefore": page.NextBefore, "hasMore": page.HasMore})
	case "/api/runs/:id/logs":
		if !h.timelineStorage().RunExists(id) {
			c.JSON(404, map[string]string{"error": "run not found"})
			return
		}
		nodeID := strings.TrimSpace(c.Query("nodeId"))
		page, err := h.timelineStorage().QueryRunLogs(id, nodeID, parseQueryInt64(c.Request, "after"), parseQueryInt64(c.Request, "before"), c.Request.URL.Query().Has("after"), c.Request.URL.Query().Has("before"), parsePageLimit(c.Request))
		if err != nil {
			respond(c, err)
			return
		}
		logs := make([]domain.LogRecord, 0, len(page.Logs))
		for _, rec := range page.Logs {
			logs = append(logs, slimLogRecord(rec))
		}
		c.JSON(200, map[string]any{"runId": id, "sequence": page.Sequence, "logs": logs, "nextAfter": page.NextAfter, "nextBefore": page.NextBefore, "hasMore": page.HasMore})
	case "/api/runs/:id/logs.txt":
		if !h.timelineStorage().RunExists(id) {
			c.JSON(404, map[string]string{"error": "run not found"})
			return
		}
		nodeID := strings.TrimSpace(c.Query("nodeId"))
		recs, err := h.timelineStorage().DumpRunLogs(id, nodeID)
		if err != nil {
			respond(c, err)
			return
		}
		c.Header("Content-Type", "text/plain; charset=utf-8")
		c.Header("Content-Disposition", `attachment; filename="`+id+`-worker-logs.txt"`)
		c.Status(http.StatusOK)
		fmt.Fprintf(c.Writer, "# Mantis worker logs\n# run=%s\n# nodes=%s\n# count=%d\n\n", id, logDumpNodeLabel(nodeID), len(recs))
		for _, rec := range recs {
			stamp := rec.Timestamp.Local().Format("15:04:05")
			node := rec.Context.NodeID
			if node == "" {
				node = "run"
			}
			fmt.Fprintf(c.Writer, "%s\t%s\t%s\n%s\n\n", stamp, node, rec.Stream, rec.Body)
		}
	case "/api/runs/:id/signals":
		var envelope domain.WorkerEnvelope
		if !decode(c, &envelope) {
			return
		}
		if err := h.engine.IngestWorkerEnvelope(id, envelope); err != nil {
			respond(c, err)
			return
		}
		c.JSON(202, map[string]bool{"accepted": true})
	case "/api/runs/:id/artifacts/:name":
		artifact, body, err := h.artifactStorage().OpenArtifactContent(c.Request.Context(), id, c.Param("name"))
		if err != nil {
			c.JSON(404, map[string]string{"error": "artifact not found"})
			return
		}
		defer body.Close()
		mediaType := artifact.MediaType
		if strings.HasPrefix(mediaType, "text/") {
			mediaType += "; charset=utf-8"
		}
		c.Header("Content-Disposition", fmt.Sprintf("inline; filename=%q", artifactFileName(artifact)))
		if h.fixedExecution {
			// Runner-generated HTML and SVG must not inherit the workbench's origin.
			c.Header("Content-Security-Policy", "sandbox; default-src 'none'")
		}
		if artifact.SHA256 != "" {
			c.Header("ETag", `"`+artifact.SHA256+`"`)
		}
		if mediaType != "" {
			c.Header("Content-Type", mediaType)
		}
		// Keep byte ranges and the full length exact, including on an
		// interrupted response after access is revoked.
		c.Writer.Header().Del("Content-Encoding")
		c.Header("Cache-Control", "private, no-store, no-transform")
		reader := authorizedArtifactReader{ReadSeeker: body, allowed: h.runTransferAccess(c.Request, id)}
		http.ServeContent(c.Writer, c.Request, artifactFileName(artifact), time.Time{}, reader)
	case "/api/runs/:id/approve":
		var req domain.HumanDecision
		if decode(c, &req) {
			if rejectBlockedIssueRun(h.deps, c, id) {
				return
			}
			var userID int64
			var login string
			if user, authenticated := h.requestUser(c.Request, true); authenticated && user != nil {
				userID, login = user.ID, user.LoginName
			}
			respond(c, h.engine.ApproveAs(id, req.NodeID, req.Context, userID, login, decisionExpectation(req.NodeID, req.Expected)...))
		}
	case "/api/runs/:id/reject":
		var req domain.RejectRequest
		if decode(c, &req) {
			if rejectBlockedIssueRun(h.deps, c, id) {
				return
			}
			respond(c, h.engine.Reject(id, req, decisionExpectation(req.NodeID, req.Expected)...))
		}
	case "/api/runs/:id/retry":
		var req domain.HumanDecision
		if decode(c, &req) {
			if rejectBlockedIssueRun(h.deps, c, id) {
				return
			}
			if h.prepareRunActivationWorkspace(c, id) {
				return
			}
			respond(c, h.engine.RetryContext(c.Request.Context(), id, req.NodeID, req.Reason, req.Context, decisionExpectation(req.NodeID, req.Expected)...))
		}
	case "/api/runs/:id/decline-retry":
		var req struct {
			NodeID string `json:"nodeId"`
		}
		if decode(c, &req) {
			respond(c, h.engine.DeclineRetry(id, req.NodeID))
		}
	case "/api/runs/:id/cancel":
		respond(c, h.engine.Cancel(id))
	case "/api/runs/:id/pause":
		respond(c, h.engine.Pause(id))
	case "/api/runs/:id/resume":
		var req domain.HumanDecision
		if decode(c, &req) {
			if rejectBlockedIssueRun(h.deps, c, id) {
				return
			}
			if h.prepareRunActivationWorkspace(c, id) {
				return
			}
			respond(c, h.engine.ResumePausedContext(c.Request.Context(), id, req.Context))
		}
	case "/api/runs/:id/refresh-sop":
		respond(c, h.engine.RefreshRunSOP(id))
	case "/api/runs/:id/pass":
		var req domain.HumanDecision
		if decode(c, &req) {
			if rejectBlockedIssueRun(h.deps, c, id) {
				return
			}
			respond(c, h.engine.Pass(id, req.NodeID, req.Context))
		}
	default:
		c.Status(http.StatusNotFound)
	}
}

// artifactFileName names a downloaded deliverable after the file it came from,
// so a binary artifact keeps its extension instead of becoming a .txt file.
func artifactFileName(artifact domain.Artifact) string {
	if base := path.Base(artifact.Path); path.Ext(base) != "" && base != "." && base != "/" {
		return base
	}
	return artifact.Name + artifactExtension(artifact.MediaType)
}

func artifactExtension(mediaType string) string {
	if mediaType == "text/markdown" {
		return ".md"
	}
	if mediaType == "application/json" {
		return ".json"
	}
	return ".txt"
}

func runSummaries(runs []domain.Run) []domain.Run {
	for i := range runs {
		runs[i] = publicRun(runs[i], true)
	}
	return runs
}

func publicRun(run domain.Run, summary bool) domain.Run {
	run.NativeAgentRoles = nil
	if run.ArtifactCount == 0 {
		run.ArtifactCount = len(run.Artifacts)
	}
	if run.Timing == nil {
		timing := domain.ComputeRunTiming(run, run.Events, time.Now().UTC())
		run.Timing = &timing
	}
	if summary {
		run.Artifacts = nil
	}
	run.Artifacts = append([]domain.Artifact(nil), run.Artifacts...)
	for i := range run.Artifacts {
		run.Artifacts[i].Content = ""
	}
	// Runs keep the stored clone URL so a repository saved with credentials
	// before they were rejected still clones; readers never see them.
	run.Repository = domain.PublicRepositoryContext(run.Repository)
	run.Repositories = append([]domain.RepositoryContext(nil), run.Repositories...)
	for i := range run.Repositories {
		run.Repositories[i] = domain.PublicRepositoryContext(run.Repositories[i])
	}
	run.Input = gitwork.Redact(run.Input)
	newNodes := make(map[string]*domain.NodeRun, len(run.Nodes))
	for k, n := range run.Nodes {
		if n == nil {
			newNodes[k] = nil
			continue
		}
		cp := *n
		if cp.Approval != nil && (summary || cp.Status != "succeeded" ||
			cp.Approval.Attempt != cp.Attempt || cp.Approval.ReworkCount != cp.ReworkCount) {
			cp.Approval = nil
		}
		if summary {
			cp.Output = ""
			cp.Error = clipRunText(cp.Error, 160)
			cp.Feedback = ""
			cp.Activity = ""
		} else {
			cp.Output = clipRunText(cp.Output, 2500)
			cp.Error = clipRunText(cp.Error, 1200)
			cp.Feedback = clipRunText(cp.Feedback, 800)
			cp.Activity = clipRunText(cp.Activity, 300)
		}
		newNodes[k] = &cp
	}
	run.Nodes = newNodes
	if summary {
		run.Telemetry = nil
		run.Events = nil
		run.Logs = nil
		run.WorkflowSnapshot = domain.WorkflowDefinition{ID: run.WorkflowSnapshot.ID, Name: run.WorkflowSnapshot.Name, CollaborationMode: run.WorkflowSnapshot.CollaborationMode}
		run.Input = clipRunText(run.Input, 500)
		return run
	}
	run.WorkflowSnapshot = slimWorkflowSnapshot(run.WorkflowSnapshot)
	run.Telemetry = nil
	run.Logs = nil
	if len(run.Events) > 80 {
		run.Events = append([]domain.RunEvent(nil), run.Events[len(run.Events)-80:]...)
	}
	return run
}

// publicLiveRun keeps finished-node output, artifact metadata and admission
// decisions in SSE. Logs and telemetry arrive as deltas.
func publicLiveRun(run domain.Run) domain.Run {
	// A published snapshot can include the full event history. Read admission
	// events from it before the detail view's history cap is applied.
	events := run.Events
	run = publicRun(run, false)
	if run.WorkflowSnapshot.CollaborationMode != "group" {
		run.Events = nil
		for _, event := range events {
			if event.Type == domain.RunEventSandboxSelected {
				run.Events = []domain.RunEvent{event}
				break
			}
		}
		if run.FailedBeforeAutoAssignment() {
			for i := len(events) - 1; i >= 0; i-- {
				if events[i].Type == domain.RunEventFailed {
					run.Events = append(run.Events, events[i])
					break
				}
			}
		}
	}
	run.Input = clipRunText(run.Input, 500)
	return run
}

func parseQueryInt64(r *http.Request, key string) int64 {
	n, _ := strconv.ParseInt(r.URL.Query().Get(key), 10, 64)
	return n
}

func parsePageLimit(r *http.Request) int {
	n, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	return n
}

func slimWorkflowSnapshot(wf domain.WorkflowDefinition) domain.WorkflowDefinition {
	nodes := make([]domain.WorkflowNode, len(wf.Nodes))
	for i, n := range wf.Nodes {
		n.Script = ""
		n.Command = ""
		nodes[i] = n
	}
	wf.Nodes = nodes
	if wf.SOPCheckpoint != nil {
		cp := *wf.SOPCheckpoint
		cp.Workflow = slimWorkflowSnapshot(cp.Workflow)
		cp.Nodes = nil
		wf.SOPCheckpoint = &cp
	}
	for i := range wf.GroupHistory {
		wf.GroupHistory[i].Node.Script = ""
		wf.GroupHistory[i].Node.Command = ""
		wf.GroupHistory[i].State.Output = clipRunText(wf.GroupHistory[i].State.Output, 2500)
	}
	wf.Description = clipRunText(wf.Description, 200)
	return wf
}

func expandedTelemetryEvent(event domain.TelemetryEvent) domain.TelemetryEvent {
	safe := slimTelemetryEvent(event)
	safe.Message = clipRunText(event.Message, 64<<10)
	// The conversation needs the normalized tool identity, not arbitrary raw
	// provider attributes. Preserve only the published file's public metadata.
	safe.Tool = event.Tool
	if event.Category == "artifact" && event.Name == "artifact.published" {
		safe.Attributes = map[string]any{}
		for _, key := range []string{"artifactId", "path", "mediaType", "size"} {
			if value, ok := event.Attributes[key]; ok {
				safe.Attributes[key] = value
			}
		}
	}
	return safe
}

func slimTelemetryEvent(e domain.TelemetryEvent) domain.TelemetryEvent {
	e.Message = clipRunText(e.Message, 800)
	if observability.MatchAdapter(e, "hooks") {
		safe := map[string]any{}
		for _, key := range []string{"hook", "hookId", "hookName", "tool", "executionPhase", "matcher", "language", "durationMs", "exitCode", "stdout", "stderr"} {
			if value, ok := e.Attributes[key]; ok {
				safe[key] = value
			}
		}
		e.Attributes = safe
		e.Source = domain.TelemetrySource{Layer: e.Source.Layer, Adapter: e.Source.Adapter, Provider: e.Source.Provider, Protocol: e.Source.Protocol}
	} else if e.Name == "knowledge.call" {
		safe := map[string]any{}
		for _, key := range []string{"knowledgeReadId", "attempt", "query", "targets", "hits", "origin"} {
			if value, ok := e.Attributes[key]; ok {
				safe[key] = value
			}
		}
		e.Attributes = safe
		e.Source = domain.TelemetrySource{Adapter: e.Source.Adapter, Protocol: e.Source.Protocol}
	} else {
		e.Attributes = nil
		e.Source = domain.TelemetrySource{Adapter: e.Source.Adapter, Protocol: e.Source.Protocol}
	}
	e.Metrics = nil
	e.Tool = nil
	e.ModelOperation = nil
	e.SpecVersion = ""
	e.Context = domain.TelemetryContext{NodeID: e.Context.NodeID, RunID: e.Context.RunID, Attempt: e.Context.Attempt}
	return e
}

func slimLogRecord(l domain.LogRecord) domain.LogRecord {
	l.Body = clipRunText(l.Body, 2000)
	l.SpecVersion = ""
	return l
}

func logDumpNodeLabel(nodeID string) string {
	if strings.TrimSpace(nodeID) == "" {
		return "all"
	}
	return nodeID
}

func clipRunText(value string, n int) string {
	if n <= 0 {
		return ""
	}
	runes := []rune(value)
	if len(runes) <= n {
		return value
	}
	clipped := string(runes[:n])
	if openIdx := strings.LastIndex(clipped, "[[knowledge:"); openIdx >= 0 {
		if !strings.Contains(clipped[openIdx:], "]]") {
			clipped = strings.TrimRight(clipped[:openIdx], " \t")
		}
	}
	return clipped + "…"
}

func decisionExpectation(nodeID string, expected *domain.NodeDecisionExpectation) []engine.NodeExpectation {
	if expected == nil {
		return nil
	}
	return []engine.NodeExpectation{{NodeID: nodeID, Status: expected.Status, Attempt: expected.Attempt, ReworkCount: expected.ReworkCount}}
}
