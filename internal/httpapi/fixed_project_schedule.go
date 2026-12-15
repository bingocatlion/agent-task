// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/schedulestore"

	"github.com/gin-gonic/gin"
)

type fixedProjectScheduleHandlers struct {
	*deps
	store schedulestore.ProjectSchedules
}

func registerFixedProjectScheduleRoutes(g *gin.Engine, d *deps, store schedulestore.ProjectSchedules) {
	h := fixedProjectScheduleHandlers{deps: d, store: store}
	g.GET("/api/projects/:id/schedule-jobs", h.list)
	g.PUT("/api/projects/:id/schedule-jobs/:scheduleId", h.save)
	g.GET("/api/projects/:id/schedule-jobs/:scheduleId/occurrences", h.history)
}

func (h fixedProjectScheduleHandlers) list(c *gin.Context) {
	projectID := c.Param("id")
	if !h.requireProjectReader(c, projectID) {
		return
	}
	items, err := h.store.ListProjectSchedules(c.Request.Context(), projectID)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusOK, items)
}

func (h fixedProjectScheduleHandlers) save(c *gin.Context) {
	projectID := c.Param("id")
	if !h.requireProjectWriter(c, projectID) {
		return
	}
	actor, found := h.requestUser(c.Request, true)
	if !found || actor == nil || actor.ID <= 0 || actor.IsGuest {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	var request struct {
		Name       string `json:"name"`
		WorkflowID string `json:"workflowId"`
		RunnerID   string `json:"runnerId"`
		Cron       string `json:"cron"`
		Enabled    *bool  `json:"enabled"`
		Version    *int64 `json:"version"`
	}
	body := json.NewDecoder(c.Request.Body)
	body.DisallowUnknownFields()
	if err := body.Decode(&request); err != nil || request.Version == nil || request.Enabled == nil || body.Decode(new(any)) != io.EOF {
		c.JSON(http.StatusBadRequest, gin.H{"error": "无效的项目定时任务配置"})
		return
	}
	saved, err := h.store.SaveProjectSchedule(c.Request.Context(), schedulestore.ProjectSchedule{
		ID: c.Param("scheduleId"), ProjectID: projectID, ActorID: actor.ID, Name: request.Name, WorkflowID: request.WorkflowID,
		RunnerID: request.RunnerID, Cron: request.Cron, Enabled: *request.Enabled, Version: *request.Version,
	})
	if errors.Is(err, schedulestore.ErrJobChanged) {
		c.JSON(http.StatusConflict, gin.H{"code": "project_schedule_changed", "error": err.Error()})
		return
	}
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusOK, saved)
}

func (h fixedProjectScheduleHandlers) history(c *gin.Context) {
	projectID := c.Param("id")
	if !h.requireProjectReader(c, projectID) {
		return
	}
	items, err := h.store.ListProjectScheduleOccurrences(c.Request.Context(),
		schedulestore.ProjectScheduleKey{ProjectID: projectID, ScheduleID: c.Param("scheduleId")})
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusOK, items)
}

// RunFixedProjectSchedules is started only by an executing MongoDB role.
func RunFixedProjectSchedules(ctx context.Context, e *engine.Engine, storage ExecutionHTTPStorage) {
	if storage.ProjectSchedules == nil {
		return
	}
	d := &deps{fixedExecution: true, engine: e}
	storage.configure(d)
	service := fixedProjectScheduleHandlers{deps: d, store: storage.ProjectSchedules}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for ctx.Err() == nil {
		service.runOccurrence(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (h fixedProjectScheduleHandlers) runOccurrence(ctx context.Context) {
	occurrence, found, err := h.store.ClaimProjectScheduleOccurrence(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("project schedule could not claim due work")
		}
		return
	}
	if !found {
		return
	}
	err = h.dispatchOccurrence(ctx, occurrence)
	if err == nil || ctx.Err() != nil || errors.Is(err, schedulestore.ErrProjectScheduleLeaseLost) {
		return
	}
	reason := fixedCalendarFailureReason(err)
	var rejected HTTPError
	problem, applicationError := apperr.As(err)
	switch {
	case errors.Is(err, runstore.ErrRunTargetUnavailable):
		reason = "runner_unavailable"
	case errors.As(err, &rejected) && rejected.Status == http.StatusBadRequest, applicationError && problem.Kind == apperr.NotFound:
		reason = "intent_changed"
	}
	if reason != "" {
		if err := h.store.FailProjectScheduleOccurrence(ctx, occurrence.Lease(), reason); err != nil &&
			!errors.Is(err, schedulestore.ErrProjectScheduleLeaseLost) && ctx.Err() == nil {
			log.Printf("project schedule could not record occurrence outcome")
		}
	}
}

func (h fixedProjectScheduleHandlers) dispatchOccurrence(ctx context.Context, job schedulestore.ProjectOccurrence) error {
	key := job.ID.Schedule
	source, ok := h.issueStorage().(issuestore.DispatchSource)
	if !ok {
		return engine.ErrFixedRunnerFeatureUnavailable
	}
	issue, digest, err := source.IssueDispatchSource(ctx, job.IssueID, key.ProjectID)
	if err != nil {
		return err
	}
	if issue.LatestTaskID != "" {
		return issuestore.ErrDispatchAlreadyStarted
	}
	if !issuestore.EligibleCalendarIssue(issue) {
		return issuestore.ErrDispatchBlocked
	}
	if digest != job.SourceDigest {
		return issuestore.ErrDispatchSourceChanged
	}
	project, found := h.executionProject(key.ProjectID)
	if !found || project.ArchivedAt != nil {
		return runstore.ErrRunDispatchForbidden
	}
	wf, found := h.workflowCatalog().Workflow(job.WorkflowID)
	if !found || wf.ProjectID != key.ProjectID || wf.Status != "published" || wf.Generic ||
		wf.Version != job.FlowVersion || wf.Revision != job.FlowRevision {
		return issuestore.ErrDispatchSourceChanged
	}
	principal := issuestore.DispatchPrincipal(issue, job.WorkflowID, project.OwnerID)
	if principal <= 0 {
		return runstore.ErrRunDispatchForbidden
	}
	repos, input, err := h.fixedIssueDispatchInput(ctx, issue, project, job.WorkflowID)
	if err != nil {
		return err
	}
	target := domain.TelemetryContext{ResponsibleUserID: principal, IssueNumber: issue.Number, ExecutionRunnerID: job.RunnerID,
		ExecutionPinned: true, ExecutionMode: domain.ExecutionModeRunner}
	lease := job.Lease()
	command := issuestore.DispatchCommand{DispatchIntent: issuestore.DispatchIntent{IssueID: issue.ID, ProjectID: key.ProjectID,
		ActorID: job.ActorID, Key: job.DispatchKey, Fingerprint: job.Fingerprint, Mode: "scheduled"},
		SourceDigest: job.SourceDigest, TriggerOrigin: "timer", ScheduleJobID: key.ScheduleID, ProjectSchedule: &lease}
	_, err = h.engine.StartIssueDispatchedRun(ctx, job.WorkflowID, input, repos, target, command)
	return err
}
