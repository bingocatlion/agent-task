// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"context"
	"errors"
	"log"
	"net/http"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/cronexpr"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

func registerFixedIssueCalendarRoutes(g *gin.Engine, d *deps) {
	g.GET("/api/projects/:id/issue-schedules", d.listFixedIssueSchedules)
	g.PUT("/api/projects/:id/issue-schedules/:scheduleId", d.saveFixedIssueSchedule)
	g.GET("/api/projects/:id/issue-schedules/:scheduleId/occurrences", d.listFixedIssueOccurrences)
}

func (d deps) listFixedIssueSchedules(c *gin.Context) {
	project := c.Param("id")
	if !d.requireProjectReader(c, project) {
		return
	}
	items, err := d.issueCalendar.ListIssueSchedules(c.Request.Context(), project)
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusOK, items)
}

func (d deps) listFixedIssueOccurrences(c *gin.Context) {
	project := c.Param("id")
	if !d.requireProjectReader(c, project) {
		return
	}
	items, err := d.issueCalendar.ListIssueOccurrences(c.Request.Context(), project, c.Param("scheduleId"))
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusOK, items)
}

func (d deps) saveFixedIssueSchedule(c *gin.Context) {
	projectID := c.Param("id")
	if !d.requireProjectWriter(c, projectID) {
		return
	}
	actor, ok := d.requestUser(c.Request, true)
	if !ok || actor == nil || actor.IsGuest || actor.ID <= 0 {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录"})
		return
	}
	var request struct {
		IssueID    string `json:"issueId"`
		WorkflowID string `json:"workflowId"`
		RunnerID   string `json:"runnerId"`
		Cron       string `json:"cron"`
		Enabled    bool   `json:"enabled"`
		Version    int64  `json:"version"`
	}
	if !decode(c, &request) {
		return
	}
	if _, err := cronexpr.Next(request.Cron, time.Now()); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
		return
	}
	if request.IssueID == "" || request.WorkflowID == "" || request.RunnerID == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "定时需求必须指定需求、LOOP 和 Runner"})
		return
	}
	if request.Enabled {
		wf, exists := d.workflowCatalog().Workflow(request.WorkflowID)
		if !exists || wf.ProjectID != projectID || wf.Status != "published" || wf.Generic {
			c.JSON(http.StatusBadRequest, gin.H{"error": "定时需求需要当前项目已发布的 LOOP"})
			return
		}
	}
	schedule, err := d.issueCalendar.SaveIssueSchedule(c.Request.Context(), issuestore.IssueSchedule{
		ID: c.Param("scheduleId"), ProjectID: projectID, IssueID: request.IssueID, WorkflowID: request.WorkflowID,
		RunnerID: request.RunnerID, ActorID: actor.ID, Cron: request.Cron, Enabled: request.Enabled, Version: request.Version,
	})
	if errors.Is(err, issuestore.ErrCalendarChanged) {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_schedule_changed"})
		return
	}
	if errors.Is(err, scylladb.ErrIssueCalendarPublicationPending) {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": err.Error(), "code": "issue_schedule_publication_pending"})
		return
	}
	if err != nil {
		respondFixedIssueDispatch(c, err)
		return
	}
	c.JSON(http.StatusOK, schedule)
}

// RunFixedIssueCalendar feeds native Issue dispatch from persisted timer
// occurrences. Another Worker can take over without rebuilding the intent.
func RunFixedIssueCalendar(ctx context.Context, e *engine.Engine, storage ExecutionHTTPStorage) {
	d := &deps{fixedExecution: true, engine: e, runnerTeamStore: e.ConfiguredRunnerBackend()}
	storage.configure(d)
	d.runIssueCalendar(ctx)
}

// RunScyllaIssueCalendar uses the native Issue dispatcher in the Worker
// process. The API and Runner entry points remain in their own process roles.
func RunScyllaIssueCalendar(ctx context.Context, storage ExecutionHTTPStorage) {
	d := &deps{fixedExecution: true}
	storage.configure(d)
	d.runIssueCalendar(ctx)
}

func (d deps) runIssueCalendar(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		d.runFixedIssueOccurrence(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (d deps) runFixedIssueOccurrence(ctx context.Context) {
	occurrence, found, err := d.issueCalendar.ClaimIssueOccurrence(ctx)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("issue calendar could not claim due work")
		}
		return
	}
	if !found {
		return
	}
	lease := issuestore.CalendarLease{ID: occurrence.ID, Generation: occurrence.Generation}
	err = d.dispatchCalendarIssue(ctx, occurrence, lease)
	if err == nil || ctx.Err() != nil || errors.Is(err, issuestore.ErrCalendarLost) {
		return
	}
	reason := fixedCalendarFailureReason(err)
	if reason != "" {
		if err := d.issueCalendar.FailIssueOccurrence(ctx, lease, reason); err != nil &&
			!errors.Is(err, issuestore.ErrCalendarLost) && ctx.Err() == nil {
			log.Printf("issue calendar could not record occurrence outcome")
		}
	}
}

func fixedCalendarFailureReason(err error) string {
	switch {
	case errors.Is(err, issuestore.ErrDispatchAlreadyStarted):
		return "already_started"
	case errors.Is(err, issuestore.ErrIssueNotFound), errors.Is(err, issuestore.ErrIssueDeleting), errors.Is(err, issuestore.ErrIssueScopeChanged),
		errors.Is(err, issuestore.ErrDispatchBlocked):
		return "issue_ineligible"
	case errors.Is(err, runstore.ErrRunDispatchForbidden), errors.Is(err, runstore.ErrRunTargetDenied):
		return "authority_revoked"
	case errors.Is(err, issuestore.ErrDispatchSourceChanged), errors.Is(err, issuestore.ErrDispatchPrincipal),
		errors.Is(err, runstore.ErrRunDispatchConflict):
		return "intent_changed"
	case errors.Is(err, engine.ErrFixedRunnerFeatureUnavailable), errors.Is(err, runstore.ErrRunDispatchRequired), issueCalendarInputInvalid(err):
		return "unsupported_execution"
	default:
		// Keep an unresolved occurrence for retry under the next generation.
		return ""
	}
}

func issueCalendarInputInvalid(err error) bool {
	problem, ok := apperr.As(err)
	return ok && problem.Kind == apperr.Invalid
}

func (d deps) dispatchCalendarIssue(ctx context.Context, occurrence issuestore.IssueOccurrence, lease issuestore.CalendarLease) error {
	intent := occurrence.Intent
	if d.issueDispatch != nil {
		native, ok := d.issueDispatch.(interface {
			ReplayIssueOccurrence(context.Context, issuestore.CalendarLease) (issuestore.DispatchResult, error)
		})
		if !ok {
			return engine.ErrFixedRunnerFeatureUnavailable
		}
		if _, err := native.ReplayIssueOccurrence(ctx, lease); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return err
		}
	}
	source := d.issueStorage().(issuestore.DispatchSource)
	issue, digest, err := source.IssueDispatchSource(ctx, intent.IssueID, intent.ProjectID)
	if err != nil {
		return err
	}
	if issue.LatestTaskID != "" {
		return issuestore.ErrDispatchAlreadyStarted
	}
	if !issuestore.EligibleCalendarIssue(issue) {
		return issuestore.ErrDispatchBlocked
	}
	project, found := d.executionProject(intent.ProjectID)
	if !found || project.ArchivedAt != nil {
		return runstore.ErrRunDispatchForbidden
	}
	workflow, found := d.workflowCatalog().Workflow(occurrence.WorkflowID)
	if !found || workflow.ProjectID != project.ID || workflow.Status != "published" || workflow.Generic {
		return issuestore.ErrDispatchBlocked
	}
	principal := issuestore.DispatchPrincipal(issue, occurrence.WorkflowID, project.OwnerID)
	if principal <= 0 {
		return runstore.ErrRunDispatchForbidden
	}
	if _, err := d.issueCalendar.PrepareIssueOccurrence(ctx, lease, digest, principal, workflow.Version, workflow.Revision); err != nil {
		return err
	}
	selected, input, err := d.fixedIssueDispatchInput(ctx, issue, project, occurrence.WorkflowID)
	if err != nil {
		return err
	}
	target := domain.TelemetryContext{ResponsibleUserID: principal, IssueNumber: issue.Number,
		ExecutionRunnerID: occurrence.RunnerID, ExecutionPinned: true, ExecutionMode: domain.ExecutionModeRunner}
	command := issuestore.DispatchCommand{
		DispatchIntent: intent, SourceDigest: digest, TriggerOrigin: "timer", ScheduleJobID: occurrence.ID.ScheduleID, Calendar: &lease,
	}
	if d.issueDispatch != nil {
		if workflow.AutoSelectSandbox || workflow.SandboxProfileID == "" {
			return engine.ErrFixedRunnerFeatureUnavailable
		}
		draft, err := (issuesHandlers{deps: &d}).prepareNativeIssueRun(ctx, project, workflow, intent, input, selected, target)
		if err != nil {
			var rejected HTTPError
			if errors.As(err, &rejected) || errors.Is(err, scylladb.ErrFixedNativeScriptUnsupported) {
				return errors.Join(engine.ErrFixedRunnerFeatureUnavailable, err)
			}
			return err
		}
		_, err = d.issueDispatch.CreateIssueDispatchedRun(ctx, command, draft)
		return err
	}
	_, err = d.engine.StartIssueDispatchedRun(ctx, occurrence.WorkflowID, input, selected, target, command)
	return err
}
