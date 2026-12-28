package httpapi

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

func (h issuesHandlers) issueDetail(c *gin.Context, issue domain.Issue) {
	view, err := h.issueView(c, issue)
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	storage := h.issueStorage()
	var images []issuestore.Image
	var comments []domain.IssueComment
	if scoped, ok := storage.(issuestore.ScopedContentStore); ok {
		images, comments, err = scoped.IssueContentForScope(c.Request.Context(), issue.ID, issue.ProjectID)
	} else {
		images, err = storage.IssueImages(issue.ID)
		if err == nil {
			comments = storage.Comments(issue.ID)
		}
	}
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	c.JSON(200, map[string]any{"issue": view, "comments": comments, "images": images})
}

func (h issuesHandlers) addIssueComment(c *gin.Context, issue domain.Issue) {
	var v domain.IssueComment
	if decode(c, &v) && v.Body != "" {
		v.ID = fmt.Sprintf("comment-%d", time.Now().UnixNano())
		v.IssueID = issue.ID
		if v.AuthorType == "" {
			v.AuthorType = "member"
		}
		storage := h.issueStorage()
		var err error
		if scoped, ok := storage.(issuestore.ScopedContentStore); ok {
			err = scoped.PutCommentForScope(c.Request.Context(), v, issue.ProjectID)
		} else {
			err = storage.PutComment(v)
		}
		respondIssueContent(c, err)
	}
}

func respondIssueContent(c *gin.Context, err error) {
	switch {
	case errors.Is(err, issuestore.ErrIssueNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": err.Error()})
	case errors.Is(err, issuestore.ErrIssueScopeChanged):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
	case errors.Is(err, issuestore.ErrIssueDeleting):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_deleting"})
	case errors.Is(err, issuestore.ErrIssueEditStale):
		c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "issue_edit_stale"})
	case errors.Is(err, issuestore.ErrIssueEditForbidden):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error()})
	default:
		respond(c, err)
	}
}

func (h issuesHandlers) issueRuns(c *gin.Context, issue domain.Issue) {
	runs, err := h.issueHistoryRuns(c, issue, false)
	if err == nil {
		err = h.checkIssueHistoryScope(issue)
	}
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	c.JSON(http.StatusOK, runSummaries(runs))
}

func (h issuesHandlers) issueHistoryRuns(c *gin.Context, issue domain.Issue, includeWorkflowGraphs bool) ([]domain.Run, error) {
	reader, ok := h.runHTTPStorage().(runstore.IssueHistoryReader)
	if !ok {
		return nil, HTTPError{Status: http.StatusServiceUnavailable, Message: "需求运行记录无法读取"}
	}
	return reader.IssueHistoryRuns(c.Request.Context(), issue.ID, issue.ProjectID, includeWorkflowGraphs)
}

func (h issuesHandlers) checkIssueHistoryScope(issue domain.Issue) error {
	projects, err := h.issueStorage().IssueProjectIDs([]string{issue.ID})
	if err != nil {
		return err
	}
	project, found := projects[issue.ID]
	if !found {
		return issuestore.ErrIssueNotFound
	}
	if project != issue.ProjectID {
		return issuestore.ErrIssueScopeChanged
	}
	return nil
}

// clarificationSubmission is the clarify panel's save payload: a draft
// (Ready false), a final summary (Ready true), or a write-back retry.
type clarificationSubmission struct {
	Summary   string                         `json:"summary"`
	Ready     bool                           `json:"ready"`
	History   []domain.ClarificationMessage  `json:"history"`
	Questions []domain.ClarificationQuestion `json:"questions"`
	Retry     bool                           `json:"retry"`
}

func (h issuesHandlers) submitIssueClarification(c *gin.Context, issue domain.Issue) {
	var request clarificationSubmission
	if !decode(c, &request) {
		return
	}
	saved, err := h.issueStorage().PatchIssue(issue.ID, func(current *domain.Issue) error {
		return applyClarificationForProject(current, issue.ProjectID, request)
	})
	if err == nil && request.Retry {
		saved, err = h.completeClarificationWriteBack(c.Request.Context(), saved)
	}
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	c.JSON(200, saved)
}

func applyClarificationForProject(current *domain.Issue, projectID string, request clarificationSubmission) error {
	if current.ProjectID != projectID {
		return issuestore.ErrIssueScopeChanged
	}
	submitted, err := applyClarificationSubmission(*current, request)
	if err != nil {
		return err
	}
	if submitted.Clarification.WriteBackStatus == "pending" && !issueSyncedFromTracker(submitted) {
		submitted.Clarification.WriteBackStatus = "skipped"
	}
	*current = submitted
	return nil
}

func checkPendingClarificationWriteBack(expected, current domain.Issue) error {
	if current.ProjectID != expected.ProjectID {
		return issuestore.ErrIssueScopeChanged
	}
	before, after := expected.ExternalRef, current.ExternalRef
	a, b := expected.Clarification, current.Clarification
	if before == nil || after == nil || expected.Source != current.Source || expected.RepositoryID != current.RepositoryID ||
		before.ExternalID != after.ExternalID || before.ExternalType != after.ExternalType || before.ExternalURL != after.ExternalURL ||
		b.WriteBackStatus != "pending" || a.WriteBackFingerprint != b.WriteBackFingerprint ||
		a.Summary != b.Summary || a.Status != b.Status || a.SessionID != b.SessionID {
		return issuestore.ErrIssueEditStale
	}
	return nil
}

func (d deps) completeClarificationWriteBack(ctx context.Context, issue domain.Issue) (domain.Issue, error) {
	if issue.Clarification.WriteBackStatus != "pending" {
		return issue, nil
	}
	storage := d.issueStorage()
	current, found := storage.Issue(issue.ID)
	if !found {
		return issue, issuestore.ErrIssueNotFound
	}
	if err := checkPendingClarificationWriteBack(issue, current); err != nil {
		return issue, err
	}
	var providerErr error
	switch {
	case d.sync == nil:
		providerErr = errors.New("未配置外部需求同步")
	default:
		providerErr = d.sync.WriteBackProjectClarification(ctx, projectTrackerCatalog{d}, current, clarificationComment(current, current.Clarification.Summary))
	}
	stored, err := storage.PatchIssue(issue.ID, func(latest *domain.Issue) error {
		if err := checkPendingClarificationWriteBack(current, *latest); err != nil {
			return err
		}
		if providerErr != nil {
			latest.Clarification.WriteBackStatus, latest.Clarification.WriteBackError = "failed", providerErr.Error()
		} else {
			latest.Clarification.WriteBackStatus, latest.Clarification.WriteBackError = "succeeded", ""
			latest.Clarification.WriteBackAt = time.Now().UTC()
		}
		return nil
	})
	if err != nil {
		return issue, err
	}
	return stored, nil
}

// applyClarificationSubmission updates the issue's clarification state for a
// submission: drafts only record progress, a final summary is appended to the
// description, and final/retry
// submissions mark tracker write-back pending unless this exact summary was
// already written back.
func applyClarificationSubmission(issue domain.Issue, request clarificationSubmission) (domain.Issue, error) {
	summary := strings.TrimSpace(request.Summary)
	if request.Ready && !request.Retry && summary == "" {
		return issue, HTTPError{Status: http.StatusBadRequest, Message: "clarification summary is required"}
	}
	assessment := issue.Clarification
	if !request.Retry {
		assessment.Summary = summary
		assessment.History = request.History
		assessment.Questions = request.Questions
		if request.Ready {
			assessment.Status = domain.ClarificationReady
			promoteClarifiedIssueTodo(&issue)
		} else {
			assessment.Status = "in_progress"
		}
	}
	if request.Ready || request.Retry {
		if strings.TrimSpace(assessment.Summary) == "" {
			return issue, HTTPError{Status: http.StatusBadRequest, Message: "clarification summary is required"}
		}
		fingerprint := fmt.Sprintf("%x", sha256.Sum256([]byte(assessment.Summary)))
		if assessment.WriteBackStatus != "succeeded" || assessment.WriteBackFingerprint != fingerprint {
			assessment.WriteBackStatus = "pending"
			assessment.WriteBackError = ""
			assessment.WriteBackFingerprint = fingerprint
		}
	}
	issue.Clarification = assessment
	if request.Ready || request.Retry {
		issue.Description = appendClarificationDescription(issue.Description, assessment.Summary)
	}
	return issue, nil
}

// issueSyncedFromTracker reports whether clarification can be written back
// to an external tracker ticket.
func issueSyncedFromTracker(issue domain.Issue) bool {
	return issue.ExternalRef != nil && (issue.Source == "gongfeng" || issue.Source == "tapd")
}

func (h issuesHandlers) chatClarifyIssue(c *gin.Context, issue domain.Issue) {
	if c.Request.Method == http.MethodGet {
		h.stream.attachIssueClarify(c, issue)
		return
	}
	var request chatClarifyRequest
	if !decode(c, &request) {
		return
	}
	h.stream.runChatClarify(c, issue, request)
}

func (h issuesHandlers) cancelChatClarifyIssue(c *gin.Context, issue domain.Issue) {
	cancelled := h.stream.cancelClarifyJob(issue.ID, issue.ProjectID)
	c.JSON(200, map[string]bool{"cancelled": cancelled})
}

func (h issuesHandlers) reopenIssue(c *gin.Context, issue domain.Issue) {
	now := time.Now().UTC()
	saved, err := h.issueStorage().PatchIssue(issue.ID, func(current *domain.Issue) error {
		if current.ProjectID != issue.ProjectID {
			return issuestore.ErrIssueScopeChanged
		}
		if err := issuestore.ReopenDeliveredIssue(current, now); err != nil {
			return err
		}
		h.recordIssueOperation(c, current, "reopen", "重新打开需求")
		return nil
	})
	switch {
	case err == nil:
		h.writeIssueView(c, http.StatusOK, saved)
	case errors.Is(err, issuestore.ErrIssueNotFound), errors.Is(err, issuestore.ErrIssueScopeChanged),
		errors.Is(err, issuestore.ErrIssueEditStale), errors.Is(err, issuestore.ErrIssueDeleting):
		respondIssueContent(c, err)
	default:
		c.JSON(http.StatusConflict, map[string]string{"error": err.Error()})
	}
}

func (h issuesHandlers) closeIssue(c *gin.Context, issue domain.Issue) {
	lifecycle, ok := h.issueLifecycleStorage()
	if !ok {
		respond(c, issueLifecycleUnavailable())
		return
	}
	alreadyClosed := issue.ManuallyClosed()
	// The busy guard reads Task status, which trails a finished Run until the
	// next sync; without this a just-succeeded requirement answers 409.
	if h.tasks != nil {
		h.tasks.settleIssueTasks(issue.ID)
	}
	closed, err := lifecycle.CloseIssue(issue.ID)
	if err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, issuestore.ErrIssueCloseBusy) {
			status = http.StatusConflict
		}
		c.JSON(status, map[string]string{"error": err.Error()})
		return
	}
	if !alreadyClosed {
		saved, err := h.appendStoredOperation(c, closed.ID, "close", "手动关闭需求")
		if err != nil {
			respond(c, err)
			return
		}
		closed = saved
	}
	h.writeIssueView(c, 200, closed)
}

func (h issuesHandlers) resyncTAPDIssue(c *gin.Context, issue domain.Issue) {
	if issue.Source != "tapd" || issue.ExternalRef == nil || strings.TrimSpace(issue.ExternalRef.ExternalID) == "" {
		c.JSON(400, map[string]string{"error": "仅 TAPD 来源的需求支持重新同步"})
		return
	}
	if h.sync == nil {
		c.JSON(400, map[string]string{"error": "TAPD 同步未配置"})
		return
	}
	storage, err := h.projectTAPDIssueStorage(c.Request.Context(), issue.ProjectID, issue.ID, func(current *domain.Issue) error {
		h.recordIssueOperation(c, current, "resync-tapd", "从 TAPD 重新同步需求内容")
		return nil
	})
	if err != nil {
		respond(c, err)
		return
	}
	updated, err := h.sync.ResyncProjectTAPDIssue(c.Request.Context(), storage, h.repo.SyncConfig(), issue)
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	if updated.ProjectID != issue.ProjectID {
		respondIssueContent(c, issuestore.ErrIssueScopeChanged)
		return
	}
	h.writeIssueView(c, 200, updated)
}

func (h issuesHandlers) issueRequirement(c *gin.Context, issue domain.Issue) {
	runs, err := h.issueHistoryRuns(c, issue, true)
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	reader, ok := h.issueStorage().(issuestore.RequirementTaskReader)
	if !ok {
		respond(c, HTTPError{Status: http.StatusServiceUnavailable, Message: "需求任务记录无法读取"})
		return
	}
	tasks, err := reader.RequirementTasks(c.Request.Context(), issue.ID, issue.ProjectID)
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	workflowByRun := make(map[string]string, len(runs))
	for _, run := range runs {
		workflowByRun[run.ID] = run.WorkflowID
	}
	visibleTasks := make([]domain.Task, 0, len(tasks))
	for _, task := range tasks {
		workflow, found := workflowByRun[task.RunID]
		if task.RunID == "" || found && workflow == task.WorkflowID {
			visibleTasks = append(visibleTasks, task)
		}
	}
	workflows := map[string]domain.WorkflowDefinition{}
	for _, workflow := range h.workflowCatalog().Workflows() {
		if workflow.Generic || workflow.Shared || workflow.ProjectID == issue.ProjectID {
			workflows[workflow.ID] = workflow
		}
	}
	project, _ := h.executionProject(issue.ProjectID)
	snap := repo.BuildRequirementSnapshot(issue, project, runs, visibleTasks, workflows, time.Now().UTC())
	if conv := snap.Conversation; conv != nil && conv.SessionID != "" {
		// Project members may open the conversation read-only, so this only
		// tells whether it still exists.
		session, ok := h.historyStorage().ProjectAssistantSession(conv.SessionID)
		conv.Available = ok && session.ProjectID == issue.ProjectID
	}
	if err := h.checkIssueHistoryScope(issue); err != nil {
		respondIssueContent(c, err)
		return
	}
	c.JSON(http.StatusOK, snap)
}

func (h issuesHandlers) issueSOPs(c *gin.Context, issue domain.Issue) {
	if c.Request.Method == http.MethodGet {
		project, _ := h.executionProject(issue.ProjectID)
		c.JSON(http.StatusOK, map[string]any{
			"playbookId": issue.PlaybookID,
			"playbooks":  project.Playbooks(),
			"bindings":   domain.ResolveSOPBindings(issue, project),
		})
		return
	}
	var request struct {
		PlaybookID string                    `json:"playbookId"`
		Bindings   *[]domain.IssueSOPBinding `json:"bindings"`
	}
	if !decode(c, &request) {
		return
	}
	ctx := c.Request.Context()
	playbookID := strings.TrimSpace(request.PlaybookID)
	var playbook domain.SOPPlaybook
	if playbookID != "" {
		project, _ := h.executionProject(issue.ProjectID)
		var found bool
		playbook, found = project.Playbook(playbookID)
		if !found {
			c.JSON(http.StatusBadRequest, gin.H{"error": "未知的需求套餐"})
			return
		}
	}
	if _, err := h.normalizeSOPBindings(ctx, issue.ProjectID, playbook.Bindings); err != nil {
		respondIssueContent(c, err)
		return
	}
	var bindings []domain.IssueSOPBinding
	if request.Bindings != nil {
		var err error
		bindings, err = h.normalizeSOPBindings(ctx, issue.ProjectID, *request.Bindings)
		if err != nil {
			respondIssueContent(c, err)
			return
		}
	}
	stored, err := h.issueStorage().PatchIssue(issue.ID, func(current *domain.Issue) error {
		if current.ProjectID != issue.ProjectID {
			return issuestore.ErrIssueScopeChanged
		}
		if playbookID != "" {
			current.PlaybookID = playbookID
			if request.Bindings == nil {
				current.SOPBindings = nil
			}
			if len(playbook.Bindings) > 0 {
				current.WorkflowID = playbook.Bindings[0].WorkflowID
			}
		}
		if request.Bindings != nil {
			current.SOPBindings = bindings
			if len(bindings) > 0 {
				current.WorkflowID = bindings[0].WorkflowID
			}
		}
		if current.WithoutSOP() && strings.TrimSpace(current.WorkflowID) != "" {
			current.SOPMode, current.AutomationState = domain.IssueSOPUse, "eligible"
		}
		return nil
	})
	if err != nil {
		respondIssueContent(c, err)
		return
	}
	c.JSON(http.StatusOK, stored)
}

func (h issuesHandlers) dispatchIssueRoute(c *gin.Context, issue domain.Issue) {
	var request struct {
		Rerun      bool   `json:"rerun"`
		WorkflowID string `json:"workflowId"`
	}
	if !decodeOptional(c, &request) {
		return
	}
	var triggerUserID int64
	if current, ok := h.requestUser(c.Request, true); ok && current != nil && current.ID > 0 {
		triggerUserID = current.ID
	}
	req := dispatchRequest{
		IssueID: issue.ID, WorkflowID: request.WorkflowID, Rerun: request.Rerun, TriggerUserID: triggerUserID,
		ExpectedProjectID: &issue.ProjectID,
		WorkspaceRunID:    dispatchConversationWorkspace(h.deps, c.Request, triggerUserID, issue.ProjectID),
	}
	if origin, ok := botStartOriginFrom(c.Request.Context()); ok {
		req.ChatOrigin = &origin
	}
	task, err := dispatchIssue(h.deps, req)
	if err != nil {
		respond(c, err)
		return
	}
	linkDispatchingConversation(h.deps, c.Request, triggerUserID, issue)
	detail := "触发 LOOP"
	if request.Rerun {
		detail = "重新运行 LOOP"
	}
	_, _ = h.issueStorage().PatchIssue(issue.ID, func(current *domain.Issue) error {
		if current.ProjectID != issue.ProjectID {
			return issuestore.ErrIssueScopeChanged
		}
		h.recordIssueOperation(c, current, "dispatch", detail)
		return nil
	})
	c.JSON(201, publicTask(task))
}

// deleteIssue checks all execution history before cleaning any settled run.
func (h issuesHandlers) deleteIssue(c *gin.Context, issue domain.Issue) {
	lifecycle, ok := h.issueLifecycleStorage()
	if !ok {
		respond(c, issueLifecycleUnavailable())
		return
	}
	mode := issuestore.DeleteNormal
	if c.Query("force") == "true" {
		mode = issuestore.DeleteForce
	}
	// Same as close: Task status trails a just-cancelled Run until the next
	// sync, which would answer 409 "正在执行 LOOP" for a stopped requirement.
	if h.tasks != nil {
		h.tasks.settleIssueTasks(issue.ID)
	}
	ids, err := lifecycle.IssueDeletionRuns(issue.ID, mode)
	if err == nil {
		for _, id := range ids {
			if err = h.engine.DeleteRun(id); err != nil {
				break
			}
		}
	}
	if err == nil {
		err = lifecycle.DeleteIssueAfterRunCleanup(issue.ID, mode)
	}
	if err != nil {
		switch {
		case errors.Is(err, issuestore.ErrIssueForceRequired):
			c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "deletionRequiresForce": true})
		case errors.Is(err, issuestore.ErrIssueBusy):
			// Report the same concrete reason shown by list/detail affordances,
			// including when execution history changed after the menu was opened.
			if current, ok := h.issueStorage().Issue(issue.ID); ok {
				if states, checkErr := lifecycle.IssueDeletionStates([]domain.Issue{current}); checkErr == nil {
					if block := states[issue.ID].Block; block != nil {
						c.JSON(http.StatusConflict, gin.H{"error": block.Reason, "deletionBlock": block})
						return
					}
				}
			}
			c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		case errors.Is(err, issuestore.ErrIssueNotFound):
			c.JSON(http.StatusNotFound, map[string]string{"error": "issue not found"})
		default:
			respond(c, err)
		}
		return
	}
	c.Status(http.StatusNoContent)
}
