package httpapi

import (
	"net/http"
	"strings"
	stdsync "sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

// tasksHandlers 持有任务列表/详情与跨领域的任务状态同步节流状态。
// issues 领域经注入的指针触发 syncTasks。
type tasksHandlers struct {
	*deps
	syncTasksMu stdsync.Mutex
	syncTasksAt time.Time
}

func (d *deps) selectedSQLTaskStores() (*repo.TasksRepo, *repo.RunsRepo) {
	if d.repo == nil && (d.issueStore == nil || d.runHTTP == nil) {
		return nil, nil
	}
	issues, _ := d.issueStorage().(*repo.IssuesRepo)
	if issues == nil {
		return nil, nil
	}
	runs, _ := d.runHTTPStorage().(*repo.RunsRepo)
	records := issues.TaskRecords()
	if records == nil || runs == nil || issues.DB != records.DB || issues.DB != runs.DB {
		return nil, nil
	}
	return records, runs
}

func taskRecordsUnavailable(c *gin.Context) {
	c.JSON(http.StatusServiceUnavailable, gin.H{"error": "需求任务仓储暂不可用"})
}

func (h *tasksHandlers) tasks(c *gin.Context) {
	if reader, ok := h.fixedIssueDispatchCommands().(issuestore.DispatchTaskReader); ok {
		tasks, err := reader.IssueDispatchTasks(c.Request.Context())
		if err != nil {
			respond(c, err)
			return
		}
		allowedProjects, restricted := h.visibleProjectIDSet(c.Request)
		visible := make([]domain.Task, 0, len(tasks))
		for _, task := range tasks {
			if !restricted || allowedProjects[task.ProjectID] {
				visible = append(visible, publicTask(task.Task))
			}
		}
		c.JSON(http.StatusOK, visible)
		return
	}
	records, _ := h.selectedSQLTaskStores()
	if records == nil {
		taskRecordsUnavailable(c)
		return
	}
	h.syncTasks()
	tasks, err := records.TaskViews(c.Request.Context())
	if err != nil {
		taskRecordsUnavailable(c)
		return
	}
	if allowedProjects, restricted := h.visibleProjectIDSet(c.Request); restricted {
		user, authenticated := h.requestUser(c.Request, true)
		var issueIDs, runIDs []string
		seenIssues, seenRuns := map[string]bool{}, map[string]bool{}
		for _, task := range tasks {
			if task.IssueID != "" && !seenIssues[task.IssueID] {
				seenIssues[task.IssueID] = true
				issueIDs = append(issueIDs, task.IssueID)
			}
			if task.RunID != "" && !seenRuns[task.RunID] {
				seenRuns[task.RunID] = true
				runIDs = append(runIDs, task.RunID)
			}
		}
		issueProjects, err := h.issueStorage().IssueProjectIDs(issueIDs)
		if err != nil {
			respond(c, err)
			return
		}
		runs, err := h.runAccessStore().RunAccesses(runIDs)
		if err != nil {
			respond(c, err)
			return
		}
		visible := make([]domain.Task, 0, len(tasks))
		for _, task := range tasks {
			run := runs[task.RunID]
			projectID, valid := taskAccessProject(issueProjects[task.IssueID], run)
			if !valid {
				continue
			}
			if projectID != "" {
				if !allowedProjects[projectID] {
					continue
				}
			} else if run.ID == "" || !authenticated || user.ID <= 0 || run.ResponsibleUserID != user.ID {
				continue
			}
			visible = append(visible, publicTask(task))
		}
		c.JSON(200, visible)
		return
	}
	for i := range tasks {
		tasks[i] = publicTask(tasks[i])
	}
	c.JSON(200, tasks)
}

func (h *tasksHandlers) task(c *gin.Context) {
	if reader, ok := h.fixedIssueDispatchCommands().(issuestore.DispatchTaskReader); ok {
		task, found, err := reader.IssueDispatchTask(c.Request.Context(), c.Param("id"))
		if err != nil {
			respond(c, err)
			return
		}
		if !found {
			c.JSON(http.StatusNotFound, gin.H{"error": "task not found"})
			return
		}
		if h.requireRunProjectAccess(c, task.ProjectID, false) {
			c.JSON(http.StatusOK, publicTask(task.Task))
		}
		return
	}
	records, _ := h.selectedSQLTaskStores()
	if records == nil {
		taskRecordsUnavailable(c)
		return
	}
	h.syncTasks()
	task, ok, err := records.TaskView(c.Request.Context(), c.Param("id"))
	if err != nil {
		taskRecordsUnavailable(c)
		return
	}
	if !ok {
		c.JSON(http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}
	if user, ok := h.requestUser(c.Request, true); authRequired() && ok && !h.isPlatformAdmin(c.Request) {
		issueProject, err := h.issueStorage().IssueProjectID(task.IssueID)
		if err != nil {
			respond(c, err)
			return
		}
		run, _, err := h.runAccessStore().RunAccess(task.RunID)
		if err != nil {
			respond(c, err)
			return
		}
		projectID, valid := taskAccessProject(issueProject, run)
		if valid && projectID != "" {
			if !h.requireRunProjectAccess(c, projectID, false) {
				return
			}
		} else if !valid || run.ID == "" || user.ID <= 0 || run.ResponsibleUserID != user.ID {
			c.JSON(http.StatusForbidden, gin.H{"error": "只有项目成员、项目 Owner 或平台管理员可以查看该项目的内容"})
			return
		}
	}

	c.JSON(http.StatusOK, publicTask(task))
}

// taskAccessProject gives the issue and run a single scope. The personal
// workspace owner check applies even if a legacy task carries an issue ID.
func taskAccessProject(issueProject string, run runstore.Access) (string, bool) {
	if run.PersonalWorkspace {
		return "", true
	}
	issueProject = strings.TrimSpace(issueProject)
	if issueProject == "" {
		return run.ProjectID, true
	}
	return issueProject, run.ProjectID == "" || run.ProjectID == issueProject
}

func publicTask(task domain.Task) domain.Task {
	task.Repository = domain.PublicRepositoryContext(task.Repository)
	return task
}

// settleIssueTasks moves one issue's Tasks onto runs that already finished.
// The periodic sync is throttled, so a close right after a run settles would
// otherwise still read the Task as running. Issue status is left to syncTasks.
func (h *tasksHandlers) settleIssueTasks(issueID string) {
	records, runs := h.selectedSQLTaskStores()
	if records == nil || !runs.CanWriteTaskOutcomes() {
		return
	}
	projectID, err := h.issueStorage().IssueProjectID(issueID)
	if err != nil {
		return
	}
	for _, task := range records.Tasks() {
		if task.IssueID != issueID || strings.TrimSpace(task.RunID) == "" {
			continue
		}
		run, ok := runs.RunView(task.RunID)
		if !ok || run.HasActiveNode() || run.IsWorkspace() ||
			(run.ExecutionContext.IssueID != "" && run.ExecutionContext.IssueID != issueID) ||
			(run.ExecutionContext.ProjectID != "" && run.ExecutionContext.ProjectID != projectID) {
			continue
		}
		status := taskStatusFromRun(run.Status)
		if (status != "completed" && status != "failed" && status != "cancelled") || status == task.Status {
			continue
		}
		_ = records.UpdateTaskStatusFromRun(task, run, status)
	}
}

// syncTasks 由 issues/tasks 两个领域共同触发，2 秒内只跑一轮。
func (h *tasksHandlers) syncTasks() {
	records, runs := h.selectedSQLTaskStores()
	if records == nil || !runs.CanWriteTaskOutcomes() {
		return
	}
	h.syncTasksMu.Lock()
	defer h.syncTasksMu.Unlock()
	if time.Since(h.syncTasksAt) < 2*time.Second {
		return
	}
	h.syncTasksAt = time.Now()

	states, err := runs.TaskRunStates()
	if err != nil {
		return
	}
	tasks := records.Tasks()
	issueIDs := make([]string, 0, len(tasks))
	for _, task := range tasks {
		issueIDs = append(issueIDs, task.IssueID)
	}
	projects, err := h.issueStorage().IssueProjectIDs(issueIDs)
	if err != nil {
		return
	}
	reconciled := tasks[:0]
	for _, task := range tasks {
		run, ok := states[task.RunID]
		if !ok {
			// A settled run may be deleted after cancellation while its task is
			// still marked running.  Leaving that dangling relation untouched
			// makes the issue look permanently active and the LOOP pane wait for a
			// run that can never appear.  A non-empty missing RunID is terminal;
			// converge active task states so the issue can be dispatched again.
			if strings.TrimSpace(task.RunID) != "" && (task.Status == "queued" || task.Status == "dispatched" || task.Status == "running") {
				if err := records.UpdateTaskStatus(task, "cancelled"); err == nil {
					task.Status = "cancelled"
				}
			}
			reconciled = append(reconciled, task)
			continue
		}
		if !run.MatchesIssue(task.IssueID, projects[task.IssueID]) {
			continue
		}
		if status := run.TaskStatus(); status != "" && status != task.Status {
			snapshot := domain.Run{ID: task.RunID, Status: run.Status,
				ExecutionContext: domain.TelemetryContext{IssueID: run.RunIssueID, ProjectID: run.RunProjectID}}
			if err := records.UpdateTaskStatusFromRun(task, snapshot, status); err != nil {
				continue
			}
			task.Status = status
		}
		reconciled = append(reconciled, task)
	}
	h.syncIssuesToLatestTask(latestTaskByIssue(reconciled), projects)
}

// latestTaskByIssue orders published attempts by their reservation time.
// Legacy tasks use CreatedAt. Ties use the task ID.
func latestTaskByIssue(tasks []domain.Task) map[string]domain.Task {
	latest := map[string]domain.Task{}
	for _, task := range tasks {
		if task.IssueID == "" || issuestore.IsAbandonedDispatch(task) || (task.RunID == "" && task.Status == "queued") {
			continue
		}
		prev, ok := latest[task.IssueID]
		attempt, previous := taskDispatchTime(task), taskDispatchTime(prev)
		if !ok || attempt.After(previous) || (attempt.Equal(previous) && task.ID > prev.ID) {
			latest[task.IssueID] = task
		}
	}
	return latest
}

func taskDispatchTime(task domain.Task) time.Time {
	if task.DispatchReservedAt != nil {
		return *task.DispatchReservedAt
	}
	return task.CreatedAt
}

// syncIssuesToLatestTask points every issue at its latest task and derives the
// issue status from it, patching only issues whose linkage or status changed.
func (h *tasksHandlers) syncIssuesToLatestTask(latest map[string]domain.Task, projects map[string]string) {
	for _, issue := range h.issueStorage().Issues() {
		task, ok := latest[issue.ID]
		projectID := projects[issue.ID]
		if !ok || projectID != issue.ProjectID {
			continue
		}
		next := issue
		next.LatestTaskID = task.ID
		next.Status = issueStatusFromLatestTask(issue, task.Status)
		if next.LatestTaskID == issue.LatestTaskID && next.Status == issue.Status {
			continue
		}
		_, _ = h.issueStorage().PatchIssue(issue.ID, func(current *domain.Issue) error {
			if current.ProjectID != projectID {
				return issuestore.ErrIssueScopeChanged
			}
			current.LatestTaskID = task.ID
			current.Status = issueStatusFromLatestTask(*current, task.Status)
			return nil
		})
	}
}

// rejectBlockedIssueRun 由 tasks/runs 两个领域共同调用（跨领域共享走包级函数）。
func rejectBlockedIssueRun(d *deps, c *gin.Context, runID string) bool {
	run, err := d.runHTTPStorage().RunHeader(runID)
	if err != nil {
		respond(c, err)
		return true
	}
	if run.ID == "" {
		return false
	}
	issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
	if issueID == "" {
		return false
	}
	issue, found := d.issueStorage().Issue(issueID)
	if !found {
		return false
	}
	reason := issue.ExecutionBlockedReason()
	if reason == "" {
		return false
	}
	c.JSON(409, map[string]string{"error": reason})
	return true
}

func taskStatusFromRun(runStatus string) string {
	return issuestore.TaskStatusFromRun(runStatus)
}

func issueStatusFromLatestTask(issue domain.Issue, taskStatus string) string {
	return issuestore.IssueStatusFromLatestTask(issue, taskStatus)
}
