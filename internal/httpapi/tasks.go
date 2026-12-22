package httpapi

import (
	"net/http"
	"strings"
	stdsync "sync"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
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
	h.syncTasks()
	tasks := h.repo.Tasks()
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
	h.syncTasks()
	task, ok := h.repo.Task(c.Param("id"))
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
	for _, task := range h.repo.Tasks() {
		if task.IssueID != issueID || strings.TrimSpace(task.RunID) == "" {
			continue
		}
		run, ok := h.repo.RunView(task.RunID)
		if !ok || run.HasActiveNode() {
			continue
		}
		status := taskStatusFromRun(run.Status)
		if (status != "completed" && status != "failed" && status != "cancelled") || status == task.Status {
			continue
		}
		_ = h.repo.UpdateTaskStatus(task, status)
	}
}

// syncTasks 由 issues/tasks 两个领域共同触发，2 秒内只跑一轮。
func (h *tasksHandlers) syncTasks() {
	if _, supported := h.issueLifecycleStorage(); !supported {
		return
	}
	h.syncTasksMu.Lock()
	defer h.syncTasksMu.Unlock()
	if time.Since(h.syncTasksAt) < 2*time.Second {
		return
	}
	h.syncTasksAt = time.Now()

	statuses := h.repo.RunStatuses()
	activeRuns := h.repo.RunsWithActiveNodes()
	tasks := h.repo.Tasks()
	for i, task := range tasks {
		runStatus, ok := statuses[task.RunID]
		if !ok {
			// A settled run may be deleted after cancellation while its task is
			// still marked running.  Leaving that dangling relation untouched
			// makes the issue look permanently active and the LOOP pane wait for a
			// run that can never appear.  A non-empty missing RunID is terminal;
			// converge active task states so the issue can be dispatched again.
			if strings.TrimSpace(task.RunID) != "" && (task.Status == "queued" || task.Status == "dispatched" || task.Status == "running") {
				_ = h.repo.UpdateTaskStatus(task, "cancelled")
				tasks[i].Status = "cancelled"
			}
			continue
		}
		status := taskStatusFromRun(runStatus)
		if activeRuns[task.RunID] && (status == "failed" || status == "cancelled") {
			status = "running"
		}
		if status == "" || status == task.Status {
			continue
		}
		_ = h.repo.UpdateTaskStatus(task, status)
		tasks[i].Status = status
	}
	h.syncIssuesToLatestTask(latestTaskByIssue(tasks))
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
func (h *tasksHandlers) syncIssuesToLatestTask(latest map[string]domain.Task) {
	for _, issue := range h.issueStorage().Issues() {
		task, ok := latest[issue.ID]
		if !ok {
			continue
		}
		next := issue
		next.LatestTaskID = task.ID
		next.Status = issueStatusFromLatestTask(issue, task.Status)
		if next.LatestTaskID == issue.LatestTaskID && next.Status == issue.Status {
			continue
		}
		_, _ = h.issueStorage().PatchIssue(issue.ID, func(current *domain.Issue) error {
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
	reason := blockedRunIssueReason(d, run)
	if reason == "" {
		return false
	}
	c.JSON(409, map[string]string{"error": reason})
	return true
}

func blockedRunIssueReason(d *deps, run domain.Run) string {
	issueID := strings.TrimSpace(run.ExecutionContext.IssueID)
	if run.ID == "" || issueID == "" {
		return ""
	}
	issue, found := d.issueStorage().Issue(issueID)
	if !found {
		return ""
	}
	return issue.ExecutionBlockedReason()
}

func taskStatusFromRun(runStatus string) string {
	return issuestore.TaskStatusFromRun(runStatus)
}

func issueStatusFromLatestTask(issue domain.Issue, taskStatus string) string {
	return issuestore.IssueStatusFromLatestTask(issue, taskStatus)
}
