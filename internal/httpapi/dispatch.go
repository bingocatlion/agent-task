package httpapi

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
)

type dispatchRequest struct {
	IssueID, WorkflowID, ScheduleJobID, TriggerOrigin string
	WorkspaceRunID                                    string
	Rerun                                             bool
	TriggerUserID                                     int64
	ExpectedProjectID                                 *string
	// ChatOrigin is the IM conversation the start was requested in; the
	// run's progress goes back there.
	ChatOrigin *domain.BotChatOrigin
}

type botStartOriginKey struct{}

// withBotStartOrigin marks the LOOP starts made with ctx as requested in an
// IM conversation.
func withBotStartOrigin(ctx context.Context, origin domain.BotChatOrigin) context.Context {
	return context.WithValue(ctx, botStartOriginKey{}, origin)
}

func botStartOriginFrom(ctx context.Context) (domain.BotChatOrigin, bool) {
	origin, ok := ctx.Value(botStartOriginKey{}).(domain.BotChatOrigin)
	return origin, ok
}

func dispatchIssue(d *deps, req dispatchRequest) (domain.Task, error) {
	lifecycle, supported := d.issueLifecycleStorage()
	if !supported {
		return domain.Task{}, issueLifecycleUnavailable()
	}
	issue, ok := d.issueStorage().Issue(req.IssueID)
	if !ok {
		return domain.Task{}, HTTPError{http.StatusNotFound, "issue not found"}
	}
	if req.ExpectedProjectID != nil && issue.ProjectID != *req.ExpectedProjectID {
		return domain.Task{}, HTTPError{http.StatusConflict, issuestore.ErrIssueScopeChanged.Error()}
	}
	if reason := issue.ExecutionBlockedReason(); reason != "" {
		return domain.Task{}, HTTPError{http.StatusConflict, reason}
	}
	records, runs := d.selectedSQLTaskStores()
	projects, _ := d.projectAccessStore().(*repo.ProjectsRepo)
	if records == nil || projects == nil || projects.DB != records.DB || !d.engine.UsesRelationalIssueDispatch(runs) {
		return domain.Task{}, HTTPError{http.StatusServiceUnavailable, "需求派发需要同一套任务与运行仓储"}
	}
	responsible, err := d.issueStorage().ResponsibleUser(issue)
	if err != nil {
		return domain.Task{}, HTTPError{http.StatusConflict, err.Error()}
	}
	if issue.AssigneeUserID == 0 {
		issue, err = d.issueStorage().PatchIssue(issue.ID, func(current *domain.Issue) error {
			if current.ProjectID != issue.ProjectID {
				return issuestore.ErrIssueScopeChanged
			}
			if current.AssigneeUserID == 0 {
				current.AssigneeUserID = responsible.ID
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, issuestore.ErrIssueNotFound) {
				return domain.Task{}, HTTPError{http.StatusNotFound, err.Error()}
			}
			if errors.Is(err, issuestore.ErrIssueScopeChanged) {
				return domain.Task{}, HTTPError{http.StatusConflict, err.Error()}
			}
			return domain.Task{}, err
		}
	}
	runUserID, err := d.dispatchAccountID(req.TriggerUserID, responsible.ID)
	if err != nil {
		return domain.Task{}, err
	}
	scheduled := strings.TrimSpace(req.ScheduleJobID) != ""
	if issue.WithoutSOP() {
		if scheduled {
			return domain.Task{}, HTTPError{http.StatusConflict, "该需求不使用 LOOP"}
		}
		if strings.TrimSpace(req.WorkflowID) == "" {
			return domain.Task{}, HTTPError{http.StatusBadRequest, "该需求不使用 LOOP，请先选择要运行的 LOOP"}
		}
	}
	project, _ := d.executionProject(issue.ProjectID)
	workflowID := d.issueDispatchWorkflow(issue, project, req.WorkflowID)
	if workflowID == "" {
		return domain.Task{}, HTTPError{http.StatusBadRequest, "issue requires a workflow (bind to LOOP first)"}
	}
	if issue.SOPBindings != nil {
		if binding, ok := domain.ResolveSOPBinding(issue, project, workflowID); ok && binding.AssigneeUserID > 0 {
			runUserID, err = d.dispatchAccountID(binding.AssigneeUserID, runUserID)
			if err != nil {
				return domain.Task{}, err
			}
		}
	}
	hasSameSOP := lifecycle.IssueHasTaskForWorkflow(issue.ID, workflowID)
	// A schedule only picks up untouched issues; another LOOP lane is a human decision.
	if scheduled && lifecycle.IssueHasTask(issue.ID) {
		return domain.Task{}, HTTPError{http.StatusConflict, "该需求已经跑过 LOOP"}
	}
	if !scheduled && !req.Rerun && hasSameSOP {
		return domain.Task{}, HTTPError{http.StatusConflict, "该需求的这条 LOOP 已经跑过，如需重新执行请明确选择重新运行"}
	}
	if req.Rerun && !hasSameSOP {
		return domain.Task{}, HTTPError{http.StatusBadRequest, "该需求尚未运行这条 LOOP，不能使用重新运行"}
	}
	boundRepositories, err := d.dispatchRepositories(context.Background(), issue, project)
	if err != nil {
		return domain.Task{}, err
	}
	branchSelection := issue
	if len(boundRepositories) > 0 && legacyIssueDefaultBranch(branchSelection.BaseBranch, boundRepositories[0]) {
		branchSelection.BaseBranch = ""
	}
	if err := issuestore.NormalizeRepositoryBranches(&branchSelection, boundRepositories); err != nil {
		return domain.Task{}, HTTPError{http.StatusBadRequest, err.Error()}
	}
	var repositories []domain.RepositoryContext
	for _, repo := range boundRepositories {
		rc := repositoryRunContext(repo)
		if selectedWorkBranch := branchSelection.WorkBranchForRepository(repo.ID); selectedWorkBranch != "" {
			rc.WorkBranch = selectedWorkBranch
			rc.RequireExistingWorkBranch = true
		}
		if scheduled && !rc.RequireExistingWorkBranch {
			if integ := domain.NormalizeIntegrateBranch(repo.IntegrateBranch); integ != "" {
				rc.IntegrateBranch = integ
				rc.BaseBranch = integ
			}
		}
		repositories = append(repositories, rc)
	}
	input := issueDispatchInput(issue)
	// Match the checkout layout used in the prompt and the engine.
	domain.AssignRepositoryDirs(repositories)
	if len(repositories) > 0 && req.WorkspaceRunID == "" {
		if len(repositories) == 1 {
			input += "\n\nRepository context (frozen): the repository is checked out in a first-level subdirectory; LOOP deliverables stay at the workspace root"
		} else {
			input += "\n\nRepository context (frozen, multi-repository): every repository below is checked out side by side; treat them as equals"
		}
		for _, rc := range repositories {
			input += fmt.Sprintf("\n- repository: %s (%s)\n  - provider: %s\n  - base branch: %s\n  - clone URL: %s\n  - local directory: ./%s (code changes for this repository MUST be written inside this directory)", rc.Name, rc.GongfengProjectID, rc.Provider, rc.BaseBranch, domain.StripURLCredentials(rc.CloneURL), rc.WorkspaceDir)
			input += fmt.Sprintf("\n  - merge request target branch: %s", rc.BaseBranch)
			if rc.RequireExistingWorkBranch {
				input += fmt.Sprintf("\n  - existing work branch: %s (continue directly on this remote branch; do not create or rename a work branch; fail if the branch does not exist; create or update its MR targeting %s)", rc.WorkBranch, rc.BaseBranch)
			} else {
				input += " (the platform prepares the work branch from this baseline. Target the baseline when opening the MR.)"
			}
			if scheduled && strings.TrimSpace(rc.IntegrateBranch) != "" {
				input += fmt.Sprintf("\n  - scheduled integration branch: %s\n  - configured main branch: %s\n  - before this LOOP starts, AgentFlow merges the configured main branch into the integration baseline (never the other way); the workspace is checked out from that baseline. After the LOOP, only the work branch is merged back to the integration baseline. Humans merge the baseline into the configured main branch.", rc.IntegrateBranch, rc.DefaultBranch)
			}
		}
		input += "\n- LOOP deliverables (fix-plan.md and other reports not tied to one repository) go to the workspace root, never inside a repository directory\n- do not write to any host absolute path"
	}
	input = appendSOPHandoff(issue, project, workflowID, input)
	taskID, dispatchMode := primaryTaskID(issue.ID, workflowID), "primary"
	if scheduled {
		dispatchMode = "scheduled"
	}
	if req.Rerun {
		taskID, dispatchMode = fmt.Sprintf("task-%d", time.Now().UnixNano()), "rerun"
	}
	triggerOrigin := strings.TrimSpace(req.TriggerOrigin)
	if triggerOrigin == "" {
		if scheduled {
			triggerOrigin = "timer"
		} else {
			triggerOrigin = "manual"
		}
	}
	var displayRepository domain.RepositoryContext
	if len(repositories) > 0 {
		displayRepository = repositories[0]
	}
	task := domain.Task{ID: taskID, IssueID: issue.ID, AgentID: issue.AssigneeID, WorkflowID: workflowID, Status: "queued", Repository: displayRepository, DispatchMode: dispatchMode, ScheduleJobID: strings.TrimSpace(req.ScheduleJobID), TriggerOrigin: triggerOrigin}
	reserve := lifecycle.ReserveIssueDispatch
	if scoped, ok := lifecycle.(issuestore.ProjectDispatchReserver); ok {
		reserve = func(task domain.Task) (domain.Task, bool, error) {
			return scoped.ReserveIssueDispatchForProject(task, issue.ProjectID)
		}
	}
	ctx := context.Background()
	managed := d.issueDispatchRecovery != nil && strings.TrimSpace(issue.ProjectID) != ""
	if managed {
		attempts, supported := lifecycle.(issuestore.DispatchAttemptReserver)
		if !supported {
			return domain.Task{}, issueLifecycleUnavailable()
		}
		reserve = func(task domain.Task) (domain.Task, bool, error) {
			return attempts.ReserveIssueDispatchAttempt(ctx, task, issue.ProjectID)
		}
	}
	stored, created, err := reserve(task)
	if err != nil {
		if errors.Is(err, issuestore.ErrIssueNotFound) {
			return domain.Task{}, HTTPError{http.StatusNotFound, err.Error()}
		}
		if errors.Is(err, issuestore.ErrIssueScopeChanged) {
			return domain.Task{}, HTTPError{http.StatusConflict, err.Error()}
		}
		return domain.Task{}, err
	}
	if !created {
		if scheduled {
			return domain.Task{}, HTTPError{http.StatusConflict, "该需求的这条 LOOP 已经跑过"}
		}
		return domain.Task{}, HTTPError{http.StatusConflict, "该需求的这条 LOOP 正在创建或已经完成首次执行，请选择重新运行"}
	}
	if !managed && req.WorkspaceRunID == "" {
		issue.LatestTaskID = stored.ID
		issue.Status = "in_progress"
		if err := d.issueStorage().PutIssue(issue); err != nil {
			task.Status = "failed"
			_ = records.PutTask(task)
			return domain.Task{}, err
		}
	}
	tapdID := issue.RequirementTAPDID()
	exec := domain.TelemetryContext{
		ProjectID: issue.ProjectID, IssueID: issue.ID, TAPDID: tapdID, ResponsibleUserID: runUserID, IssueNumber: issue.Number,
		TaskID: taskID, ScheduleJobID: strings.TrimSpace(req.ScheduleJobID), WorkspaceRunID: req.WorkspaceRunID,
	}
	origin := req.ChatOrigin
	if origin != nil && origin.ProjectID == issue.ProjectID {
		origin.IssueID, origin.RunID = issue.ID, ""
		if err := d.repo.RecordBotChatOrigin(*origin); err != nil {
			log.Printf("bot chat origin of issue %s not recorded: %v", issue.ID, err)
		} else {
			exec.BotOriginID = repo.BotIssueOriginID(origin.ConversationID, issue.ID)
		}
	}
	var run domain.Run
	if managed {
		run, err = d.engine.StartReservedIssueRun(ctx, workflowID, input, repositories, exec, stored.DispatchGeneration)
	} else {
		run, err = d.engine.StartWithRepositoriesContext(workflowID, input, repositories, exec)
	}
	if err != nil {
		if managed {
			if failures, ok := lifecycle.(issuestore.DispatchAttemptFailureRecorder); ok {
				failureErr := failures.RecordIssueDispatchFailure(ctx, stored, issue.ProjectID, req.WorkspaceRunID != "")
				if failureErr != nil {
					return domain.Task{}, errors.Join(err, failureErr)
				}
			}
			if errors.Is(err, runstore.ErrWorkspaceInUse) {
				return domain.Task{}, HTTPError{http.StatusConflict, err.Error()}
			}
			return domain.Task{}, err
		}
		if req.WorkspaceRunID != "" {
			if releaseErr := records.ReleaseTaskReservation(task.ID); releaseErr != nil {
				return domain.Task{}, errors.Join(err, releaseErr)
			}
			if errors.Is(err, runstore.ErrWorkspaceInUse) {
				return domain.Task{}, HTTPError{http.StatusConflict, err.Error()}
			}
			return domain.Task{}, err
		}
		task.Status = "failed"
		_ = records.PutTask(task)
		issue.Status = "blocked"
		_ = d.issueStorage().PutIssue(issue)
		return domain.Task{}, err
	}
	if exec.BotOriginID != "" {
		origin.RunID = run.ID
		if err := d.repo.RecordBotChatOrigin(*origin); err != nil {
			log.Printf("bot chat origin of run %s not recorded: %v", run.ID, err)
		}
	}
	if managed {
		d.engine.SupersedeIssueRuns(issue.ID, run.ID)
		bound, ok := records.Task(stored.ID)
		if !ok || bound.RunID != run.ID || bound.IssueID != issue.ID || bound.DispatchGeneration != stored.DispatchGeneration {
			return domain.Task{}, HTTPError{http.StatusConflict, "无法确认需求派发的原始任务"}
		}
		return bound, nil
	}
	issue.LatestTaskID = stored.ID
	issue.Status = "in_progress"
	// Bind only after the run actually starts. A second lane keeps the LOOP
	// that already ran; a stored list of several LOOPs is left unchanged.
	// A failed start returns above and does not reach this write.
	if issue.WithoutSOP() {
		issue.SOPMode, issue.AutomationState = domain.IssueSOPUse, "eligible"
	}
	alreadyStarted := strings.TrimSpace(issue.WorkflowID) != "" && issue.WorkflowID != workflowID && lifecycle.IssueHasTaskForWorkflow(issue.ID, issue.WorkflowID)
	if len(issue.SOPBindings) > 1 {
		if strings.TrimSpace(issue.WorkflowID) == "" {
			issue.WorkflowID = workflowID
		}
	} else if !alreadyStarted {
		issue.WorkflowID = workflowID
		if len(issue.SOPBindings) == 1 {
			issue.SOPBindings[0].WorkflowID = workflowID
		}
	}
	if err := d.issueStorage().PutIssue(issue); err != nil {
		return domain.Task{}, err
	}
	// Starting the issue over is not a retry of the previous run, so the
	// container that run was holding for a retry has no reader left.
	d.engine.SupersedeIssueRuns(issue.ID, run.ID)
	task.RunID, task.Status, task.Repository = run.ID, taskStatusFromRun(run.Status), run.Repository
	if linker, ok := d.issueDispatchRecovery.(issuestore.DispatchReservationLinker); ok {
		return linker.LinkIssueDispatchReservation(ctx, task, issue.ProjectID)
	}
	if err := records.PutTask(task); err != nil {
		return domain.Task{}, err
	}
	stored, _ = records.Task(task.ID)
	return stored, nil
}

func (d deps) dispatchAccountID(candidateID, fallbackID int64) (int64, error) {
	if candidateID <= 0 {
		return fallbackID, nil
	}
	accounts := d.accountStorage()
	if accounts == nil {
		return 0, HTTPError{http.StatusServiceUnavailable, "需求派发账号仓储暂不可用"}
	}
	user, found, err := accounts.Identity(candidateID)
	if err != nil {
		return 0, HTTPError{http.StatusServiceUnavailable, "需求派发账号仓储暂不可用"}
	}
	if found && user.ID == candidateID {
		return user.ID, nil
	}
	return fallbackID, nil
}

func (d deps) issueDispatchWorkflow(issue domain.Issue, project domain.Project, workflowID string) string {
	workflowID = strings.TrimSpace(workflowID)
	if workflowID == "" {
		workflowID = issue.WorkflowID
	}
	if workflowID == "" {
		if playbook := domain.ResolveSOPBindings(issue, project); len(playbook) > 0 {
			workflowID = playbook[0].WorkflowID
		}
	}
	if workflowID == "" {
		if wf, ok := d.workflowCatalog().Workflow(repo.ProjectIssueWorkflowID(issue.ProjectID)); ok && wf.ID != "" {
			workflowID = wf.ID
		}
	}
	if workflowID == "" {
		workflowID = repo.DefaultWorkflowID(issue.Source, issue.Kind)
	}
	if workflowID == "" {
		workflowID = project.WorkflowID
	}
	return workflowID
}

func issueDispatchInput(issue domain.Issue) string {
	input := issue.Title + "\n\n" + issue.Description
	if block := issue.IdentityBlock(); block != "" {
		input += "\n\n" + block
	}
	if summary := strings.TrimSpace(issue.Clarification.Summary); summary != "" {
		input += "\n\nClarification summary:\n" + summary
	}
	return input
}

func primaryTaskID(issueID, workflowID string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(issueID) + "\n" + strings.TrimSpace(workflowID)))
	return fmt.Sprintf("task-primary-%x", sum[:12])
}

func appendSOPHandoff(issue domain.Issue, project domain.Project, workflowID, input string) string {
	bindings := domain.ResolveSOPBindings(issue, project)
	index := -1
	var current domain.IssueSOPBinding
	for i, binding := range bindings {
		if binding.WorkflowID == workflowID {
			index = i
			current = binding
			break
		}
	}
	if index < 0 {
		return input
	}
	prev := make([]domain.IssueSOPBinding, 0, len(current.DependsOn)+1)
	if len(current.DependsOn) > 0 {
		want := map[string]bool{}
		for _, id := range current.DependsOn {
			want[id] = true
		}
		for _, binding := range bindings {
			if want[binding.ID] {
				prev = append(prev, binding)
			}
		}
	} else if index > 0 {
		prev = append(prev, bindings[index-1])
	}
	if len(prev) == 0 {
		return input
	}
	input += "\n\nHandoff from previous LOOP steps on this requirement:"
	for _, binding := range prev {
		input += "\n- " + binding.WorkflowID
		if len(current.Handoff) > 0 {
			input += " → expected artifacts: " + strings.Join(current.Handoff, ", ")
		}
	}
	input += "\nContinue from those deliverables; do not redo the previous LOOP."
	return input
}

func (d deps) dispatchRepositories(ctx context.Context, issue domain.Issue, project domain.Project) ([]domain.Repository, error) {
	ids := issue.EffectiveRepositoryIDs()
	if len(ids) == 0 && strings.TrimSpace(project.DefaultRepositoryID) != "" {
		repository, found, err := d.repositoryStorage().DefaultRepository(ctx, project.ID)
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, HTTPError{http.StatusBadRequest, "bound repository is invalid"}
		}
		return []domain.Repository{repository}, nil
	}
	var out []domain.Repository
	for _, id := range ids {
		repository, found := d.repositoryStorage().Repository(id)
		if !found || repository.ProjectID != issue.ProjectID {
			return nil, HTTPError{http.StatusBadRequest, "bound repository is invalid"}
		}
		out = append(out, repository)
	}
	return out, nil
}
