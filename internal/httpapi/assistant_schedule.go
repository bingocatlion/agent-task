package httpapi

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/schedule"
)

type scheduledUsageReportKey struct{}

type scheduledUsageReport struct {
	GenerationID string
	Report       func(string, *domain.TokenUsage)
}

// scheduledSessionPolicy carries how a schedule job's AI run uses Studio
// conversations; legacy assistant tasks run without one.
type scheduledSessionPolicy struct {
	// Continue is the pinned conversation to append this run to; when it is
	// gone or belongs elsewhere, the run opens a new one.
	Continue string
	// KeepHistory keeps the conversations of earlier runs so each execution
	// record can open its own; the session janitor trims them later.
	KeepHistory bool
	// Timeout caps the turn and its tool calls, including waits for LOOP results.
	Timeout time.Duration
	// Opened, when set, learns the conversation as soon as it is created,
	// before the prompt finishes.
	Opened      func(sessionID string)
	ReportUsage func(string, *domain.TokenUsage)
}

type scheduledSessionPolicyKey struct{}

func withScheduledSessionPolicy(ctx context.Context, p scheduledSessionPolicy) context.Context {
	return context.WithValue(ctx, scheduledSessionPolicyKey{}, p)
}

func scheduledSessionPolicyFrom(ctx context.Context) scheduledSessionPolicy {
	p, _ := ctx.Value(scheduledSessionPolicyKey{}).(scheduledSessionPolicy)
	return p
}

// Terminal drafts are applied after the CLI exits, too late for a scheduled
// prompt to receive the run ID and wait for or report its outcome.
func validateScheduledRunDrafts(ctx context.Context, drafts []assistantDraft) error {
	if assistantSessionOriginFrom(ctx).Source != domain.AssistantSourceScheduled {
		return nil
	}
	for _, draft := range drafts {
		switch draft.Tool {
		case "issues_dispatch", "runs_start", "runs_retry":
			return fmt.Errorf("本次草稿未执行。请直接调用 agentflow__%s 获取运行 ID；按任务要求等待结果时，继续用 agentflow__runs_wait 查询同一 ID", draft.Tool)
		}
	}
	return nil
}

func (h *assistantHandlers) prepareScheduleJob(job domain.ScheduleJob) (string, error) {
	msg, _, err := h.runScheduleJobPrompt(job)
	return msg, err
}

// runScheduleJobPrompt runs an AI job's prompt as a Studio conversation turn:
// a new conversation per execution by default, or the job's pinned one.
func (h *assistantHandlers) runScheduleJobPrompt(job domain.ScheduleJob) (message, sessionID string, err error) {
	return h.runScheduleJobPromptReporting(job, nil)
}

// runScheduleJobPromptReporting is runScheduleJobPrompt that also tells
// opened about the conversation the moment it is created.
func (h *assistantHandlers) runScheduleJobPromptReporting(job domain.ScheduleJob, opened func(sessionID string)) (message, sessionID string, err error) {
	result, err := h.runScheduleJobPromptResult(job, opened)
	return result.Message, result.SessionID, err
}

func (h *assistantHandlers) runScheduleJobPromptResult(job domain.ScheduleJob, opened func(sessionID string)) (result schedule.AssistantRunResult, err error) {
	if h == nil || h.repo == nil {
		return result, fmt.Errorf("未连接数据源")
	}
	ctx := withAssistantExecMode(context.Background(), assistantExecModeForApproval(AssistantApprovalAuto))
	prompt := strings.TrimSpace(job.AssistantPrompt)
	if job.SharedTaskID != "" {
		version, verr := h.scheduleStorage().SharedScheduleVersion(job.SharedTaskID, job.SharedTaskVersion)
		if verr != nil {
			return result, fmt.Errorf("读取订阅版本失败：%w", verr)
		}
		prompt, _, err = version.Render(job.ParameterValues)
		if err != nil {
			return result, err
		}
		if err := h.scheduleStorage().ValidateSharedScheduleAssets(version); err != nil {
			return result, err
		}
		job.References = domain.CloneAssistantReferences(version.References)
		ctx = context.WithValue(ctx, scheduledAssetsKey{}, scheduledAssets{ProjectID: job.ProjectID, Version: version})
	}
	if prompt == "" {
		return result, nil
	}
	user, shared, err := h.scheduleJobAssistantUser(job, job.AssistantModel)
	if err != nil {
		return result, err
	}
	target := h.scheduleJobExecutionTarget(job, user.ID)
	model := h.scheduledAssistantDefault(user, job.ProjectID, job.AssistantModel, target)
	if shared != nil {
		// On the shared key a run only uses the models the administrator
		// allows, and never silently switches to another one.
		allowed, ok := assistantSponsoredModelFor(shared, scheduleSharedRequestedModel(model))
		if !ok {
			return result, fmt.Errorf("定时任务使用平台共享 Key 执行，只能用平台管理员允许的模型（%s），任务指定的 %s 不在其中，本次没有运行；请在定时任务里改选允许的模型，或在个人配置中填写自己的 Key", strings.Join(shared, "、"), model)
		}
		model = allowed
	}
	task := assistantTask{
		Name:          job.Name,
		Prompt:        prompt,
		References:    job.References,
		Model:         model,
		ProjectID:     job.ProjectID,
		Notifications: domain.CloneNotificationBindings(job.Notifications),
	}
	ctx = withAssistantSessionOrigin(ctx, domain.AssistantSourceScheduled, job.ID)
	policy := scheduledSessionPolicy{KeepHistory: true, Timeout: job.ExecutionTimeout(), Opened: opened, ReportUsage: func(model string, usage *domain.TokenUsage) {
		result.Model, result.Usage = model, usage
	}}
	if job.UsesFixedSession() {
		policy.Continue = job.FixedSessionID
	}
	ctx = withScheduledSessionPolicy(ctx, policy)
	err = h.executeAssistantTask(ctx, user, &task)
	h.pruneScheduledTaskSessions(job)
	result.Message, result.SessionID = task.LastMessage, task.SessionID
	if err != nil {
		if msg := strings.TrimSpace(task.LastError); msg != "" {
			return result, fmt.Errorf("%s", msg)
		}
		if errors.Is(err, context.Canceled) {
			return result, fmt.Errorf("生成已停止")
		}
		return result, err
	}
	result.Message = firstNonEmpty(task.NotificationResult, task.LastMessage)
	return result, nil
}

// normalizeScheduledReferences shares the homepage resolver and stores only
// stable asset identity. Names and project metadata are presentation details;
// every execution resolves the current record again through prepareWorkbenchContext.
func (h *assistantHandlers) normalizeScheduledReferences(projectID string, refs []domain.AssistantReference) ([]domain.AssistantReference, error) {
	return h.normalizeScheduledReferencesIn(context.Background(), projectID, refs)
}

func (h *assistantHandlers) normalizeScheduledReferencesIn(ctx context.Context, projectID string, refs []domain.AssistantReference) ([]domain.AssistantReference, error) {
	resolved, err := h.resolveScheduledReferences(ctx, projectID, refs)
	if err != nil {
		return nil, err
	}
	return scheduledReferenceIDs(resolved), nil
}

func scheduledReferenceIDs(refs []domain.AssistantReference) []domain.AssistantReference {
	if len(refs) == 0 {
		return nil
	}
	ids := make([]domain.AssistantReference, len(refs))
	for i, ref := range refs {
		ids[i] = domain.AssistantReference{Type: ref.Type, ID: ref.ID}
	}
	return ids
}

func (h *assistantHandlers) resolveScheduledReferences(ctx context.Context, projectID string, refs []domain.AssistantReference) ([]domain.AssistantReference, error) {
	if err := h.validateScheduledAssets(ctx, projectID); err != nil {
		return nil, err
	}
	if len(refs) == 0 {
		return nil, nil
	}
	if len(refs) > 12 {
		return nil, fmt.Errorf("AI 定时任务最多引用 12 个项目资产")
	}
	// Scheduled prompts use the same reference resolver as the homepage. The
	// stricter shareability check is applied only when a job is published as a
	// shared definition; a private job may use any project-visible reference.
	allowed := map[string]bool{"agent": true, "skill": true, "sop": true, "issue": true, "run": true, "repository": true}
	seen := map[string]bool{}
	out := make([]domain.AssistantReference, 0, len(refs))
	for _, raw := range refs {
		typ, id := strings.TrimSpace(raw.Type), strings.TrimSpace(raw.ID)
		if !allowed[typ] {
			return nil, fmt.Errorf("定时任务引用的项目资产类型无效")
		}
		if id == "" {
			return nil, fmt.Errorf("定时任务引用的项目资产无效")
		}
		key := typ + "\x00" + id
		if seen[key] {
			continue
		}
		seen[key] = true
		canonical, _, err := h.workbenchReference(domain.AssistantReference{Type: typ, ID: id}, projectID)
		if err != nil {
			return nil, fmt.Errorf("定时任务引用资产 %s/%s 不可用：%w", typ, id, err)
		}
		// Projectless generic workflows keep the scheduled project's label.
		if canonical.Type == "sop" && canonical.ProjectID == "" {
			canonical.ProjectID = projectID
		}
		if p, ok := h.executionProject(canonical.ProjectID); ok {
			canonical.ProjectName = p.Name
		}
		out = append(out, canonical)
	}
	return out, nil
}

func (h *assistantHandlers) scheduledMessageReferences(projectID string, refs []domain.AssistantReference) ([]domain.AssistantReference, error) {
	return h.resolveScheduledReferences(context.Background(), projectID, refs)
}

// scheduleJobAssistantUser picks the saved run-as member, or the project or
// recorded owner for a legacy job. A bound job can only use that member's
// credentials. The platform's CodeBuddy key is the last resort.
func (h *assistantHandlers) scheduleJobAssistantUser(job domain.ScheduleJob, model string) (domain.User, []string, error) {
	if job.RunAsUserID > 0 {
		return h.scheduleJobRunAsUser(job, model)
	}
	var candidates []domain.User
	add := func(id int64) {
		if id == 0 || h.repo == nil {
			return
		}
		if user, ok := h.assistantAccount(id, ""); ok {
			candidates = append(candidates, user)
		}
	}
	project, found, err := h.scheduleProjectMembership(job.ProjectID)
	if err != nil {
		return domain.User{}, nil, err
	}
	if found {
		add(project.OwnerID)
	}
	if job.SharedTaskID == "" {
		add(job.OwnerUserID)
	}
	// Try each candidate's own credentials before considering the shared key.
	for _, user := range candidates {
		target := h.scheduleJobExecutionTarget(job, user.ID)
		engine, _ := assistantModelEngine(h.scheduledAssistantDefault(user, job.ProjectID, model, target))
		if h.scheduleHasPersonalCredential(user, job.ProjectID, engine, target) {
			return user, nil, nil
		}
	}
	engine, _ := assistantModelEngine(model)
	for _, user := range candidates {
		if user, shared, ok := h.scheduleCredentialUser(user, job.ProjectID, engine, h.scheduleJobExecutionTarget(job, user.ID)); ok {
			return user, shared, nil
		}
	}
	if assistantModelUnspecified(model) {
		return domain.User{}, nil, fmt.Errorf("项目 Owner 缺少可用的执行器凭据。请编辑并保存一次任务，以你的凭据执行")
	}
	return domain.User{}, nil, fmt.Errorf("项目 Owner 缺少 %s 凭据。请编辑并保存一次任务，以你的凭据执行", assistantEngineLabel(engine))
}

// scheduleJobRunAsUser runs a bound job as that member while they can still
// write to the project.
func (h *assistantHandlers) scheduleJobRunAsUser(job domain.ScheduleJob, model string) (domain.User, []string, error) {
	name := firstNonEmpty(job.RunAsName, fmt.Sprintf("用户 %d", job.RunAsUserID))
	user, ok := h.assistantAccount(job.RunAsUserID, "")
	if !ok {
		return domain.User{}, nil, fmt.Errorf("任务保存人 %s 的账号已不存在，请编辑并保存一次任务，以你的凭据执行", name)
	}
	project, found, err := h.scheduleProjectMembership(job.ProjectID)
	if err != nil {
		return domain.User{}, nil, err
	}
	if !(found && project.HasWritableMember(user.ID)) && !h.currentPlatformAdmin(user.LoginName, user.ID) {
		return domain.User{}, nil, fmt.Errorf("%s 已不是该项目的可写成员，请编辑并保存一次任务，以你的凭据执行", name)
	}
	target := h.scheduleJobExecutionTarget(job, user.ID)
	engine, _ := assistantModelEngine(h.scheduledAssistantDefault(user, job.ProjectID, model, target))
	runUser, shared, ok := h.scheduleCredentialUser(user, job.ProjectID, engine, target)
	if !ok {
		if assistantModelUnspecified(model) {
			return domain.User{}, nil, fmt.Errorf("任务保存人 %s 缺少可用的执行器凭据，请在个人配置中设置", name)
		}
		if assistantSupportsRunnerLogin(engine) {
			return domain.User{}, nil, fmt.Errorf("任务保存人 %s 缺少 %s 凭据，请将其默认执行机器共享给该项目并启用账号登录，或在个人配置填写 API Key", name, assistantEngineLabel(engine))
		}
		if engine != assistantEngineCodeBuddy {
			return domain.User{}, nil, fmt.Errorf("执行提示词需要 %s 的 %s API Key：请在该账号的个人配置中配置", name, assistantEngineLabel(engine))
		}
		return domain.User{}, nil, fmt.Errorf("执行提示词需要 %s 的 CodeBuddy API Key，平台也没有配置共享 Key：请在该账号的个人配置中配置，或联系平台管理员配置共享 Key", name)
	}
	return runUser, shared, nil
}

// Use the conversation's execution target while it belongs to this task
// and remains authorized for scheduled use. A fresh conversation can fall
// back to the actor's current default.
func (d *deps) pinnedScheduledConversation(userID int64, id, projectID, source, taskID string) (domain.AssistantSession, *domain.AssistantExecutionTarget) {
	id = strings.TrimSpace(id)
	if id == "" {
		return domain.AssistantSession{}, nil
	}
	prev, ok := d.historyStorage().AssistantSession(userID, id)
	if !ok || prev.ProjectID != projectID || prev.Source != source || prev.TaskID != taskID {
		return domain.AssistantSession{}, nil
	}
	target := prev.Execution()
	if !d.canUseBoundExecutionTarget(target, projectID, userID, true) {
		return domain.AssistantSession{}, nil
	}
	return prev, &target
}

func (d *deps) scheduleJobExecutionTarget(job domain.ScheduleJob, userID int64) *domain.AssistantExecutionTarget {
	if !job.UsesFixedSession() {
		return nil
	}
	_, target := d.pinnedScheduledConversation(userID, job.FixedSessionID, job.ProjectID, domain.AssistantSourceScheduled, job.ID)
	return target
}

// Use the pinned machine for an existing conversation, or the actor's
// personal default machine when starting a new conversation.
func (d deps) scheduleLoginRunner(userID int64, projectID, engine string, target *domain.AssistantExecutionTarget) domain.Runner {
	if userID <= 0 || !assistantSupportsRunnerLogin(engine) || (d.repo == nil && d.runnerTeamStore == nil) {
		return domain.Runner{}
	}
	runners := d.runnerTeamAccess()
	var id string
	if target == nil {
		id = runners.ResolveRunnerDefaults(userID, "").PersonalRunnerID
	} else if target.Pool == domain.ExecutionModeRunner {
		id = target.RunnerID
	}
	if id == "" {
		return domain.Runner{}
	}
	machine, ok := runners.Runner(id)
	if !ok || machine.ID != id || machine.OwnerUserID != userID || !machine.SupportsCLISettings() ||
		!machine.SupportsProvider(engine) || !runnerUsesLocalLogin(machine, engine) ||
		!runners.CanUseRunner(machine, projectID, userID) {
		return domain.Runner{}
	}
	return machine
}

func (d deps) scheduleHasPersonalCredential(user domain.User, projectID, engine string, target *domain.AssistantExecutionTarget) bool {
	key, _ := assistantEngineCredential(user, engine)
	return key != "" || d.scheduleLoginRunner(user.ID, projectID, engine, target).ID != ""
}

// Keep explicit schedule selections, including a CLI's own default. Unset
// legacy selections can use the actor's default or another available CLI.
func (d deps) scheduledAssistantDefault(user domain.User, projectID, model string, target *domain.AssistantExecutionTarget) string {
	model = strings.TrimSpace(model)
	if !assistantModelUnspecified(model) {
		return model
	}
	if preferred := personalDefaultModel(user); preferred != "" {
		return preferred
	}
	for _, option := range assistantEngineOptions(user, false) {
		if !d.scheduleHasPersonalCredential(user, projectID, option.ID, target) {
			continue
		}
		if option.ID == assistantEngineCodeBuddy {
			// Resolve the legacy default with this account's CodeBuddy catalog.
			return model
		}
		return featureDefaultModel(user, option.ID)
	}
	return model
}

// scheduleCredentialUser keeps the actor's identity, substituting only the
// CodeBuddy key and its environment when the platform sponsors the run.
func (d deps) scheduleCredentialUser(user domain.User, projectID, engine string, target *domain.AssistantExecutionTarget) (domain.User, []string, bool) {
	if d.scheduleHasPersonalCredential(user, projectID, engine, target) {
		return user, nil, true
	}
	if engine != assistantEngineCodeBuddy || d.repo == nil {
		return user, nil, false
	}
	key, found := d.repo.SharedCodeBuddyKey()
	if !found || strings.TrimSpace(key.APIKey) == "" || len(key.Models) == 0 || (key.SponsorID != 0 && key.SponsorID == user.ID) {
		return user, nil, false
	}
	user.CodeBuddyAPIKey = key.APIKey
	user.CodeBuddyBaseURL = ""
	user.CodeBuddyInternetEnvironment = key.InternetEnvironment
	return user, key.Models, true
}

var errScheduleProjectAuthorityUnavailable = errors.New("定时任务项目权限暂不可用，请稍后重试")

// Read the owner and roster from the current execution authority. A store
// outage must not let either a bound or legacy job choose another credential.
func (h *assistantHandlers) scheduleProjectMembership(projectID string) (domain.Project, bool, error) {
	if projectID == "" {
		return domain.Project{}, false, nil
	}
	project, found, err := h.projectAccessStore().ProjectMembership(projectID)
	if err != nil {
		return domain.Project{}, false, errScheduleProjectAuthorityUnavailable
	}
	return project, found, nil
}
