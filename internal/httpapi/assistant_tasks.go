package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/assistantstore"
	"agentflow/internal/domain"
	"github.com/gin-gonic/gin"
)

type assistantTask = domain.AssistantTask

var errAssistantBusy = errors.New("assistant busy")

const (
	assistantTaskTickInterval = 30 * time.Second
	assistantTaskMinInterval  = assistantstore.TaskMinInterval
	assistantTaskMaxInterval  = 7 * 24 * 3600
)

func (h *assistantHandlers) scheduledTaskStorage() assistantstore.ScheduledTasks {
	if h.scheduledTasks != nil {
		return h.scheduledTasks
	}
	if h.repo != nil {
		return h.repo.AssistantRepo
	}
	return nil
}

func (h *assistantHandlers) listTasks(c *gin.Context) {
	current, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(401, gin.H{"error": "请先登录后使用 AI 助手"})
		return
	}
	items, err := listAssistantTasks(h.scheduledTaskStorage(), current.ID)
	if err != nil {
		c.JSON(500, gin.H{"error": "读取定时任务失败"})
		return
	}
	if projectID := strings.TrimSpace(c.Query("projectId")); projectID != "" {
		filtered := make([]assistantTask, 0, len(items))
		for _, item := range items {
			if item.ProjectID == projectID {
				filtered = append(filtered, item)
			}
		}
		items = filtered
	}
	c.JSON(200, items)
}

func (h *assistantHandlers) putTask(c *gin.Context) {
	current, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(401, gin.H{"error": "请先登录后使用 AI 助手"})
		return
	}
	var in assistantTask
	if !decode(c, &in) {
		return
	}
	store := h.scheduledTaskStorage()
	existing, _ := loadAssistantTask(store, current.ID, in.ID)
	task, err := normalizeAssistantTask(in, existing)
	if err != nil {
		c.JSON(400, gin.H{"error": err.Error()})
		return
	}
	if task.ProjectID == "" {
		c.JSON(400, gin.H{"error": "请先在顶栏选择项目后再保存定时任务"})
		return
	}
	project, found, err := h.scheduleProjectMembership(task.ProjectID)
	if err != nil {
		c.JSON(503, gin.H{"error": err.Error()})
		return
	}
	if !found {
		c.JSON(404, gin.H{"error": "项目不存在"})
		return
	}
	if !workbenchProjectAllowsUser(project, current.ID, h.isPlatformAdmin(c.Request)) {
		c.JSON(403, gin.H{"error": "无权访问项目"})
		return
	}
	if len(task.References) > 0 {
		refs, err := h.normalizeScheduledReferences(task.ProjectID, task.References)
		if err != nil {
			c.JSON(400, gin.H{"error": err.Error()})
			return
		}
		task.References = refs
	}

	if len(task.Notifications) > 0 || len(existing.Notifications) > 0 {
		if h.notifications == nil || !h.notifications.access(c, task.ProjectID, true) {
			return
		}
		if existing.ID != "" && existing.ProjectID != task.ProjectID && !h.notifications.access(c, existing.ProjectID, true) {
			return
		}
	}
	task, err = store.SaveAssistantTaskDefinition(current.ID, task)
	if err != nil {
		c.JSON(500, gin.H{"error": "保存定时任务失败"})
		return
	}
	c.JSON(200, task)
}

func (h *assistantHandlers) deleteTask(c *gin.Context) {
	current, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(401, gin.H{"error": "请先登录后使用 AI 助手"})
		return
	}
	id := c.Param("id")
	store := h.scheduledTaskStorage()
	task, _ := loadAssistantTask(store, current.ID, id)
	cleanupBefore := time.Now().UTC()
	if err := deleteAssistantTask(store, current.ID, id); err != nil {
		c.JSON(404, gin.H{"error": "定时任务不存在"})
		return
	}
	if strings.TrimSpace(task.SessionID) != "" {
		_ = h.deleteConversation(current.ID, task.SessionID)
	}
	h.deleteScheduledSessions(task.ID, "", current.ID, cleanupBefore)
	c.JSON(200, gin.H{"ok": true})
}

func (h *assistantHandlers) runTaskNow(c *gin.Context) {
	current, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(401, gin.H{"error": "请先登录后使用 AI 助手"})
		return
	}
	user, ok := h.assistantAccount(current.ID, current.LoginName)
	task, err := loadAssistantTask(h.scheduledTaskStorage(), current.ID, c.Param("id"))
	model := h.scheduledAssistantDefault(user, task.ProjectID, task.Model)
	engine, _ := assistantModelEngine(model)
	if !ok || !h.scheduleHasPersonalCredential(user, task.ProjectID, engine) {
		msg := assistantEngineMissingKey(engine)
		if assistantModelUnspecified(model) {
			msg = errFeatureCredentials.Error()
		}
		c.JSON(400, gin.H{"error": msg})
		return
	}
	if err != nil {
		c.JSON(404, gin.H{"error": "定时任务不存在"})
		return
	}
	claimed, accepted, err := h.claimAssistantTask(current.ID, task.ID, time.Now().UTC(), assistantstore.TaskManual)
	if err != nil {
		c.JSON(500, gin.H{"error": "无法开始定时任务"})
		return
	}
	if !accepted {
		c.JSON(429, gin.H{"error": "该定时任务正在运行，请稍后重试"})
		return
	}
	go h.runClaimedAssistantTask(user, claimed)
	c.JSON(202, task)
}

func (h *assistantHandlers) startTaskTicker() {
	if flag.Lookup("test.v") != nil || os.Getenv("AGENTFLOW_ASSISTANT_TASKS") == "0" {
		return
	}
	go func() {
		ticker := time.NewTicker(assistantTaskTickInterval)
		defer ticker.Stop()
		for range ticker.C {
			h.tickAssistantTasks()
		}
	}()
}

func (h *assistantHandlers) tickAssistantTasks() {
	if h == nil || h.repo == nil {
		return
	}
	now := time.Now().UTC()
	due, err := h.scheduledTaskStorage().DueAssistantTasks(now)
	if err != nil {
		log.Printf("read due assistant tasks: %v", err)
		return
	}
	for _, item := range due {
		user, ok := h.assistantAccount(item.UserID, "")
		if !ok {
			continue
		}
		claimed, accepted, err := h.claimAssistantTask(user.ID, item.ID, time.Now().UTC(), assistantstore.TaskScheduled)
		if err != nil {
			log.Printf("claim assistant task %s user=%d: %v", item.ID, user.ID, err)
			continue
		}
		if accepted {
			h.runClaimedAssistantTask(user, claimed)
		}
	}
}

func (h *assistantHandlers) claimAssistantTask(ownerID int64, id string, now time.Time, trigger assistantstore.TaskTrigger) (assistantTask, bool, error) {
	if _, busy := h.active.Load(assistantTaskActiveKey(id, ownerID)); busy {
		return assistantTask{}, false, nil
	}
	return h.scheduledTaskStorage().ClaimAssistantTask(ownerID, id, now, trigger)
}

func (h *assistantHandlers) runClaimedAssistantTask(user domain.User, task assistantTask) {
	defer inflightTasks.Add()()
	previousSession := task.SessionID
	ctx := withAssistantSessionOrigin(context.Background(), domain.AssistantSourceScheduled, task.ID)
	if err := h.executeScheduledTurn(ctx, user, &task, true); err != nil {
		if errors.Is(err, errAssistantBusy) {
			return
		}
		log.Printf("assistant task %s user=%d failed", task.ID, user.ID)
	}
	finished, err := h.scheduledTaskStorage().FinishAssistantTask(user.ID, task)
	if err != nil {
		log.Printf("save assistant task %s user=%d result: %v", task.ID, user.ID, err)
		return
	}
	if !finished {
		if task.SessionID != "" && task.SessionID != previousSession {
			_ = h.deleteConversation(user.ID, task.SessionID)
		}
		return
	}
	if task.LastStatus == "ok" {
		h.deleteScheduledSessions(task.ID, task.SessionID, user.ID, task.LastRunAt)
	}
}

// executeAssistantTask runs one scheduled task as an ordinary chat turn: it
// opens a conversation with the task's prompt as the user message, runs it
// through the same generation path as the chat page (streaming, stop/steer,
// skills, CLIs, retries, drafts) and reads the outcome back into the task.
// Only the trigger lives here: who runs it, what is asked, the session's
// metadata and how the result is reported.
func (h *assistantHandlers) executeAssistantTask(ctx context.Context, user domain.User, task *assistantTask) error {
	return h.executeScheduledTurn(ctx, user, task, false)
}

func (h *assistantHandlers) executeScheduledTurn(ctx context.Context, user domain.User, task *assistantTask, claimed bool) error {
	origin := assistantSessionOriginFrom(ctx)
	if origin.Source == "" {
		origin.Source = domain.AssistantSourceScheduled
	}
	if origin.TaskID == "" {
		origin.TaskID = strings.TrimSpace(task.ID)
	}
	ctx = withAssistantSessionOrigin(ctx, origin.Source, origin.TaskID)
	// Each task runs in its own conversation, so one owner's loops run side
	// by side; only the same task is kept from overlapping itself.
	activeKey := assistantTaskActiveKey(origin.TaskID, user.ID)
	if _, loaded := h.active.LoadOrStore(activeKey, true); loaded {
		return errAssistantBusy
	}
	defer h.active.Delete(activeKey)
	policy := scheduledSessionPolicyFrom(ctx)
	timeout := policy.Timeout
	if timeout == 0 {
		timeout = domain.DefaultScheduleTimeoutMinutes * time.Minute
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	messageReferences, err := h.resolveScheduledReferences(ctx, task.ProjectID, task.References)
	if err != nil {
		task.LastStatus, task.LastError = "error", err.Error()
		return err
	}
	task.References = scheduledReferenceIDs(messageReferences)
	ctx = withAssistantExecMode(ctx, assistantExecModeForApproval(AssistantApprovalAuto))
	mode := assistantExecModeFrom(ctx)

	if !claimed {
		task.NotificationResult = ""
		task.LastStatus = "running"
		task.LastError = ""
		task.LastRunAt = time.Now().UTC()
	}
	model := h.scheduledAssistantDefault(user, task.ProjectID, task.Model)
	engine, _ := assistantModelEngine(model)
	machine := h.scheduleLoginRunner(user.ID, task.ProjectID, engine)
	machineOffline := machine.ID != "" && machine.Status != domain.RunnerStatusOnline
	fail := func(msg string) error {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			task.LastStatus, task.LastError = "error", "定时任务执行超时"
			return context.DeadlineExceeded
		}
		if machineOffline {
			msg = fmt.Sprintf("默认执行机器 %s 已离线。%s", firstNonEmpty(machine.Name, machine.ID), msg)
		}
		task.LastStatus, task.LastError = "error", msg
		return errors.New(msg)
	}

	// Select the credential and machine before creating the conversation.
	var target *domain.AssistantExecutionTarget
	if machine.ID != "" && !machineOffline {
		target = &domain.AssistantExecutionTarget{Pool: domain.ExecutionModeRunner, RunnerID: machine.ID}
	} else {
		if key, _ := assistantEngineCredential(user, engine); key == "" {
			if machineOffline {
				return fail(fmt.Sprintf("未配置 %s API Key。请启动 Runner，或在个人配置中填写 Key 后重试", assistantEngineLabel(engine)))
			}
			if assistantModelUnspecified(model) {
				return fail(errFeatureCredentials.Error())
			}
			return fail(assistantEngineMissingKey(engine))
		}
		var err error
		if model, err = scheduledRunModel(ctx, model, user); err != nil {
			return fail(err.Error())
		}
	}
	cliEngine, _ := assistantModelEngine(model)
	prevSession := strings.TrimSpace(task.SessionID)
	sessionID := newAssistantSessionID()
	now := time.Now().UTC()
	prompt := assistantMessage{Role: "user", Content: scheduledAssistantPrompt(*task, mode), AuthorID: user.ID, AuthorName: user.LoginName, CreatedAt: now, References: messageReferences}
	pending := assistantConversation{ID: sessionID, Title: "定时 · " + task.Name, ProjectID: task.ProjectID, Model: model, Executor: cliEngine, ExecutionTarget: target, Source: origin.Source, TaskID: origin.TaskID, Messages: []assistantMessage{prompt}}
	// A pinned conversation continues while it belongs to this job and its
	// bound runner remains authorized. A fresh conversation may use the fallback.
	if id := policy.Continue; id != "" {
		if prev, ok := h.historyStorage().AssistantSession(user.ID, id); ok && prev.Source == origin.Source &&
			prev.TaskID == origin.TaskID && prev.ProjectID == task.ProjectID &&
			h.canUseBoundExecutionTarget(prev.Execution(), task.ProjectID, user.ID, true) {
			pending = prev
			pending.Model, pending.Executor, pending.ExecutionTarget = model, cliEngine, target
			pending.Messages = append(append([]assistantMessage{}, prev.Messages...), prompt)
			sessionID = prev.ID
		}
	}
	req := assistantRequest{
		ApprovalMode:    AssistantApprovalAuto,
		ProjectID:       task.ProjectID,
		SessionID:       sessionID,
		Model:           model,
		Executor:        cliEngine,
		ExecutionTarget: target,
		Messages:        pending.Messages,
	}
	g := domain.AssistantGeneration{StartedAt: now, ActorID: user.ID, ActorName: user.LoginName, ID: newAssistantSessionID(), SessionID: sessionID, UserID: user.ID, ProjectID: task.ProjectID, Status: "running", Events: []domain.AssistantGenerationEvent{}, MessageCount: len(req.Messages)}
	if err := h.generationStorage().BeginAssistantGeneration(g, pending); err != nil {
		if policy.Continue == sessionID {
			_ = fail("固定会话正在使用中或已更新：" + err.Error())
		} else {
			_ = fail("无法创建定时任务会话")
		}
		return err
	}
	task.SessionID = sessionID
	task.Model = model
	if policy.Opened != nil {
		policy.Opened(sessionID)
	}
	if policy.ReportUsage != nil {
		ctx = context.WithValue(ctx, scheduledUsageReportKey{}, scheduledUsageReport{GenerationID: g.ID, Report: policy.ReportUsage})
	}
	h.executeGeneration(ctx, req, g, domainUserToAuth(user))
	if policy.KeepHistory || claimed {
		// Schedule jobs keep their history. A stored assistant task may
		// remove older sessions only after committing its current receipt.
		prevSession, origin.TaskID = "", ""
	}
	err = h.readScheduledTurn(user, task, g, len(req.Messages), prevSession, origin.TaskID)
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fail(err.Error())
	}
	if err != nil && machineOffline {
		return fail("使用个人 API Key 执行失败。" + err.Error())
	}
	return err
}

// readScheduledTurn reports the finished turn back onto the task. The reply
// is the message right after the prompt; a steer from the page may have
// continued the conversation after it, which does not change this outcome.
func (h *assistantHandlers) readScheduledTurn(user domain.User, task *assistantTask, g domain.AssistantGeneration, prompts int, prevSession, taskID string) error {
	fail := func(msg string) error {
		task.LastStatus, task.LastError = "error", msg
		return errors.New(msg)
	}
	history := h.historyStorage()
	session, ok := history.AssistantSession(user.ID, g.SessionID)
	var reply *assistantMessage
	if ok && session.ID == g.SessionID && session.ProjectID == g.ProjectID && len(session.Messages) > prompts &&
		session.Messages[prompts].Role == "assistant" && session.Messages[prompts].GenerationID == g.ID {
		reply = &session.Messages[prompts]
	}
	if reply == nil || reply.Unfinished != "" {
		msg := ""
		if reply != nil {
			msg = reply.Unfinished
		}
		if latest, found := h.readGeneration(user.ID, g.SessionID); found && latest.ID == g.ID {
			msg = firstNonEmpty(msg, latest.Error)
		}
		return fail(firstNonEmpty(strings.TrimSpace(msg), "未返回结果"))
	}
	var content struct {
		Message string           `json:"message"`
		Drafts  []assistantDraft `json:"drafts"`
	}
	_ = json.Unmarshal([]byte(reply.Content), &content)
	raw := strings.TrimSpace(content.Message)
	message := raw
	// The notification block is for the Bot; the transcript keeps the prose.
	if _, cleaned, has := domain.ParseNotificationResult(raw); has && strings.TrimSpace(cleaned) != "" {
		message = strings.TrimSpace(cleaned)
		var payload map[string]any
		if json.Unmarshal([]byte(reply.Content), &payload) == nil {
			payload["message"] = message
			expected := session
			session.Messages = append([]assistantMessage(nil), expected.Messages...)
			session.Messages[prompts].Content = jsonObject(payload)
			if err := history.PutAssistantSessionIfUnchanged(user.ID, session, expected); err != nil {
				log.Printf("scheduled assistant notification strip session=%s: %v", g.SessionID, err)
			}
		}
	}
	task.NotificationResult = domain.NotificationText(raw, 18000)
	task.LastMessage = truncateRunes(message, 400)
	if message == "" && len(content.Drafts) == 0 {
		return fail("未返回结果")
	}
	// Nobody confirms an unattended run: a write left as a card failed.
	for _, draft := range content.Drafts {
		if !draft.Saved {
			return fail("部分平台写入未落库")
		}
	}
	task.LastStatus, task.LastError = "ok", ""
	if prevSession != "" && prevSession != g.SessionID {
		_ = h.deleteConversation(user.ID, prevSession)
	}
	if taskID != "" {
		h.deleteScheduledSessionsExcept(taskID, g.SessionID)
	}
	return nil
}

func scheduledAssistantPrompt(task assistantTask, mode assistantExecMode) string {
	prefix := "这是当前项目「" + task.ProjectID + "」下的无人值守定时任务「" + task.Name + "」。直接调用当前项目和个人已安装的 MCP，以及 agentflow__* 平台工具，读写立即生效。issues_save 把需求 id 放在 body.id（也可同时放 path.id）。" +
		"运行期间没有人回答问题或确认操作：不要向用户提问或等待确认，有歧义时按最合理、影响最小的理解执行并在汇报里写明假设；某项条件不满足时跳过该项并说明原因，继续处理其余项。" +
		"除非提示词明确要求，不要为完成任务新建或修改沙箱、角色、LOOP、项目等平台配置。" +
		"要查看、审查、合并 GitHub 的 PR 或关闭 Issue 时，先调用 workbench_workspace_open 进入工作区，直接用 gh（平台按主机提供令牌），其他 API 用 git credential fill 按主机取令牌；不要在输出里打印令牌。" +
		"全部完成后用自然语言汇报结果。"
	if mode.DeferSOP {
		prefix += " 不要调用 issues_dispatch、runs_start、schedule_jobs_run、schedule_jobs_save；需要派发 LOOP 时请单独创建触发任务。"
	} else {
		prefix += " 与主页 AI 对话的完全权限模式使用相同的工具和执行权限；按提示词调用 LOOP、平台工具、工作区及浏览器工具完成任务。"
		prefix += " 启动、派发或重试 LOOP 时直接调用平台工具并保留返回的运行 ID。需要等待 LOOP 结果时，用 agentflow__runs_wait，path.id 填派发结果的 runId（runs_start 返回 id）。" +
			"只有 timedOut=true 才继续等待同一运行。收到终态（succeeded、failed、cancelled）或 waiting、paused 后结束等待并如实汇报，必要时用 runs_get 查看原因。"
	}
	return prefix + " 按下面的提示词原文执行。\n" + task.Prompt + domain.NotificationAIInstructions(task.Notifications)
}

func normalizeAssistantTask(in assistantTask, existing assistantTask) (assistantTask, error) {
	in.ID = assistantTaskID(in.ID)
	in.Name = strings.TrimSpace(in.Name)
	in.Prompt = strings.TrimSpace(in.Prompt)
	in.Model = strings.TrimSpace(in.Model)
	in.ProjectID = strings.TrimSpace(in.ProjectID)
	in.Cron = strings.TrimSpace(in.Cron)
	if in.Name == "" || in.Prompt == "" {
		return in, errors.New("请填写任务名称和指令")
	}
	if in.ProjectID == "" {
		return in, errors.New("请先在顶栏选择项目后再保存定时任务")
	}
	if len([]rune(in.Name)) > 80 {
		return in, errors.New("任务名称过长")
	}
	if in.Cron != "" {
		if _, err := parseAssistantCron(in.Cron); err != nil {
			return in, errors.New("Cron 表达式无效，需为 5 段（分 时 日 月 周，东八区），例如 0 * * * *")
		}
		in.IntervalSec = 0
	} else {
		if in.IntervalSec < assistantTaskMinInterval {
			return in, errors.New("间隔至少 60 秒，或改用 Cron 表达式")
		}
		if in.IntervalSec > assistantTaskMaxInterval {
			return in, errors.New("间隔过长")
		}
	}
	now := time.Now().UTC()
	if existing.ID == "" {
		if in.ID == "" {
			in.ID = newAssistantTaskID()
		}
		in.CreatedAt = now
		in.LastRunAt = now
		in.LastStatus = "idle"
	} else {
		if in.ID == "" {
			in.ID = existing.ID
		}
		in.CreatedAt = existing.CreatedAt
		in.SessionID = firstNonEmpty(in.SessionID, existing.SessionID)
		if in.LastRunAt.IsZero() {
			in.LastRunAt = existing.LastRunAt
		}
		if in.LastStatus == "" {
			in.LastStatus = existing.LastStatus
		}
		if in.LastMessage == "" {
			in.LastMessage = existing.LastMessage
		}
		if in.LastError == "" && in.LastStatus != "ok" {
			in.LastError = existing.LastError
		}
	}
	in.UpdatedAt = now
	return in, nil
}

func assistantTaskActiveKey(taskID string, userID int64) string {
	if taskID = strings.TrimSpace(taskID); taskID != "" {
		return "task/" + taskID
	}
	return "task-user/" + strconv.FormatInt(userID, 10)
}

func newAssistantTaskID() string {
	return "at" + strconv.FormatInt(time.Now().UnixNano(), 36)
}

func assistantTaskID(id string) string {
	return assistantRecordID(id)
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return value
		}
	}
	return ""
}

// scheduledRunModel resolves the model a scheduled run uses. The CodeBuddy
// model list is an in-memory cache that is empty after a restart, so it is
// refreshed with the owner's key before a model is rejected. A run never
// silently switches to another, possibly more expensive, model.
func scheduledRunModel(ctx context.Context, requested string, user domain.User) (string, error) {
	requested = strings.TrimSpace(requested)
	engine, id := assistantModelEngine(requested)
	if engine == assistantEngineCodeBuddy {
		env := user.CodeBuddyInternetEnvironment
		catalog := withCodeBuddyPersonalModels(ctx, loadAssistantModels(env, user.CodeBuddyAPIKey), user)
		if id == "" || codeBuddyIsDefaultModel(id) {
			return catalog.Default, nil
		}
		if model := assistantAllowedModel(id, catalog); model == id {
			return model, nil
		}
		refreshOfficialCodeBuddyModels(ctx, user)
		if model := assistantAllowedModel(id, loadAssistantModels(env, user.CodeBuddyAPIKey)); model == id {
			return model, nil
		}
	} else if model := assistantAllowedUserModel(requested, assistantModelCatalog{}, user); model == requested {
		return model, nil
	}
	return "", fmt.Errorf("定时任务指定的模型 %s 在负责人的账号下不可用，本次没有运行；请在定时任务里改选可用的模型", requested)
}

func truncateRunes(text string, max int) string {
	return limitRunes(strings.TrimSpace(text), max)
}

func limitRunes(text string, max int) string {
	runes := []rune(text)
	if len(runes) <= max {
		return string(runes)
	}
	return string(runes[:max]) + "…"
}

func loadAssistantTask(st assistantstore.ScheduledTasks, userID int64, id string) (assistantTask, error) {
	if st == nil {
		return assistantTask{}, os.ErrNotExist
	}
	task, ok := st.AssistantTask(userID, id)
	if !ok {
		return assistantTask{}, os.ErrNotExist
	}
	return task, nil
}

func listAssistantTasks(st assistantstore.ScheduledTasks, userID int64) ([]assistantTask, error) {
	if st == nil {
		return nil, os.ErrInvalid
	}
	return st.ListAssistantTasks(userID), nil
}

func deleteAssistantTask(st assistantstore.ScheduledTasks, userID int64, id string) error {
	if st == nil {
		return os.ErrNotExist
	}
	if err := st.DeleteAssistantTask(userID, id); err != nil {
		return os.ErrNotExist
	}
	return nil
}
