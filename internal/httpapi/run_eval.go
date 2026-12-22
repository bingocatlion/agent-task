package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/runeval"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

const (
	runEvalTimeout     = 10 * time.Minute
	runEvalMaxInflight = 2
	runEvalInterrupted = "评测已中断，请重新评测。"
)

func (d *deps) runEvaluations() runstore.Evaluations {
	if d.evaluations != nil {
		return d.evaluations
	}
	return d.repo.RunsRepo
}

var errEvalStoreUnavailable = HTTPError{Status: http.StatusServiceUnavailable, Message: "评测存储不可用"}

func (h *runsHandlers) evaluationStore() runstore.EvaluationHTTP {
	if h.fixedExecution {
		return nil
	}
	if h.runHTTP != nil {
		selected, _ := h.runHTTP.(runstore.EvaluationHTTP)
		return selected
	}
	if h.evaluations == nil && h.repo == nil {
		return nil
	}
	selected, _ := h.runEvaluations().(runstore.EvaluationHTTP)
	return selected
}

func (h *runsHandlers) authorizedEvaluation(c *gin.Context, write bool) (runstore.EvaluationHTTP, runstore.Access, bool) {
	var scope runstore.Access
	store := h.evaluationStore()
	if store == nil {
		respond(c, errEvalStoreUnavailable)
		return nil, scope, false
	}
	if cached, exists := c.Get(runAccessContextKey); exists {
		if scope, valid := cached.(runstore.Access); valid {
			return store, scope, true
		}
	}
	scope, found, err := h.runAccessStore().RunAccess(c.Param("id"))
	if err != nil {
		respond(c, err)
		return nil, scope, false
	}
	if !found {
		c.JSON(http.StatusNotFound, gin.H{"error": "run not found"})
		return nil, scope, false
	}
	return store, scope, h.authorizeStoredRun(c, scope, write, false)
}

func readEvaluationRun(c *gin.Context, store runstore.EvaluationHTTP, scope runstore.Access) (domain.Run, bool) {
	run, err := store.ReadEvaluationRun(scope.ID)
	if err != nil {
		respond(c, err)
		return run, false
	}
	if run.ID != scope.ID {
		c.JSON(http.StatusNotFound, gin.H{"error": "run not found"})
		return run, false
	}
	rawScope := strings.TrimSpace(run.ExecutionContext.ProjectID)
	personal := run.Kind == domain.RunKindWorkspace && rawScope == ""
	if personal != scope.PersonalWorkspace || rawScope != "" && rawScope != scope.ProjectID ||
		scope.ProjectID == "" && run.ExecutionContext.ResponsibleUserID != scope.ResponsibleUserID {
		c.JSON(http.StatusForbidden, gin.H{"error": "运行的项目或访问权限已变更"})
		return run, false
	}
	// Older runs may inherit the scope from their original Issue.
	run.ExecutionContext.ProjectID = scope.ProjectID
	return run, true
}

func (h *runsHandlers) evaluationPolicy(projectID string) (domain.RunEvalPolicy, error) {
	var settings any = h.projectSettings
	if settings == nil && h.repo != nil {
		settings = h.repo.ProjectsRepo
	}
	policies, ok := settings.(projectstore.EvaluationPolicies)
	if !ok {
		return domain.RunEvalPolicy{}, errEvalStoreUnavailable
	}
	policy, err := policies.ReadRunEvalPolicy(projectID)
	return domain.EffectiveRunEvalPolicy(policy), err
}

type runEvalExecFunc func(ctx context.Context, rec domain.RunEvalRecord, run domain.Run, user domain.User, emit func(string, any)) (domain.RunEvalResult, error)

type runEvalJobEvent struct {
	Seq     int
	Type    string
	Payload any
}

type runEvalJob struct {
	runID  string
	evalID string
	mu     sync.Mutex
	seq    int
	events []runEvalJobEvent
	subs   map[chan runEvalJobEvent]struct{}
	cancel context.CancelFunc
	done   chan struct{}
}

type runEvalHub struct {
	mu     sync.Mutex
	jobs   map[string]*runEvalJob
	tokens chan struct{}
}

var (
	runEvalExecMu       sync.Mutex
	runEvalExecOverride runEvalExecFunc
)

func setRunEvalExecForTest(fn runEvalExecFunc) {
	runEvalExecMu.Lock()
	runEvalExecOverride = fn
	runEvalExecMu.Unlock()
}

func currentRunEvalExec() runEvalExecFunc {
	runEvalExecMu.Lock()
	defer runEvalExecMu.Unlock()
	if runEvalExecOverride != nil {
		return runEvalExecOverride
	}
	return nil
}

func newRunEvalHub() *runEvalHub {
	return &runEvalHub{jobs: map[string]*runEvalJob{}, tokens: make(chan struct{}, runEvalMaxInflight)}
}

func (h *runsHandlers) evalHub() *runEvalHub {
	if h.evalJobs == nil {
		h.evalJobs = newRunEvalHub()
	}
	return h.evalJobs
}

func (h *runsHandlers) startRunEval(c *gin.Context) {
	store, scope, allowed := h.authorizedEvaluation(c, true)
	if !allowed {
		return
	}
	run, ok := readEvaluationRun(c, store, scope)
	if !ok {
		return
	}
	if !domain.TerminalRunStatus(run.Status) {
		c.JSON(http.StatusConflict, map[string]string{"error": "请等 LOOP 跑完后再评测"})
		return
	}
	current, loggedIn := h.requestUser(c.Request, true)
	if !loggedIn || current == nil {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后评测"})
		return
	}
	account, supported := h.accountStorage().(accountstore.EvaluationAccounts)
	if !supported {
		respond(c, errEvalStoreUnavailable)
		return
	}
	user, found, err := account.ReadRunEvalAccount(current.ID)
	if err != nil {
		respond(c, err)
		return
	}
	if !found || user.ID != current.ID {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "当前用户不可用"})
		return
	}
	var req struct {
		Model string `json:"model"`
	}
	if c.Request.ContentLength != 0 && !decode(c, &req) {
		return
	}
	model, err := resolveFeatureModel(user, req.Model)
	if err != nil {
		c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	policy, err := h.evaluationPolicy(scope.ProjectID)
	if err != nil {
		respond(c, err)
		return
	}
	rec := domain.RunEvalRecord{
		ID:        "eval-" + randomID(),
		RunID:     run.ID,
		Status:    domain.RunEvalRunning,
		Model:     model,
		Policy:    policy,
		CreatedBy: user.ID,
		CreatedAt: time.Now().UTC(),
	}
	started, err := store.StartRunEval(rec, rec.CreatedAt.Add(-runEvalTimeout), runEvalInterrupted)
	if err != nil {
		respond(c, err)
		return
	}
	if !started {
		c.JSON(http.StatusConflict, map[string]string{"error": "这次运行已有评测在进行"})
		return
	}
	h.launchRunEval(rec, run, user)
	c.JSON(http.StatusAccepted, rec)
}

func (h *runsHandlers) getRunEval(c *gin.Context) {
	store, scope, allowed := h.authorizedEvaluation(c, false)
	if !allowed {
		return
	}
	rec, found, err := store.ReadLatestRunEval(scope.ID)
	if err != nil {
		respond(c, err)
		return
	}
	if !found {
		rec, found, err = store.ReadRunEvalForRun(scope.ID, domain.SOPDetectionEvalID(scope.ID))
		if err != nil {
			respond(c, err)
			return
		}
		found = found && rec.Status != domain.RunEvalRunning
	}
	if found {
		c.JSON(http.StatusOK, rec)
		return
	}
	c.JSON(http.StatusOK, gin.H{"runId": scope.ID, "status": ""})
}

func (h *runsHandlers) listRunEvals(c *gin.Context) {
	store, scope, allowed := h.authorizedEvaluation(c, false)
	if !allowed {
		return
	}
	records, err := store.ReadRunEvals(scope.ID)
	if err != nil {
		respond(c, err)
		return
	}
	c.JSON(http.StatusOK, records)
}

func (h *runsHandlers) streamRunEval(c *gin.Context) {
	store, scope, allowed := h.authorizedEvaluation(c, false)
	if !allowed {
		return
	}
	id := scope.ID
	hub := h.evalHub()
	hub.mu.Lock()
	job := hub.jobs[id]
	hub.mu.Unlock()
	if job == nil {
		rec, found, err := store.ReadLatestRunEval(id)
		if err != nil {
			respond(c, err)
			return
		}
		if found {
			// The job may live in another API process. A recent running
			// record is still active even when this process has no progress.
			if rec.Status == domain.RunEvalRunning && time.Since(rec.CreatedAt) >= runEvalTimeout {
				stored, _, err := store.FinishRunEval(id, rec.ID, nil, runEvalInterrupted)
				if err != nil {
					respond(c, err)
					return
				}
				if stored.ID == "" {
					c.JSON(http.StatusNotFound, map[string]string{"error": "eval not found"})
					return
				}
				rec = stored
			}
			c.Header("Content-Type", "text/event-stream; charset=utf-8")
			c.Status(http.StatusOK)
			writeSSE(c, "done", rec)
			return
		}
		c.JSON(http.StatusNotFound, map[string]string{"error": "eval not found"})
		return
	}
	ch, replay := job.subscribe()
	defer job.unsubscribe(ch)
	c.Header("Content-Type", "text/event-stream; charset=utf-8")
	c.Header("Cache-Control", "no-cache")
	c.Header("Connection", "keep-alive")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	stillAllowed := h.runTransferAccess(c.Request, id, "")
	access := time.NewTicker(runTransferAccessInterval)
	defer access.Stop()
	for _, ev := range replay {
		if !stillAllowed() {
			return
		}
		writeSSE(c, ev.Type, ev.Payload)
		if ev.Type == "done" || ev.Type == "error" {
			return
		}
	}
	notify := c.Request.Context().Done()
	for {
		select {
		case <-notify:
			return
		case <-access.C:
			if !stillAllowed() {
				return
			}
		case ev, ok := <-ch:
			if !ok || !stillAllowed() {
				return
			}
			writeSSE(c, ev.Type, ev.Payload)
			if ev.Type == "done" || ev.Type == "error" {
				return
			}
		}
	}
}

func writeSSE(c *gin.Context, event string, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		return
	}
	fmt.Fprintf(c.Writer, "event: %s\ndata: %s\n\n", event, raw)
	if f, ok := c.Writer.(http.Flusher); ok {
		f.Flush()
	}
}

func (h *runsHandlers) applyRunEval(c *gin.Context) {
	store, scope, allowed := h.authorizedEvaluation(c, true)
	if !allowed {
		return
	}
	run, ok := readEvaluationRun(c, store, scope)
	if !ok {
		return
	}
	id := scope.ID
	if _, loggedIn := h.requestUser(c.Request, true); !loggedIn {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后再应用评测建议"})
		return
	}
	var req struct {
		EvalID            string   `json:"evalId"`
		RecommendationIDs []string `json:"recommendationIds"`
	}
	if !decode(c, &req) {
		return
	}
	var rec domain.RunEvalRecord
	var found bool
	var err error
	if req.EvalID == "" {
		rec, found, err = store.ReadLatestRunEval(id)
	} else {
		rec, found, err = store.ReadRunEvalForRun(id, req.EvalID)
	}
	if err != nil {
		respond(c, err)
		return
	}
	if !found {
		c.JSON(http.StatusNotFound, map[string]string{"error": "eval not found"})
		return
	}
	if rec.Status != domain.RunEvalSucceeded {
		c.JSON(http.StatusConflict, map[string]string{"error": "评测尚未完成"})
		return
	}
	wanted := map[string]bool{}
	for _, item := range req.RecommendationIDs {
		wanted[strings.TrimSpace(item)] = true
	}
	if len(wanted) == 0 {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "请选择要应用的建议"})
		return
	}
	allowPlatform := !h.authRequired() || h.isPlatformAdmin(c.Request)
	var results []domain.RunEvalRecommendation
	for _, item := range rec.Result.Recommendations {
		if !wanted[item.ID] {
			continue
		}
		if item.Status == domain.RunEvalRecApplied {
			continue
		}
		if !item.Applyable() {
			item.ApplyError = "这条建议只能查看，不能一键应用"
			results = append(results, item)
			continue
		}
		applied, err := h.applyAuthorizedRecommendation(run, scope.ProjectID, allowPlatform, item)
		if err != nil {
			item.ApplyError = err.Error()
			results = append(results, item)
			continue
		}
		now := time.Now().UTC()
		applied.Status = domain.RunEvalRecApplied
		applied.AppliedAt = &now
		applied.ApplyError = ""
		results = append(results, applied)
	}
	if len(results) > 0 {
		stored, err := store.SaveRunEvalRecommendationResults(id, rec.ID, results)
		if err != nil {
			respond(c, err)
			return
		}
		if stored.ID == "" {
			c.JSON(http.StatusNotFound, map[string]string{"error": "eval not found"})
			return
		}
		rec = stored
	}
	c.JSON(http.StatusOK, rec)
}

func (h *runsHandlers) launchRunEval(rec domain.RunEvalRecord, run domain.Run, user domain.User) {
	hub := h.evalHub()
	ctx, cancel := context.WithTimeout(context.Background(), runEvalTimeout)
	job := &runEvalJob{
		runID:  rec.RunID,
		evalID: rec.ID,
		subs:   map[chan runEvalJobEvent]struct{}{},
		cancel: cancel,
		done:   make(chan struct{}),
	}
	hub.mu.Lock()
	if old := hub.jobs[rec.RunID]; old != nil && old.cancel != nil {
		old.cancel()
	}
	hub.jobs[rec.RunID] = job
	hub.mu.Unlock()
	go h.runEvalJob(ctx, job, rec, run, user)
}

func (h *runsHandlers) runEvalJob(ctx context.Context, job *runEvalJob, rec domain.RunEvalRecord, run domain.Run, user domain.User) {
	defer close(job.done)
	defer func() {
		hub := h.evalHub()
		hub.mu.Lock()
		if hub.jobs[job.runID] == job {
			delete(hub.jobs, job.runID)
		}
		hub.mu.Unlock()
	}()
	hub := h.evalHub()
	emit := func(event string, payload any) { job.publish(event, payload) }
	emitRunEvalStage(emit, "queued", "评测已提交，正在等待执行")
	select {
	case hub.tokens <- struct{}{}:
		defer func() { <-hub.tokens }()
	case <-ctx.Done():
		h.finishRunEval(job, rec, nil, "评测排队超时")
		return
	}
	emitRunEvalStage(emit, "collecting", "正在整理本次 LOOP 轨迹")
	exec := currentRunEvalExec()
	if exec == nil {
		exec = h.executeRunEval
	}
	result, err := exec(ctx, rec, run, user, emit)
	if err != nil {
		h.finishRunEval(job, rec, nil, err.Error())
		return
	}
	h.finishRunEval(job, rec, &result, "")
}

func (h *runsHandlers) executeRunEval(ctx context.Context, rec domain.RunEvalRecord, run domain.Run, user domain.User, emit func(string, any)) (domain.RunEvalResult, error) {
	facts, err := h.evaluationFacts(run)
	if err != nil {
		return domain.RunEvalResult{}, err
	}
	saved, err := h.evaluationStore().SaveRunEvalFacts(rec.RunID, rec.ID, facts)
	if err != nil {
		return domain.RunEvalResult{}, err
	}
	if !saved {
		return domain.RunEvalResult{}, errors.New(runEvalInterrupted)
	}
	system, prompt := runeval.BuildPrompt(rec.Policy, facts)
	emitRunEvalStage(emit, "evaluating", "正在用 "+rec.Model+" 分析并评分")
	raw, _, err := runAssistantCLI(ctx, assistantCLIRequest{Prompt: prompt, Model: rec.Model, SystemPrompt: system, UserID: user.ID, ReviewOnly: true}, user, nil)
	if err != nil {
		return domain.RunEvalResult{}, err
	}
	emitRunEvalStage(emit, "validating", "正在校验评分并保存报告")
	result, err := runeval.ParseModelResult(raw, rec.Policy)
	if err != nil {
		return domain.RunEvalResult{}, err
	}
	return result, nil
}

func emitRunEvalStage(emit func(string, any), stage, text string) {
	emit("thought", map[string]string{"kind": "thinking", "stage": stage, "text": text})
}

func (h *runsHandlers) finishRunEval(job *runEvalJob, rec domain.RunEvalRecord, result *domain.RunEvalResult, failure string) {
	stored, applied, err := h.evaluationStore().FinishRunEval(rec.RunID, rec.ID, result, failure)
	switch {
	case err != nil:
		log.Printf("run eval persist outcome %s: %v", rec.ID, err)
		job.publish("error", map[string]string{"error": err.Error()})
	case stored.ID == "":
		job.publish("error", map[string]string{"error": "评测记录已删除"})
	case applied && result == nil:
		job.publish("error", map[string]string{"error": failure})
	default:
		job.publish("done", stored)
	}
}

func (j *runEvalJob) publish(event string, payload any) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.seq++
	item := runEvalJobEvent{Seq: j.seq, Type: event, Payload: payload}
	j.events = append(j.events, item)
	for ch := range j.subs {
		select {
		case ch <- item:
		default:
		}
	}
}

func (j *runEvalJob) subscribe() (chan runEvalJobEvent, []runEvalJobEvent) {
	ch := make(chan runEvalJobEvent, 16)
	j.mu.Lock()
	defer j.mu.Unlock()
	j.subs[ch] = struct{}{}
	return ch, append([]runEvalJobEvent(nil), j.events...)
}

func (j *runEvalJob) unsubscribe(ch chan runEvalJobEvent) {
	j.mu.Lock()
	defer j.mu.Unlock()
	delete(j.subs, ch)
	close(ch)
}
