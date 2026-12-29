package httpapi

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	stdsync "sync"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/gitwork"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gin-gonic/gin"
)

// CLI Runner connection API (cli-connect.md).
//
// Runner-agent endpoints authenticate with their own credentials and are
// therefore exempt from user access auth: register uses the shared bootstrap
// token, everything else uses the runner's session token. Management
// endpoints (list runners, create/cancel tasks) stay behind user auth.
//
// Task reliability never depends on a live connection: the task table is the
// queue, the long poll is only a wakeup path, and WebSocket is the low-latency
// control path.
//
// 路由（gin 注册，供 server.go 参考）：
//
// 管理面（userAccessAuth 保护）:
//
//	g.GET("/api/runners", h.runners)
//	g.POST("/api/runners/register", h.runnerRegister)
//	g.POST("/api/runners/deregister", h.runnerDeregister)
//	g.POST("/api/runners/disconnect", h.runnerDisconnect)
//	g.POST("/api/runners/bind-codes", h.issueRunnerBindCode)
//	g.GET("/api/runners/default", h.runnerDefault)
//	g.DELETE("/api/runners/:id", h.runnerRemove)
//	g.PUT("/api/runners/default", h.runnerDefaultSet)
//	g.PUT("/api/runners/runtimes", h.runnerRuntimeStatus)
//	g.POST("/api/runners/runtimes", h.runnerRuntimeStatus)
//	g.GET("/api/runners/tasks", h.runnerTasksCollection)
//	g.POST("/api/runners/tasks", h.runnerTasksCollection)
//	g.POST("/api/runners/tasks/claim", h.runnerTaskClaim)
//	g.GET("/api/runners/tasks/:id", h.runnerTaskGet)
//	g.POST("/api/runners/tasks/:id/cancel", h.runnerTaskCancel)
//	g.GET("/api/runners/tasks/:id/events", h.runnerTaskEventsOut)
//	g.POST("/api/runners/tasks/:id/events", h.runnerTaskEventsIngest)
//	g.POST("/api/runners/tasks/:id/start", h.runnerTaskStart)
//	g.POST("/api/runners/tasks/:id/lease/renew", h.runnerTaskLeaseRenew)
//	g.POST("/api/runners/tasks/:id/complete", h.runnerTaskComplete)
//	g.GET("/api/runners/tasks/:id/control", h.runnerTaskControl)
//
// 机器面 /runners/*（豁免 userAccessAuth，runner 使用自有凭证）:
//
//	g.GET("/runners/install.sh", serveBindCLIScript)（定义在 server.go）
//	g.GET("/runners/agentflow-runner", serveRunnerBinary)
//	g.GET("/runners/health", h.health)（定义在 server.go）
//	g.POST("/runners/register", h.runnerRegister)
//	g.POST("/runners/deregister", h.runnerDeregister)
//	g.POST("/runners/disconnect", h.runnerDisconnect)
//	g.POST("/runners/heartbeat", h.runnerHeartbeat)
//	g.POST("/runners/tasks/claim", h.runnerTaskClaim)
//	g.POST("/runners/tasks/:id/start", h.runnerTaskStart)
//	g.POST("/runners/tasks/:id/lease/renew", h.runnerTaskLeaseRenew)
//	g.POST("/runners/tasks/:id/events", h.runnerTaskEventsIngest)
//	g.POST("/runners/tasks/:id/complete", h.runnerTaskComplete)
//	g.GET("/runners/tasks/:id/control", h.runnerTaskControl)

const (
	runnerLongPollDefault    = 30 * time.Second
	runnerDBPollDefault      = time.Second
	runnerOfflineThreshold   = 90 * time.Second
	runnerTaskLeaseTTL       = 120 * time.Second
	runnerSweepInterval      = 15 * time.Second
	runnerSessionTokenPrefix = "afr_"
	runnerSessionTTL         = 30 * 24 * time.Hour
)

type runnersHandlers struct {
	*deps
	nativeGitCheckout nativeGitCheckoutAuthority
	nativeRunnerAuto  bool
	taskStore         runnertaskstore.Store
	runnerWaiters     *runnerWaiterRegistry
	runnerControls    *runnerControlHub
	assistant         *assistantHandlers
	runnerBindMu      stdsync.Mutex
	runnerBindCodes   map[string]runnerBindCode
}

func (h *runnersHandlers) runnerPreferences() runnerstore.Preferences {
	if h.fixedExecution {
		if h.runnerTeamStore != nil {
			return h.runnerTeamStore
		}
		preferences, _ := h.runnerProjectStore.(runnerstore.Preferences)
		return preferences
	}
	return h.runnerTeamAccess()
}

func (h *runnersHandlers) runnerAutoAvailable() bool {
	return h.nativeRunnerAuto || h.engine.ProjectAutoRunnerAvailable()
}

func (d *deps) runnerRegistry() runnerstore.Registry {
	if d.runnerStore != nil {
		return d.runnerStore
	}
	return d.repo.RunnersRepo
}

// ---------- waiter registry ----------

// runnerWaiterRegistry wakes long-polling runners when a task may have become
// claimable. Notify is only "there might be work": the DB claim is still the
// single source of truth, so a lost or spurious wakeup is harmless.
type runnerWaiterRegistry struct {
	mu      stdsync.Mutex
	nextID  int64
	waiters map[int64]*runnerWaiter
}

type runnerWaiter struct {
	id        int64
	providers []string
	ch        chan struct{}
}

func newRunnerWaiterRegistry() *runnerWaiterRegistry {
	return &runnerWaiterRegistry{waiters: map[int64]*runnerWaiter{}}
}

func (r *runnerWaiterRegistry) register(providers []string) *runnerWaiter {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.nextID++
	w := &runnerWaiter{id: r.nextID, providers: providers, ch: make(chan struct{}, 1)}
	r.waiters[w.id] = w
	return w
}

func (r *runnerWaiterRegistry) unregister(w *runnerWaiter) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.waiters, w.id)
}

func (r *runnerWaiterRegistry) notify(providers []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, w := range r.waiters {
		if !w.accepts(providers) {
			continue
		}
		select {
		case w.ch <- struct{}{}:
		default:
		}
	}
}

// accepts reports whether any of providers matches one the waiter is polling
// for, compared case-insensitively.
func (w *runnerWaiter) accepts(providers []string) bool {
	return slices.ContainsFunc(providers, func(p string) bool {
		return slices.ContainsFunc(w.providers, func(v string) bool { return strings.EqualFold(v, p) })
	})
}

// ---------- background sweeper ----------

// startRunnerSweeper recovers tasks whose lease expired (runner slept or
// crashed) and marks silent runners offline. Both thresholds follow the
// defaults recommended in cli-connect.md.
func (h *runnersHandlers) startRunnerSweeper(ctx context.Context) {
	go func() {
		ticker := time.NewTicker(runnerSweepInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			now := time.Now().UTC()
			h.runnerRegistry().MarkOfflineRunners(runnerOfflineThreshold, now)
			if h.engine == nil {
				// The separate native Worker owns task lease recovery.
				continue
			}
			recovered, err := h.taskStore.ExpireRunnerTasks(now)
			if err != nil {
				continue
			}
			for _, task := range recovered {
				h.engine.NotifyRunnerTaskChanged(task.ID)
			}
		}
	}()
}

// ---------- authentication ----------

func runnerBootstrapToken() string {
	return strings.TrimSpace(os.Getenv("AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN"))
}

func constantTimeEqual(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

// runnerFromSession resolves the Bearer session token issued at registration.
func (h *runnersHandlers) runnerFromSession(r *http.Request) (domain.Runner, bool) {
	raw, ok := bearerToken(r)
	if !ok || !strings.HasPrefix(raw, runnerSessionTokenPrefix) {
		return domain.Runner{}, false
	}
	sum := sha256.Sum256([]byte(raw))
	return h.runnerRegistry().RunnerSessionByHash(hex.EncodeToString(sum[:]))
}

// runnerSessionAuth resolves the runner session for task-plane handlers and
// writes the 401 response when the credential is missing or invalid.
func (h *runnersHandlers) runnerSessionAuth(c *gin.Context) (domain.Runner, bool) {
	runner, ok := h.runnerFromSession(c.Request)
	if !ok {
		writeInvalidRunnerSession(c)
	}
	return runner, ok
}

func writeInvalidRunnerSession(c *gin.Context) {
	c.Header("WWW-Authenticate", `Bearer realm="AgentFlow Runner"`)
	c.JSON(http.StatusUnauthorized, map[string]string{"error": "invalid runner session"})
}

func newRunnerSessionToken() (string, string, error) {
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", "", err
	}
	plain := runnerSessionTokenPrefix + base64.RawURLEncoding.EncodeToString(raw)
	sum := sha256.Sum256([]byte(plain))
	return plain, hex.EncodeToString(sum[:]), nil
}

// ---------- management endpoints ----------

// 路由: g.GET("/api/runners", h.runners)
func (h *runnersHandlers) runners(c *gin.Context) {
	projectID := strings.TrimSpace(c.Query("projectId"))
	mine := strings.TrimSpace(c.Query("mine")) == "1"
	if h.fixedExecution && projectID != "" && !h.requireProjectReader(c, projectID) {
		return
	}
	user, signedIn := h.requestUser(c.Request, true)
	if !mine && projectID == "" && (!signedIn || h.isPlatformAdmin(c.Request)) {
		list := domain.PublicRunners(h.runnerProjectAccess().Runners())
		if !signedIn {
			for i := range list {
				list[i].SharedProjectIDs = nil
				list[i].LoginModels = nil
			}
		}
		c.JSON(http.StatusOK, list)
		return
	}
	if !signedIn {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录后查看执行机器"})
		return
	}
	if mine {
		projectID = ""
	}
	list := h.runnerProjectAccess().RunnersForUser(user.ID, projectID)
	var loads map[string]domain.RunnerLoad
	if mine || projectID != "" {
		ids := make([]string, 0, len(list))
		for _, runner := range list {
			ids = append(ids, runner.ID)
		}
		var err error
		if h.fixedExecution {
			loads, err = h.runHTTPStorage().(runstore.FixedRunnerLoadReader).FixedRunnerLoads(c.Request.Context(), ids)
		} else {
			loads, err = h.admissionStorage().RunnerLoadSnapshots(ids)
		}
		if err != nil {
			respond(c, err)
			return
		}
	}
	for i := range list {
		list[i].Runner = runnerViewForUser(list[i].Runner, user.ID)
		if load, ok := loads[list[i].ID]; ok {
			list[i].Load = &load
		}
	}
	c.JSON(http.StatusOK, list)
}

func runnerViewForUser(runner domain.Runner, userID int64) domain.Runner {
	runner = domain.PublicRunner(runner)
	if userID > 0 && runner.OwnerUserID == userID {
		for provider, models := range runner.LoginModels {
			runner.LoginModels[provider] = runnerLoginModelsWithEfforts(provider, models)
		}
		return runner
	}
	runner.SharedProjectIDs = nil
	runner.LoginModels = nil
	runner.Labels = nil
	for i := range runner.Runtimes {
		runner.Runtimes[i].BinaryPath = ""
		runner.Runtimes[i].AuthMode = domain.RuntimeAuthPersonal
	}
	return runner
}

// runnerDefault returns the user's default execution machine (执行机器).
// 路由: g.GET("/api/runners/default", h.runnerDefault)
func (h *runnersHandlers) runnerDefault(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后管理执行机器"})
		return
	}
	projectID := strings.TrimSpace(c.Query("projectId"))
	if h.fixedExecution && projectID != "" && !h.requireProjectReader(c, projectID) {
		return
	}
	preferences := h.runnerPreferences()
	var defaults runnerstore.RunnerDefaults
	if c.Query("conversation") == "1" {
		defaults = preferences.ResolveConversationRunnerDefaults(user.ID, projectID)
	} else {
		defaults = preferences.ResolveRunnerDefaults(user.ID, projectID)
	}
	runner := defaults.Runner
	result := map[string]any{
		"runnerId": runner.ID,
		"runner":   runnerViewForUser(runner, user.ID),
		"online":   runner.Status == domain.RunnerStatusOnline,
		// minRunnerVersion lets the runners page disable「设为默认」with the
		// same rule PUT /api/runners/default enforces.
		"minRunnerVersion":                  domain.RunnerVersionDefaultSelection,
		"minPrivilegedSandboxRunnerVersion": domain.RunnerVersionPrivilegedSandbox,
	}
	if h.fixedExecution {
		result["executionMode"] = "fixed-runner"
		result["runnerAutoAssignmentEnabled"] = h.runnerAutoAvailable()
	} else {
		platform, err := h.platformRunnerStatus(c.Request.Context(), projectID, h.isPlatformAdmin(c.Request))
		if err != nil {
			respond(c, err)
			return
		}
		result["cloudPool"] = gin.H{"configured": platform.CloudPool, "online": platform.CloudPoolOnline}
		result["platformRunner"] = platform
	}
	if projectID != "" {
		result["personalRunnerId"] = defaults.PersonalRunnerID
		result["projectRunnerId"] = defaults.ProjectRunnerID
		result["projectRunnerMode"] = defaults.ProjectRunnerMode
	}
	c.JSON(http.StatusOK, result)
}

func (h *runnersHandlers) platformRunnerStatus(ctx context.Context, projectID string, canEdit bool) (domain.PlatformRunnerStatus, error) {
	admission := h.admissionStorage()
	loads, err := admission.LoadSnapshots(nil)
	if err != nil {
		return domain.PlatformRunnerStatus{}, err
	}
	settings := admission.PlatformRunnerSettings()
	allowed, err := settings.PlatformRunnerPrivilegedSandbox(ctx)
	if err != nil {
		return domain.PlatformRunnerStatus{}, err
	}
	load := loads[runstore.PlatformAdmissionBucketKey]
	status := domain.PlatformRunnerStatus{
		Name: domain.PlatformRunnerName, Status: domain.RunnerStatusOffline,
		RunLimit: settings.PlatformRunnerRunLimit(), CanEditLimit: canEdit, Load: &load,
		AllowPrivilegedSandbox: allowed,
	}
	if h.engine != nil {
		status.CloudPool, status.CloudPoolOnline = h.engine.CloudPoolStatus()
		if h.engine.PlatformRunnerOnline(projectID) {
			status.Status = domain.RunnerStatusOnline
		}
	}
	return status, nil
}

// 路由: g.PUT("/api/runners/:id/shared-projects", h.runnerSharedProjectsSet)
func (h *runnersHandlers) runnerSharedProjectsSet(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusUnauthorized, gin.H{"error": "请先登录后管理执行机器"})
		return
	}
	var input struct {
		ProjectIDs []string `json:"projectIds"`
	}
	if !decode(c, &input) {
		return
	}
	if input.ProjectIDs == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "请提供 projectIds，空数组表示取消共享"})
		return
	}
	if h.executionProjectID != "" && (len(input.ProjectIDs) != 1 || input.ProjectIDs[0] != h.executionProjectID) {
		c.JSON(http.StatusForbidden, gin.H{"error": "request is outside the authorized execution project"})
		return
	}
	id := strings.TrimSpace(c.Param("id"))
	if err := h.runnerProjectAccess().SetRunnerSharedProjects(id, user.ID, input.ProjectIDs); err != nil {
		if errors.Is(err, runnerstore.ErrProjectDenied) {
			c.JSON(http.StatusForbidden, gin.H{"error": "只能共享给你有写权限的项目"})
			return
		}
		runnerPreferenceError(c, err)
		return
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

func runnerPreferenceError(c *gin.Context, err error) {
	if _, ok := apperr.As(err); ok {
		respond(c, err)
		return
	}
	switch {
	case errors.Is(err, runnerstore.ErrNotFound):
		c.JSON(http.StatusNotFound, gin.H{"error": "执行机器不存在"})
	case errors.Is(err, runnerstore.ErrShareForbidden), errors.Is(err, runnerstore.ErrProjectDenied), errors.Is(err, runnerstore.ErrPersonalSelection):
		c.JSON(http.StatusForbidden, gin.H{"error": err.Error()})
	default:
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	}
}

// runnerRemove unbinds one of the caller's own offline machines, for a machine
// that is gone for good and can no longer deregister itself.
// 路由: g.DELETE("/api/runners/:id", h.runnerRemove)
func (h *runnersHandlers) runnerRemove(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后管理执行机器"})
		return
	}
	runner, found := h.runnerRegistry().Runner(strings.TrimSpace(c.Param("id")))
	if !found {
		c.JSON(http.StatusOK, map[string]bool{"ok": true})
		return
	}
	if runner.OwnerUserID != user.ID {
		c.JSON(http.StatusForbidden, map[string]string{"error": "只能移除自己绑定的执行机器"})
		return
	}
	if runner.Status == domain.RunnerStatusOnline {
		c.JSON(http.StatusConflict, map[string]string{"error": "机器在线，请先在该机器上执行卸载命令，或停止后再移除"})
		return
	}
	if err := h.runnerRegistry().DeregisterRunner(runner.ID, time.Now().UTC()); err != nil && !errors.Is(err, runnerstore.ErrNotFound) {
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

// runnerRunLimitSet sets how many top-level LOOP runs one of the caller's own
// machines may hold at once. 0 sets unlimited mode.
// 路由: g.PUT("/api/runners/:id/run-limit", h.runnerRunLimitSet)
func (h *runnersHandlers) runnerRunLimitSet(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后管理执行机器"})
		return
	}
	var input struct {
		RunLimit *int `json:"runLimit"`
	}
	if !decode(c, &input) {
		return
	}
	if input.RunLimit == nil || *input.RunLimit < 0 {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "runLimit 需为非负整数，0 表示不限制"})
		return
	}
	registry := h.runnerRegistry()
	runner, found := registry.Runner(strings.TrimSpace(c.Param("id")))
	if !found {
		c.JSON(http.StatusNotFound, map[string]string{"error": "执行机器不存在"})
		return
	}
	if runner.OwnerUserID == 0 || runner.OwnerUserID != user.ID {
		c.JSON(http.StatusForbidden, map[string]string{"error": "只能设置自己绑定的执行机器"})
		return
	}
	store, ok := registry.(runnerstore.OwnedRunLimitWriter)
	if !ok {
		fixedExecutionUnavailable(c)
		return
	}
	if err := store.SetOwnedRunnerRunLimit(c.Request.Context(), runner.ID, user.ID, *input.RunLimit); err != nil {
		if errors.Is(err, runnerstore.ErrNotFound) {
			c.JSON(http.StatusNotFound, map[string]string{"error": "执行机器不存在"})
			return
		}
		if errors.Is(err, runnerstore.ErrShareForbidden) {
			c.JSON(http.StatusForbidden, map[string]string{"error": "只能设置自己绑定的执行机器"})
			return
		}
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if h.engine != nil && (*input.RunLimit == 0 || (runner.RunLimit > 0 && *input.RunLimit > runner.RunLimit)) {
		h.engine.PromoteQueuedRunsAsync()
	}
	runner, _ = registry.Runner(runner.ID)
	c.JSON(http.StatusOK, domain.PublicRunner(runner))
}

func (h *runnersHandlers) platformRunnerRunLimitSet(c *gin.Context) {
	if !h.platformAdminWrite(c) {
		return
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusForbidden, gin.H{"error": "只有平台管理员可以执行该操作"})
		return
	}
	var input struct {
		RunLimit *int `json:"runLimit"`
	}
	if !decode(c, &input) {
		return
	}
	if input.RunLimit == nil || *input.RunLimit < 0 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "runLimit 需为非负整数，0 表示不限制"})
		return
	}
	settings := h.admissionStorage().PlatformRunnerSettings()
	previous := settings.PlatformRunnerRunLimit()
	if err := settings.SetPlatformRunnerRunLimit(*input.RunLimit, user.ID); err != nil {
		respond(c, err)
		return
	}
	if h.engine != nil && (*input.RunLimit == 0 || (previous > 0 && *input.RunLimit > previous)) {
		h.engine.PromoteQueuedRunsAsync()
	}
	status, err := h.platformRunnerStatus(c.Request.Context(), strings.TrimSpace(c.Query("projectId")), true)
	if err != nil {
		respond(c, err)
		return
	}
	c.JSON(http.StatusOK, status)
}

// runnerDefaultSet selects the user's personal default or a project override.
// 路由: g.PUT("/api/runners/default", h.runnerDefaultSet)
func (h *runnersHandlers) runnerDefaultSet(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后管理执行机器"})
		return
	}
	var input struct {
		RunnerID string `json:"runnerId"`
		Mode     string `json:"mode"`
	}
	if !decode(c, &input) {
		return
	}
	runnerID := strings.TrimSpace(input.RunnerID)
	projectID := strings.TrimSpace(c.Query("projectId"))
	mode := strings.TrimSpace(input.Mode)
	switch mode {
	case "", domain.RunnerSelectionModeAuto, domain.RunnerSelectionModePlatform:
	default:
		c.JSON(http.StatusBadRequest, gin.H{"error": "无效的项目执行模式"})
		return
	}
	if mode != "" {
		if projectID == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "仅支持按项目配置执行模式"})
			return
		}
		if runnerID != "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "执行模式与指定执行机器只能选择一项"})
			return
		}
	}
	if h.fixedExecution {
		if !h.requireProjectWriter(c, projectID) {
			return
		}
		if mode == domain.RunnerSelectionModePlatform || mode == domain.RunnerSelectionModeAuto && !h.runnerAutoAvailable() {
			fixedExecutionUnavailable(c)
			return
		}
	}
	preferences := h.runnerPreferences()
	if err := preferences.SelectRunnerPreference(user.ID, projectID, runnerID, mode, time.Now().UTC()); err != nil {
		runnerPreferenceError(c, err)
		return
	}
	if projectID != "" {
		message := "已设为你在此项目的默认执行机器"
		switch {
		case mode == domain.RunnerSelectionModeAuto:
			message = "已开启此项目 LOOP 自动分配"
		case mode == domain.RunnerSelectionModePlatform:
			message = "已设为此项目使用平台执行机器"
		case runnerID == "":
			message = "已清除此项目的默认执行机器"
		}
		defaults := preferences.ResolveRunnerDefaults(user.ID, projectID)
		c.JSON(http.StatusOK, gin.H{"runnerId": defaults.Runner.ID, "projectRunnerMode": defaults.ProjectRunnerMode, "message": message})
		return
	}
	if runnerID == "" {
		message := "已切回云端执行"
		if h.fixedExecution {
			message = "已清除个人默认执行机器"
		}
		c.JSON(http.StatusOK, gin.H{"runnerId": "", "projectRunnerMode": "", "message": message})
	} else {
		c.JSON(http.StatusOK, gin.H{"runnerId": runnerID, "projectRunnerMode": "", "message": "已设为默认执行机器，你的任务和沙箱将在这台机器上执行"})
	}
}

// runnerRuntimeStatus updates per-provider runtime status/auth mode. The
// trailing sub-path of the legacy /api/runners/runtimes/... form was always
// ignored, so this is registered as a flat PUT|POST route.
// 路由: g.PUT("/api/runners/runtimes", h.runnerRuntimeStatus)
//
//	g.POST("/api/runners/runtimes", h.runnerRuntimeStatus)
func (h *runnersHandlers) runnerRuntimeStatus(c *gin.Context) {
	var input struct {
		RunnerID string `json:"runnerId"`
		Provider string `json:"provider"`
		Status   string `json:"status"`
		AuthMode string `json:"authMode"`
	}
	if !decode(c, &input) {
		return
	}
	input.RunnerID = strings.TrimSpace(input.RunnerID)
	input.Provider = strings.TrimSpace(input.Provider)
	input.Status = strings.TrimSpace(input.Status)
	input.AuthMode = strings.TrimSpace(input.AuthMode)
	if input.RunnerID == "" || input.Provider == "" {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "runnerId 和 provider 不能为空"})
		return
	}
	if input.Status == "" && input.AuthMode == "" {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "status 和 authMode 至少提供一个"})
		return
	}
	user, ok := h.requestUser(c.Request, true)
	if !ok {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后管理执行机器"})
		return
	}
	writer, supported := h.runnerRegistry().(runnerstore.OwnedRuntimePreferenceWriter)
	if !supported {
		fixedExecutionUnavailable(c)
		return
	}
	preference := runnerstore.RuntimePreference{Provider: input.Provider, Status: input.Status, AuthMode: input.AuthMode}
	runner, err := writer.SetOwnedRunnerRuntimePreference(c.Request.Context(), input.RunnerID, user.ID, preference, time.Now().UTC())
	switch {
	case errors.Is(err, runnerstore.ErrNotFound):
		c.JSON(http.StatusNotFound, map[string]string{"error": "执行机器不存在"})
	case errors.Is(err, runnerstore.ErrShareForbidden):
		c.JSON(http.StatusForbidden, map[string]string{"error": "只能管理自己绑定的执行机器"})
	case errors.Is(err, runnerstore.ErrInvalidRuntimePreference):
		c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	case err != nil:
		respond(c, err)
	default:
		c.JSON(http.StatusOK, domain.PublicRunner(runner))
	}
}

// runnerDisconnect marks a daemon offline without deleting its identity,
// session, or the user's default-runner selection. A normal service restart
// therefore reconnects with the existing session instead of needing a new
// one-time bind code. Explicit uninstall continues to use deregister.
// 路由: g.POST("/api/runners/disconnect", h.runnerDisconnect)
//
//	g.POST("/runners/disconnect", h.runnerDisconnect)
func (h *runnersHandlers) runnerDisconnect(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	now := time.Now().UTC()
	registry := h.runnerRegistry()
	controls, guarded := registry.(runnerstore.SessionControls)
	var err error
	if guarded {
		err = controls.MarkRunnerOfflineForSession(runner.ID, runner.SessionTokenHash, now)
	} else {
		err = registry.MarkRunnerOffline(runner.ID, now)
	}
	if err != nil {
		if errors.Is(err, runnerstore.ErrNotFound) {
			if guarded {
				writeInvalidRunnerSession(c)
			} else {
				c.JSON(http.StatusOK, map[string]bool{"ok": true})
			}
			return
		}
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

// ---------- one-time bind codes ----------

// runnerBindCodeTTL keeps the copy-pasted onboarding command valid long
// enough to reach a terminal without leaving a standing credential behind.
const runnerBindCodeTTL = 10 * time.Minute

const runnerBindCodePrefix = "bind-"

type runnerBindCode struct {
	userID    int64
	expiresAt time.Time
}

// consumeRunnerBindCode resolves and burns a one-time bind code generated by
// the 执行器 page. Burning on match keeps codes strictly single-use: a leaked
// command cannot be replayed, and the user simply refreshes the page for a
// new one.
func (h *runnersHandlers) consumeRunnerBindCode(code string) (int64, bool) {
	code = strings.TrimSpace(code)
	if !strings.HasPrefix(code, runnerBindCodePrefix) {
		return 0, false
	}
	h.runnerBindMu.Lock()
	defer h.runnerBindMu.Unlock()
	now := time.Now().UTC()
	entry, exists := h.runnerBindCodes[code]
	if !exists || !entry.expiresAt.After(now) {
		if exists {
			delete(h.runnerBindCodes, code)
		}
		return 0, false
	}
	delete(h.runnerBindCodes, code)
	return entry.userID, true
}

// newRunnerBindCode issues a one-time code that registers the machine under
// the requesting user. Called from the 执行器 page; requires an interactive
// login so the machine's owner is unambiguous.
// 路由: g.POST("/api/runners/bind-codes", h.issueRunnerBindCode)
func (h *runnersHandlers) issueRunnerBindCode(c *gin.Context) {
	user, ok := h.requestUser(c.Request, true)
	if !ok || user.ID <= 0 {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "请先登录后生成接入命令"})
		return
	}
	if h.executionProjectID != "" && !h.requireRunProjectAccess(c, h.executionProjectID, true) {
		return
	}
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		c.JSON(http.StatusInternalServerError, map[string]string{"error": "生成绑定码失败"})
		return
	}
	code := runnerBindCodePrefix + base64.RawURLEncoding.EncodeToString(raw)
	now := time.Now().UTC()
	h.runnerBindMu.Lock()
	// Opportunistically drop expired codes so the map cannot grow unbounded.
	for key, entry := range h.runnerBindCodes {
		if !entry.expiresAt.After(now) {
			delete(h.runnerBindCodes, key)
		}
	}
	h.runnerBindCodes[code] = runnerBindCode{userID: user.ID, expiresAt: now.Add(runnerBindCodeTTL)}
	h.runnerBindMu.Unlock()
	c.JSON(http.StatusOK, map[string]any{"code": code, "expiresAt": now.Add(runnerBindCodeTTL)})
}

// ---------- registration ----------

// resolveRunnerRegistrant accepts, in order: a one-time bind code from the
// 执行器 page (binds the machine to that user), the shared server bootstrap
// token, or a user personal token (afp_).
func (h *runnersHandlers) resolveRunnerRegistrant(r *http.Request) (ownerUserID int64, ok bool) {
	provided := strings.TrimSpace(r.Header.Get("X-Bootstrap-Token"))
	if provided == "" {
		if raw, bearerOK := bearerToken(r); bearerOK {
			provided = raw
		}
	}
	if provided == "" {
		return 0, false
	}
	if userID, matched := h.consumeRunnerBindCode(provided); matched {
		return userID, true
	}
	if bootstrap := runnerBootstrapToken(); bootstrap != "" && constantTimeEqual(provided, bootstrap) {
		if h.desktopDispatch != nil {
			return h.desktopDispatch.UserID, isLoopbackAddr(r.RemoteAddr)
		}
		return 0, true
	}
	if user, userOK := h.requestUser(r, true); userOK && user.ID > 0 {
		return user.ID, true
	}
	return 0, false
}

// runnerDeregister permanently removes an uninstalled machine. Ordinary
// daemon shutdown uses runnerDisconnect so service restarts retain identity.
// 路由: g.POST("/api/runners/deregister", h.runnerDeregister)
//
//	g.POST("/runners/deregister", h.runnerDeregister)
func (h *runnersHandlers) runnerDeregister(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	now := time.Now().UTC()
	registry := h.runnerRegistry()
	controls, guarded := registry.(runnerstore.SessionControls)
	var err error
	if guarded {
		err = controls.DeregisterRunnerForSession(runner.ID, runner.SessionTokenHash, now)
	} else {
		err = registry.DeregisterRunner(runner.ID, now)
	}
	if err != nil {
		if errors.Is(err, runnerstore.ErrNotFound) {
			if guarded {
				writeInvalidRunnerSession(c)
			} else {
				c.JSON(http.StatusOK, map[string]bool{"ok": true})
			}
			return
		}
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

// 路由: g.POST("/api/runners/register", h.runnerRegister)
//
//	g.POST("/runners/register", h.runnerRegister)
func (h *runnersHandlers) runnerRegister(c *gin.Context) {
	provided := strings.TrimSpace(c.GetHeader("X-Bootstrap-Token"))
	if provided == "" {
		if raw, bearerOK := bearerToken(c.Request); bearerOK {
			provided = raw
		}
	}
	owner, authorized := h.resolveRunnerRegistrant(c.Request)
	if !authorized {
		// No credential at all and no shared bootstrap token configured:
		// registration is closed. A presented-but-invalid credential (for
		// example an expired or replayed bind code) is always 401 so the
		// machine-side message tells the user what to do next.
		if provided == "" && runnerBootstrapToken() == "" {
			c.JSON(http.StatusServiceUnavailable, map[string]string{"error": "runner registration is disabled: set AGENTFLOW_RUNNER_BOOTSTRAP_TOKEN on the server"})
			return
		}
		c.Header("WWW-Authenticate", `Bearer realm="AgentFlow Runner"`)
		if strings.HasPrefix(provided, runnerBindCodePrefix) {
			c.JSON(http.StatusUnauthorized, map[string]string{"error": "绑定码无效、已使用或已过期：请在「个人 → 执行器」页面刷新后重新复制命令"})
			return
		}
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "invalid bind token"})
		return
	}
	var input struct {
		RunnerID               string                 `json:"runnerId"`
		Name                   string                 `json:"name"`
		OS                     string                 `json:"os"`
		Arch                   string                 `json:"arch"`
		Version                string                 `json:"version"`
		Labels                 []string               `json:"labels"`
		MaxConcurrency         int                    `json:"maxConcurrency"`
		Runtimes               []domain.RunnerRuntime `json:"runtimes"`
		NativeSandboxAvailable bool                   `json:"nativeSandboxAvailable"`
		SupportsFamilyTasks    bool                   `json:"supportsFamilyTasks"`
	}
	if !decode(c, &input) {
		return
	}
	if input.MaxConcurrency < 1 {
		input.MaxConcurrency = 1
	}
	if input.MaxConcurrency > 32 {
		input.MaxConcurrency = 32
	}
	// Only the original binding may reuse an ID. Platform bootstrap
	// credentials can renew platform runners, whose owner is zero.
	now := time.Now().UTC()
	runner := domain.Runner{
		Name:                   strings.TrimSpace(input.Name),
		OS:                     strings.TrimSpace(input.OS),
		Arch:                   strings.TrimSpace(input.Arch),
		RunnerVersion:          strings.TrimSpace(input.Version),
		Labels:                 input.Labels,
		MaxConcurrency:         input.MaxConcurrency,
		Status:                 domain.RunnerStatusOnline,
		Runtimes:               normalizeRunnerRuntimes(input.Runtimes, nil),
		NativeSandboxAvailable: input.NativeSandboxAvailable,
		SupportsFamilyTasks:    input.SupportsFamilyTasks,
		OwnerUserID:            owner,
		LastSeenAt:             &now,
	}
	registry := h.runnerRegistry()
	existing, found := registry.Runner(strings.TrimSpace(input.RunnerID))
	renew := found && existing.OwnerUserID == owner
	if renew {
		runner.ID = existing.ID
		runner.CreatedAt = existing.CreatedAt
		runner.Runtimes = normalizeRunnerRuntimes(input.Runtimes, existing.Runtimes)
	} else {
		runner.ID = "runner-" + randomID()
	}
	plain, hash, err := newRunnerSessionToken()
	if err != nil {
		c.JSON(http.StatusInternalServerError, map[string]string{"error": "生成 session token 失败"})
		return
	}
	expires := now.Add(runnerSessionTTL)
	runner.SessionTokenHash = hash
	runner.SessionExpiresAt = &expires
	if err := registry.RegisterRunner(runner, renew); err != nil {
		if errors.Is(err, runnerstore.ErrNotFound) {
			c.JSON(http.StatusConflict, gin.H{"error": "runner registration changed; retry"})
			return
		}
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]any{
		"runnerId":          runner.ID,
		"sessionToken":      plain,
		"expiresAt":         expires,
		"heartbeatInterval": 30 * time.Second,
		"leaseTTL":          runnerTaskLeaseTTL,
	})
}

func normalizeRunnerRuntimes(reported, existing []domain.RunnerRuntime) []domain.RunnerRuntime {
	return runnerstore.NormalizeRuntimes(reported, existing)
}

// ---------- heartbeat ----------

// 路由: g.POST("/api/runners/heartbeat", h.runnerHeartbeat)
//
//	g.POST("/runners/heartbeat", h.runnerHeartbeat)
func (h *runnersHandlers) runnerHeartbeat(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	var input struct {
		Status                 string                 `json:"status"`
		RunningTasks           int                    `json:"runningTasks"`
		Version                string                 `json:"version"`
		Runtimes               []domain.RunnerRuntime `json:"runtimes"`
		NativeSandboxAvailable bool                   `json:"nativeSandboxAvailable"`
	}
	if !decode(c, &input) {
		return
	}
	now := time.Now().UTC()
	expires := now.Add(runnerSessionTTL)
	version := strings.TrimSpace(input.Version)
	registry := h.runnerRegistry()
	controls, guarded := registry.(runnerstore.SessionControls)
	var err error
	if guarded {
		err = controls.RunnerHeartbeatForSession(runner.ID, runner.SessionTokenHash, input.Runtimes, version, input.NativeSandboxAvailable, now, expires)
	} else {
		err = registry.RunnerHeartbeat(runner.ID, input.Runtimes, version, input.NativeSandboxAvailable, now, expires)
	}
	if guarded && errors.Is(err, runnerstore.ErrNotFound) {
		writeInvalidRunnerSession(c)
		return
	}
	if err != nil {
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]any{"ok": true, "serverTime": now, "expiresAt": expires})
}

// ---------- task collection (management) ----------

// 路由: g.GET("/api/runners/tasks", h.runnerTasksCollection)
//
//	g.POST("/api/runners/tasks", h.runnerTasksCollection)
func (h *runnersHandlers) runnerTasksCollection(c *gin.Context) {
	if !h.requireRunnerTaskAdmin(c) {
		return
	}
	switch c.Request.Method {
	case http.MethodGet:
		tasks := h.taskStore.RunnerTasks()
		for i := range tasks {
			tasks[i] = domain.PublicRunnerTask(tasks[i])
			if len(tasks[i].Prompt) > 512 {
				tasks[i].Prompt = tasks[i].Prompt[:512] + "..."
			}
		}
		c.JSON(http.StatusOK, tasks)
	case http.MethodPost:
		var input struct {
			Provider    string   `json:"provider"`
			Prompt      string   `json:"prompt"`
			Workspace   string   `json:"workspace"`
			RunnerID    string   `json:"runnerId"`
			Args        []string `json:"args"`
			MaxAttempts int      `json:"maxAttempts"`
		}
		if !decode(c, &input) {
			return
		}
		input.Provider = strings.TrimSpace(input.Provider)
		if input.Provider == "" {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "provider 不能为空"})
			return
		}
		if strings.TrimSpace(input.Prompt) == "" {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "prompt 不能为空"})
			return
		}
		if input.MaxAttempts < 1 {
			input.MaxAttempts = 1
		}
		if input.MaxAttempts > 5 {
			input.MaxAttempts = 5
		}
		task := domain.RunnerTask{
			ID:          "rt-" + randomID(),
			RunnerID:    strings.TrimSpace(input.RunnerID),
			Provider:    input.Provider,
			Prompt:      input.Prompt,
			Workspace:   strings.TrimSpace(input.Workspace),
			Args:        input.Args,
			Status:      domain.RunnerTaskQueued,
			MaxAttempts: input.MaxAttempts,
		}
		if err := h.taskStore.PutRunnerTask(task); err != nil {
			c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		// Re-read so the response carries the persisted timestamps.
		created, ok := h.taskStore.RunnerTask(task.ID)
		if !ok {
			created = task
		}
		// Wake any long-polling runner that can serve this provider.
		h.runnerWaiters.notify([]string{task.Provider})
		c.JSON(http.StatusCreated, created)
	}
}

// ---------- long-poll claim ----------

var errRunnerClaimSessionChanged = errors.New("runner session changed during claim")

func runnerLongPollTimeout() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_RUNNER_LONG_POLL_TIMEOUT")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 && parsed <= 5*time.Minute {
			return parsed
		}
	}
	return runnerLongPollDefault
}

func runnerDBPollInterval() time.Duration {
	if raw := strings.TrimSpace(os.Getenv("AGENTFLOW_RUNNER_DB_POLL_INTERVAL")); raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 && parsed <= 30*time.Second {
			return parsed
		}
	}
	return runnerDBPollDefault
}

// 路由: g.POST("/api/runners/tasks/claim", h.runnerTaskClaim)
//
//	g.POST("/runners/tasks/claim", h.runnerTaskClaim)
func (h *runnersHandlers) runnerTaskClaim(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	var input struct {
		AvailableRuntimes           []string `json:"availableRuntimes"`
		Capacity                    int      `json:"capacity"`
		Preflight                   bool     `json:"preflight"`
		NoWait                      bool     `json:"noWait"`
		SupportsTaskAttempt         bool     `json:"supportsTaskAttempt"`
		SupportsGitSSHKnownHosts    bool     `json:"supportsGitSshKnownHosts"`
		SupportsDockerSandboxLimits bool     `json:"supportsDockerSandboxLimits"`
		SupportsFamilyTasks         bool     `json:"supportsFamilyTasks"`
		FamilyAfter                 int64    `json:"familyAfter"`
	}
	if !decode(c, &input) {
		return
	}
	if len(input.AvailableRuntimes) == 0 {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "availableRuntimes 不能为空"})
		return
	}
	if input.Capacity <= 0 {
		input.Capacity = 1
	}
	sessionVerifier, guarded := h.runnerRegistry().(runnerstore.SessionVerifier)
	verifySession := func() error {
		if !guarded {
			return nil
		}
		valid, err := sessionVerifier.CheckRunnerSession(c.Request.Context(), runner.ID, runner.SessionTokenHash)
		if err != nil {
			return errors.New("runner session verification failed")
		}
		if !valid {
			return errRunnerClaimSessionChanged
		}
		return nil
	}
	family, supportsFamily := h.taskStore.(runnertaskstore.FamilyRunnerTasks)
	familyEnabled := supportsFamily && family.FamilyTasksEnabled() && input.SupportsFamilyTasks &&
		slices.Contains(input.AvailableRuntimes, "terminal")
	familyAfter := max(input.FamilyAfter, 0)
	var offer runnertaskstore.FamilyOffer
	offerFamily := func() (domain.RunnerTask, bool, error) {
		if !familyEnabled {
			return domain.RunnerTask{}, false, nil
		}
		candidate, next, err := family.OfferFamilyTask(c.Request.Context(), runner, familyAfter)
		if err != nil {
			return domain.RunnerTask{}, false, err
		}
		offer = candidate
		if offer.TaskID == "" {
			familyAfter = next
		}
		return domain.RunnerTask{}, offer.TaskID != "", nil
	}
	noClaim := func() {
		if familyEnabled {
			c.Header("Cache-Control", "no-store")
			c.JSON(http.StatusOK, gin.H{"familyNext": familyAfter})
			return
		}
		c.Status(http.StatusNoContent)
	}
	writeClaimError := func(err error) {
		if errors.Is(err, errRunnerClaimSessionChanged) || errors.Is(err, runnertaskstore.ErrRunnerSessionChanged) {
			writeInvalidRunnerSession(c)
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
	}
	releaseUnissued := func(task domain.RunnerTask) {
		releaser, supported := h.taskStore.(runnertaskstore.UnissuedClaimReleaser)
		if !supported || task.UnissuedClaimOperation == "" {
			return
		}
		if err := releaser.ReleaseUnissuedClaim(context.WithoutCancel(c.Request.Context()), task); err != nil {
			if !errors.Is(err, runnertaskstore.ErrLeaseLost) {
				log.Printf("release unissued Runner claim %s: %v", task.ID, err)
			}
			return
		}
		h.runnerWaiters.notify([]string{task.Provider})
	}
	// Authentication already checked the initial request. An open poll
	// needs a fresh check before it comes back around to the queue.
	firstClaim := true
	claimOrSignal := func() (domain.RunnerTask, bool, error) {
		if !firstClaim {
			if err := verifySession(); err != nil {
				return domain.RunnerTask{}, false, err
			}
		}
		firstClaim = false
		if input.Preflight {
			available, err := h.taskStore.RunnerTaskAvailable(runner.ID, input.AvailableRuntimes, input.SupportsTaskAttempt)
			if available || err != nil {
				return domain.RunnerTask{}, available, err
			}
			return offerFamily()
		}
		for {
			task, claimed, err := h.taskStore.ClaimRunnerTask(runner.ID, input.AvailableRuntimes, time.Now().UTC(), runnerTaskLeaseTTL, input.SupportsTaskAttempt)
			if err != nil {
				return task, false, err
			}
			if !claimed {
				return offerFamily()
			}
			if task.Sandbox != nil {
				profile := task.Sandbox.Profile
				switch {
				case profile.Privileged && c.GetHeader(domain.RunnerPrivilegedSandboxHeader) != "1":
					err = errors.New(domain.RunnerPrivilegedSandboxUpgradeMessage)
				case profile.HasCPUMemoryLimits() && !input.SupportsDockerSandboxLimits:
					err = errors.New(domain.RunnerDockerSandboxLimitsUpgradeMessage)
				case task.RunID != "" && (task.Action == "" || task.RequiresExistingScriptWorkspace()):
					err = domain.ValidateFrozenSandbox(profile)
					if err == nil {
						task.ProjectCredentialEnv, err = h.runnerTaskProjectCredentialEnv(c.Request.Context(), task, runner)
						if err == nil && guarded {
							err = checkNativeCredentialEnvironment(profile, task.ProjectCredentialEnv)
						}
					}
				}
			}
			if err == nil && h.fixedExecution {
				err = h.resolveFixedRunnerGitCheckout(c.Request.Context(), &task, runner)
			}
			if err != nil {
				if ctxErr := c.Request.Context().Err(); ctxErr != nil {
					releaseUnissued(task)
					return domain.RunnerTask{}, false, ctxErr
				}
				if sessionErr := verifySession(); sessionErr != nil {
					releaseUnissued(task)
					return domain.RunnerTask{}, false, sessionErr
				}
				// Fail the attempt before sending an unusable invocation to the Runner.
				if finishErr := h.taskStore.CompleteRunnerTask(task.ID, runner.ID, task.Attempt, domain.RunnerTaskFailed, nil, "", err.Error(), nil, nil, time.Now().UTC()); finishErr != nil {
					return domain.RunnerTask{}, false, finishErr
				}
				if ctxErr := c.Request.Context().Err(); ctxErr != nil {
					return domain.RunnerTask{}, false, ctxErr
				}
				if err := verifySession(); err != nil {
					return domain.RunnerTask{}, false, err
				}
				continue
			}
			return task, true, nil
		}
	}
	respond := func(task domain.RunnerTask) {
		if input.Preflight {
			if err := verifySession(); err != nil {
				writeClaimError(err)
				return
			}
			if offer.TaskID != "" {
				c.JSON(http.StatusOK, gin.H{"taskAvailable": true, "familyNext": familyAfter})
				return
			}
			c.JSON(http.StatusOK, map[string]bool{"taskAvailable": true})
			return
		}
		if offer.TaskID != "" {
			if err := verifySession(); err != nil {
				writeClaimError(err)
				return
			}
			c.Header("Cache-Control", "no-store")
			c.JSON(http.StatusOK, gin.H{"familyOffer": offer})
			return
		}
		if len(task.ProjectCredentialEnv) > 0 {
			c.Header("Cache-Control", "no-store")
		}
		if h.fixedExecution && task.Invocation != nil {
			task.Invocation.GitSSHUserID, task.Invocation.GitHTTPUserID = 0, 0
			if task.Invocation.VerifiedGitHTTPS {
				c.Header("Cache-Control", "no-store")
			}
		}
		if h.repo != nil && task.Invocation != nil && task.Invocation.GitSSHUserID > 0 && runner.SupportsGitSSH() && len(task.Invocation.GitSSHRemotes()) > 0 {
			task.Invocation.GitSSHKeys = h.executionGitSSHKeys(task.Invocation.GitSSHUserID, task.Invocation.GitSSHRemotes())
			if input.SupportsGitSSHKnownHosts {
				ctx := gitwork.WithSSHKnownHostsLookup(c.Request.Context(), h.repo.PlatformSSHKnownHosts)
				task.GitSSHKnownHosts = gitwork.SSHKnownHostsForKeys(ctx, task.Invocation.GitSSHKeys)
			}
			task.Invocation.GitSSHUserID = 0
			c.Header("Cache-Control", "no-store")
		}
		if h.repo != nil && task.Invocation != nil && task.Invocation.GitHTTPUserID > 0 && runner.SupportsGitHTTP() {
			credentials := h.executionGitHTTPCredentials(c.Request.Context(), task.Invocation.GitHTTPUserID)
			task.Invocation.GitHTTPCredentials = runner.FilterGitHTTPCredentials(credentials)
			task.Invocation.GitHTTPUserID = 0
			c.Header("Cache-Control", "no-store")
		}
		if c.Request.Context().Err() != nil {
			releaseUnissued(task)
			return
		}
		if err := verifySession(); err != nil {
			releaseUnissued(task)
			writeClaimError(err)
			return
		}
		c.JSON(http.StatusOK, map[string]any{"task": resolveRunnerTaskSandbox(task, runner.OS)})
	}
	deadline := time.Now().Add(runnerLongPollTimeout())
	for {
		if input.Capacity <= 0 {
			c.JSON(http.StatusNoContent, nil)
			return
		}
		task, claimed, err := claimOrSignal()
		if err != nil {
			writeClaimError(err)
			return
		}
		if claimed {
			respond(task)
			return
		}
		if input.NoWait {
			noClaim()
			return
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			noClaim()
			return
		}
		// Register before the second claim. This closes the race where a task
		// is inserted after the first DB check but before the waiter exists.
		// In an all-in-one process the waiter is notified immediately. In the
		// production API/worker split, the worker writes the durable queue from
		// another process, so a bounded DB poll is also required.
		waiter := h.runnerWaiters.register(input.AvailableRuntimes)
		task, claimed, err = claimOrSignal()
		if err != nil {
			h.runnerWaiters.unregister(waiter)
			writeClaimError(err)
			return
		}
		if claimed {
			h.runnerWaiters.unregister(waiter)
			respond(task)
			return
		}
		waitFor := runnerDBPollInterval()
		if remaining < waitFor {
			waitFor = remaining
		}
		wake := time.NewTimer(waitFor)
		select {
		case <-waiter.ch:
		case <-wake.C:
		case <-c.Request.Context().Done():
			h.runnerWaiters.unregister(waiter)
			wake.Stop()
			return
		}
		wake.Stop()
		h.runnerWaiters.unregister(waiter)
	}
}

// ---------- task item endpoints (session-authenticated) ----------
//
// 原 runnerTaskItem 分发器按 "{id}" / "{id}/{action}" 拆分为独立 handler，
// id 由 gin 路由参数 :id 提供。

// runnerTaskGet returns one task by id.
// 路由: g.GET("/api/runners/tasks/:id", h.runnerTaskGet)
func (h *runnersHandlers) runnerTaskGet(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	task, exists := h.taskStore.RunnerTask(c.Param("id"))
	if !exists || !runnerMaySeeTask(runner, task) {
		c.Status(http.StatusNotFound)
		return
	}
	c.JSON(http.StatusOK, domain.PublicRunnerTask(resolveRunnerTaskSandbox(task, runner.OS)))
}

// resolveRunnerTaskSandbox hands the runner a concrete sandbox driver: the
// native option becomes seatbelt or bwrap by the OS the runner reported, so
// runner builds that predate native keep working. A runner on an
// unsupported OS keeps native and reports the error when it opens the
// sandbox.
func resolveRunnerTaskSandbox(task domain.RunnerTask, runnerOS string) domain.RunnerTask {
	if task.Sandbox == nil {
		return task
	}
	driver, err := domain.ResolveSandboxDriver(task.Sandbox.Profile.Driver, runnerOS)
	if err != nil || driver == task.Sandbox.Profile.Driver {
		return task
	}
	spec := *task.Sandbox
	spec.Profile.Driver = driver
	task.Sandbox = &spec
	return task
}

// runnerMaySeeTask limits task reads to the runner it is targeted at or
// leased by. An untargeted, unleased task is visible to every runner because
// any of them may claim it.
func runnerMaySeeTask(runner domain.Runner, task domain.RunnerTask) bool {
	if task.LeaseOwner != "" {
		return task.LeaseOwner == runner.ID
	}
	return task.RunnerID == "" || task.RunnerID == runner.ID
}

// requireRunnerTaskAdmin guards raw task management (list/create/cancel):
// creating a task runs an arbitrary prompt on a user's machine, and the list
// exposes every project's prompts. Only platform admins may use it once
// authentication is enabled; the engine dispatches workflow tasks directly.
func (h *runnersHandlers) requireRunnerTaskAdmin(c *gin.Context) bool {
	if !h.authRequired() || h.isPlatformAdmin(c.Request) {
		return true
	}
	c.JSON(http.StatusForbidden, map[string]string{"error": "只有平台管理员可以直接管理执行机器任务"})
	return false
}

// runnerTaskCancel is a management action: it authenticates the interactive
// user (userAccessAuth), not the runner session.
// 路由: g.POST("/api/runners/tasks/:id/cancel", h.runnerTaskCancel)
func (h *runnersHandlers) runnerTaskCancel(c *gin.Context) {
	if !h.requireRunnerTaskAdmin(c) {
		return
	}
	taskID := c.Param("id")
	if err := h.taskStore.CancelRunnerTask(taskID, time.Now().UTC()); err != nil {
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	h.engine.NotifyRunnerTaskChanged(taskID)
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

// runnerTaskEventsOut serves stored task events to management callers.
// 路由: g.GET("/api/runners/tasks/:id/events", h.runnerTaskEventsOut)
func (h *runnersHandlers) runnerTaskEventsOut(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	task, exists := h.taskStore.RunnerTask(c.Param("id"))
	if !exists || !runnerMaySeeTask(runner, task) {
		c.Status(http.StatusNotFound)
		return
	}
	c.JSON(http.StatusOK, h.taskStore.RunnerTaskEvents(task.ID))
}

func runnerTaskAttempt(c *gin.Context) int {
	raw := c.GetHeader(domain.RunnerTaskAttemptHeader)
	if raw == "" {
		// Older runners can finish an initial claim. A reclaimed task requires
		// the generation explicitly to avoid accepting an old request.
		return 1
	}
	attempt, err := strconv.Atoi(raw)
	if err != nil || attempt < 1 {
		return 0
	}
	return attempt
}

// runnerTaskStart acknowledges the runner picked up the leased task.
// 路由: g.POST("/api/runners/tasks/:id/start", h.runnerTaskStart)
//
//	g.POST("/runners/tasks/:id/start", h.runnerTaskStart)
func (h *runnersHandlers) runnerTaskStart(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	if err := h.taskStore.StartRunnerTask(c.Param("id"), runner.ID, runnerTaskAttempt(c), time.Now().UTC()); err != nil {
		if errors.Is(err, runnertaskstore.ErrLeaseLost) {
			c.JSON(http.StatusConflict, map[string]string{"error": "task lease lost"})
			return
		}
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

// runnerTaskLeaseRenew extends the lease and reports the desired state.
// 路由: g.POST("/api/runners/tasks/:id/lease/renew", h.runnerTaskLeaseRenew)
//
//	g.POST("/runners/tasks/:id/lease/renew", h.runnerTaskLeaseRenew)
func (h *runnersHandlers) runnerTaskLeaseRenew(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	now := time.Now().UTC()
	desired, err := h.taskStore.RenewRunnerTaskLease(c.Param("id"), runner.ID, runnerTaskAttempt(c), runnerTaskLeaseTTL, now)
	if err != nil {
		if errors.Is(err, runnertaskstore.ErrLeaseLost) {
			c.JSON(http.StatusConflict, map[string]string{"error": "task lease lost"})
			return
		}
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]any{"leaseUntil": now.Add(runnerTaskLeaseTTL), "desiredState": desired})
}

// runnerTaskEventsIngest accepts batched task events from the lease owner.
// 路由: g.POST("/api/runners/tasks/:id/events", h.runnerTaskEventsIngest)
//
//	g.POST("/runners/tasks/:id/events", h.runnerTaskEventsIngest)
func (h *runnersHandlers) runnerTaskEventsIngest(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	taskID := c.Param("id")
	var input struct {
		Events []domain.RunnerTaskEvent `json:"events"`
	}
	if !decode(c, &input) {
		return
	}
	if len(input.Events) > 500 {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "单批事件数量不能超过 500"})
		return
	}
	now := time.Now().UTC()
	for i := range input.Events {
		if input.Events[i].Seq <= 0 || input.Events[i].Seq >= domain.RunnerEventSequenceLimit {
			c.JSON(http.StatusBadRequest, map[string]string{"error": "invalid task event sequence"})
			return
		}
		if input.Events[i].Type == "" {
			input.Events[i].Type = "stdout"
		}
		if input.Events[i].Ts.IsZero() {
			input.Events[i].Ts = now
		}
	}
	accepted, err := h.taskStore.AppendLeasedRunnerTaskEvents(taskID, runner.ID, runnerTaskAttempt(c), now, input.Events)
	if err != nil {
		if errors.Is(err, runnertaskstore.ErrLeaseLost) {
			if _, exists := h.taskStore.RunnerTaskControl(taskID); !exists {
				c.Status(http.StatusNotFound)
				return
			}
			c.JSON(http.StatusConflict, map[string]string{"error": "task lease lost"})
			return
		}
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]int{"accepted": accepted})
}

type runnerTaskCompletionReceipts interface {
	VerifyRunnerTaskCompletion(ctx context.Context, id, runnerID string, attempt int, status string, exitCode *int,
		result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs) (bool, error)
	CompleteRunnerTaskWithOutcome(id, runnerID string, attempt int, status string, exitCode *int,
		result, errMsg string, artifacts map[string]string, outputs *domain.RunnerTaskOutputs, now time.Time) (bool, error)
}

func runnerTaskCompletionError(c *gin.Context, err error) {
	switch {
	case errors.Is(err, runnertaskstore.ErrLeaseLost):
		c.JSON(http.StatusConflict, map[string]string{"error": "task lease lost"})
	case errors.Is(err, runnertaskstore.ErrCompletionPatchesUnsupported):
		c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
	default:
		c.JSON(http.StatusInternalServerError, map[string]string{"error": err.Error()})
	}
}

// runnerTaskComplete closes out a task with result and artifacts.
// 路由: g.POST("/api/runners/tasks/:id/complete", h.runnerTaskComplete)
//
//	g.POST("/runners/tasks/:id/complete", h.runnerTaskComplete)
func (h *runnersHandlers) runnerTaskComplete(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	var input struct {
		Status    string                    `json:"status"`
		ExitCode  *int                      `json:"exitCode"`
		Result    string                    `json:"result"`
		Error     string                    `json:"error"`
		Artifacts map[string]string         `json:"artifacts"`
		Outputs   *domain.RunnerTaskOutputs `json:"outputs"`
	}
	// Legacy runners still post several inline files in one completion.
	if !decodeLimit(c, &input, 16<<20) {
		return
	}
	if input.Status == "" {
		input.Status = domain.RunnerTaskSuccess
	}
	if len(input.Artifacts) > 64 {
		c.JSON(http.StatusBadRequest, map[string]string{"error": "单次最多上报 64 个产物文件"})
		return
	}
	for name, content := range input.Artifacts {
		if len(content) > 1<<20 {
			c.JSON(http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("产物 %s 超过 1MB 上传限制", name)})
			return
		}
	}
	if message := validateRunnerTaskOutputs(input.Outputs); message != "" {
		c.JSON(http.StatusBadRequest, map[string]string{"error": message})
		return
	}
	taskID, attempt := c.Param("id"), runnerTaskAttempt(c)
	receipts, scoped := h.taskStore.(runnerTaskCompletionReceipts)
	if input.Outputs != nil && (len(input.Outputs.FileBlobs) != 0 || len(input.Outputs.FileErrors) != 0) {
		var replyFromReceipt func() bool
		if scoped {
			replyFromReceipt = func() bool {
				accepted, err := receipts.VerifyRunnerTaskCompletion(c.Request.Context(), taskID, runner.ID, attempt,
					input.Status, input.ExitCode, input.Result, input.Error, input.Artifacts, input.Outputs)
				if err != nil {
					runnerTaskCompletionError(c, err)
					return true
				}
				if accepted {
					c.JSON(http.StatusOK, gin.H{"ok": true})
				}
				return accepted
			}
		}
		if !h.validateRunnerOutputTransfer(c, runner.ID, input.Outputs, replyFromReceipt) {
			return
		}
	}

	committed, now := true, time.Now().UTC()
	var err error
	if scoped {
		committed, err = receipts.CompleteRunnerTaskWithOutcome(taskID, runner.ID, attempt, input.Status,
			input.ExitCode, input.Result, input.Error, input.Artifacts, input.Outputs, now)
	} else {
		err = h.taskStore.CompleteRunnerTask(taskID, runner.ID, attempt, input.Status,
			input.ExitCode, input.Result, input.Error, input.Artifacts, input.Outputs, now)
	}
	if err != nil {
		runnerTaskCompletionError(c, err)
		return
	}
	if committed && h.engine != nil {
		h.engine.NotifyRunnerTaskChanged(taskID)
		if task, ok := h.taskStore.RunnerTask(taskID); ok {
			h.engine.OnRunnerTaskCompleted(task)
		}
	}
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

// runnerTaskControl lets the runner poll the desired state while running.
// 路由: g.GET("/api/runners/tasks/:id/control", h.runnerTaskControl)
//
//	g.GET("/runners/tasks/:id/control", h.runnerTaskControl)
func (h *runnersHandlers) runnerTaskControl(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	task, exists := h.taskStore.RunnerTaskControl(c.Param("id"))
	if !exists {
		c.Status(http.StatusNotFound)
		return
	}
	if !task.HasLiveLease(runner.ID, runnerTaskAttempt(c), time.Now().UTC()) {
		c.JSON(http.StatusConflict, map[string]string{"error": "task lease lost"})
		return
	}
	c.JSON(http.StatusOK, map[string]any{
		"desiredState": task.DesiredState,
		"status":       task.Status,
		"leaseOwner":   task.LeaseOwner,
	})
}

// isRunnerAgentPath reports whether a path is a runner-agent endpoint that
// authenticates with bootstrap/session credentials instead of a user session.
// Used by userAccessAuth to skip the user-identity requirement. Method checks
// and session validation happen inside each handler, so an exempted path never
// exposes data without its own credential.
// validateRunnerTaskOutputs applies the per-file limits of legacy artifact
// uploads to reported outputs and rejects paths outside the task workspace.
func validateRunnerTaskOutputs(outputs *domain.RunnerTaskOutputs) string {
	if outputs == nil {
		return ""
	}
	if outputs.WorkspaceIdentity != "" && !domain.ValidRunnerWorkspaceIdentity(outputs.WorkspaceIdentity) {
		return "无效的执行工作区标识"
	}
	if outputs.WorkspaceCleanupWitness != "" && (!domain.ValidRunnerWorkspaceIdentity(outputs.WorkspaceCleanupWitness) ||
		!domain.ValidRunnerWorkspaceIdentity(outputs.WorkspaceIdentity)) {
		return "无效的执行工作区清理回执"
	}
	if len(outputs.Files) > 64 {
		return "单次最多上报 64 个产物文件"
	}
	if len(outputs.Patches) > 64 {
		return "单次最多上报 64 个仓库的变更清单"
	}
	for path, content := range outputs.Files {
		if !domain.SafeWorkspaceRelPath(path) {
			return fmt.Sprintf("产物路径 %q 不合法", path)
		}
		if len(content) > domain.MaxInlineRunnerArtifactBytes {
			return fmt.Sprintf("旧版行内产物 %s 超过 1 MiB 上传限制", path)
		}
	}
	for path, message := range outputs.FileErrors {
		if !domain.SafeWorkspaceRelPath(path) || len(message) > 2048 {
			return "无效的产物错误报告"
		}
	}
	for _, path := range outputs.TooLarge {
		if !domain.SafeWorkspaceRelPath(path) {
			return fmt.Sprintf("产物路径 %q 不合法", path)
		}
	}
	for dir, patch := range outputs.Patches {
		if dir != "" && !domain.SafeWorkspaceRelPath(dir) {
			return fmt.Sprintf("仓库目录 %q 不合法", dir)
		}
		if len(patch) > 1<<20 {
			return fmt.Sprintf("仓库 %s 的变更清单超过 1MB", dir)
		}
	}
	if len(outputs.Recovered) > 64 {
		return "单次最多上报 64 条收回记录"
	}
	return ""
}

func isRunnerAgentPath(path string) bool {
	if strings.HasPrefix(path, "/runners/") {
		return true
	}
	if !strings.HasPrefix(path, "/api/runners/") {
		return false
	}
	rest := strings.Trim(strings.TrimPrefix(path, "/api/runners/"), "/")
	switch rest {
	case "register", "deregister", "disconnect", "heartbeat", "tasks/claim":
		return true
	}
	// tasks/{id} and tasks/{id}/{action}: only the runner-agent actions are
	// exempt; task creation (POST /api/runners/tasks) and cancel stay behind
	// user auth.
	if after, ok := strings.CutPrefix(rest, "tasks/"); ok && after != "" {
		parts := strings.Split(after, "/")
		if len(parts) == 1 {
			return true
		}
		switch strings.Join(parts[1:], "/") {
		case "start", "lease/renew", "events", "complete", "control", "input-file", "output-file":
			return true
		}
	}
	return false
}

// runnerPreviewContent accepts a runner's compressed preview upload. The
// upload token comes from the task payload; the runner session identifies the
// uploader.
func (h *runnersHandlers) runnerPreviewContent(c *gin.Context) {
	runner, ok := h.runnerSessionAuth(c)
	if !ok {
		return
	}
	svc := h.engine.Preview()
	if svc == nil {
		c.JSON(http.StatusNotFound, map[string]string{"error": "preview is not enabled"})
		return
	}
	token := strings.TrimSpace(c.GetHeader("X-Preview-Upload-Token"))
	if token == "" {
		c.JSON(http.StatusUnauthorized, map[string]string{"error": "preview upload token required"})
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, svc.Config().MaxCompressed+1)
	if err := svc.AcceptUpload(c.Request.Context(), c.Param("previewId"), runner.ID, token, c.Request.Body); err != nil {
		c.JSON(http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}

func (h *runnersHandlers) runnerPreviewComplete(c *gin.Context) {
	if _, ok := h.runnerSessionAuth(c); !ok {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(c.Request.Body, 1<<20))
	c.JSON(http.StatusOK, map[string]bool{"ok": true})
}
