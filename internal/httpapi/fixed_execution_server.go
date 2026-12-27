// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"net/http"
	"os"
	"strings"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/issuestore"
	"agentflow/internal/notification"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"
	webassets "agentflow/web"

	"github.com/gin-gonic/gin"
)

// NewFixedExecutionServer serves the authenticated, fixed-target Runner API
// using only the supplied execution storage. The SQL workbench starts through
// its existing constructor.
func NewFixedExecutionServer(ctx context.Context, e *engine.Engine, storage ExecutionHTTPStorage) (*gin.Engine, *Background, error) {
	if !e.FixedRunnerRuntime() || e.ConfiguredRunnerBackend() == nil {
		return nil, nil, errors.New("fixed execution HTTP requires the fixed Runner engine and its Runner backend")
	}
	return newFixedExecutionServer(ctx, e, storage, e.ConfiguredRunnerBackend(), nil)
}

// FixedExecutionRunnerBackend is the registry and lease transport needed by
// both fixed execution servers. Native execution requires an explicit target.
type FixedExecutionRunnerBackend interface {
	runnerstore.Registry
	runnerstore.ProjectExecutionAccess
	runnertaskstore.Store
}

// NewScyllaExecutionServer exposes native fixed execution beside the dedicated
// ScyllaDB worker. Native workspace transfers use a connected Runner socket.
func NewScyllaExecutionServer(ctx context.Context, storage ExecutionHTTPStorage, runners FixedExecutionRunnerBackend, actions NativeFixedRunCommands) (*gin.Engine, *Background, error) {
	if runners == nil || actions == nil {
		return nil, nil, errors.New("ScyllaDB execution HTTP requires native command and Runner adapters")
	}
	if _, ok := storage.Runs.(runstore.StreamPositionReader); !ok {
		return nil, nil, errors.New("ScyllaDB execution HTTP requires the native timeline cursor")
	}
	if storage.Notifications != nil || storage.NotificationBindings != nil || storage.NotificationTrial != nil || storage.NotificationChannels != nil {
		return nil, nil, errors.New("ScyllaDB native execution HTTP does not yet support notifications")
	}
	return newFixedExecutionServer(ctx, nil, storage, runners, actions)
}

func newFixedExecutionServer(ctx context.Context, e *engine.Engine, storage ExecutionHTTPStorage, runners FixedExecutionRunnerBackend, native NativeFixedRunCommands) (*gin.Engine, *Background, error) {
	if storage.Runs == nil || storage.Projects == nil || storage.Accounts == nil || storage.Tokens == nil ||
		storage.Workflows == nil || storage.Assets == nil || storage.Sandboxes == nil || native == nil && storage.Workspaces == nil ||
		storage.Repositories == nil || storage.ProjectCredentials == nil || storage.Issues == nil {
		return nil, nil, errors.New("fixed execution HTTP requires explicit execution storage adapters")
	}
	if _, ok := storage.Assets.(assetstore.WorkflowAgentScopes); !ok {
		return nil, nil, errors.New("fixed execution requires scoped workflow asset validation")
	}
	if _, ok := storage.Repositories.(repositorystore.Store); !ok {
		return nil, nil, errors.New("fixed execution requires scoped repository storage")
	}
	queries, ok := storage.Runs.(runstore.FixedHTTPQueries)
	if !ok {
		return nil, nil, errors.New("fixed execution requires project-scoped run summaries and Runner load")
	}
	if _, ok := storage.Projects.(interface {
		FixedReadableProjectIDs(int64) (map[string]bool, error)
	}); !ok {
		return nil, nil, errors.New("fixed execution requires a closed project membership projection")
	}
	if (storage.BasicUser == "") != (storage.BasicPass == "") {
		return nil, nil, errors.New("both basic authentication credentials are required")
	}
	if (storage.Notifications == nil) != (storage.NotificationChannels == nil) {
		return nil, nil, errors.New("fixed notification HTTP requires both storage and channel adapters")
	}
	if (storage.NotificationBindings == nil) != (storage.NotificationTrial == nil) ||
		storage.NotificationBindings != nil && storage.Notifications == nil {
		return nil, nil, errors.New("fixed notification binding HTTP requires catalog, binding and trial adapters")
	}
	if storage.InsightSources != nil && storage.InsightManagement != nil {
		return nil, nil, errors.New("fixed Insight source management requires one authority")
	}
	if storage.BusinessReports != nil && storage.BusinessDomains == nil {
		return nil, nil, errors.New("business domain report requires a business domain catalog")
	}
	if storage.BusinessDomains != nil {
		if _, ok := storage.Projects.(projectstore.BusinessDomains); !ok {
			return nil, nil, errors.New("business domain catalog requires project assignment and history storage")
		}
	}
	if storage.ProjectSchedules != nil {
		_, source := storage.Issues.(issuestore.DispatchSource)
		if e == nil || e.IssueDispatches() == nil || !source {
			return nil, nil, errors.New("project schedules require fixed Issue dispatch and source storage")
		}
	}
	sessionSecret := strings.TrimSpace(os.Getenv("AGENTFLOW_SESSION_SECRET"))
	if sessionSecret == "" {
		sessionSecret = strings.TrimSpace(os.Getenv("SESSION_SECRET"))
	}
	authClient := auth.NewClient(auth.Config{SessionSecret: sessionSecret})
	d := &deps{fixedExecution: true, engine: e, runnerStore: runners, runnerProjectStore: runners,
		authClient: authClient, passwordAttempts: newPasswordLimiter()}
	if e != nil {
		d.runStateReader = e
		d.runnerTeamStore = e.ConfiguredRunnerBackend()
	}
	storage.configure(d)

	controls := newRunnerControlHub()
	run := &runsHandlers{deps: d, dispatches: storage.Runs, fixedHeaderLister: queries, detailsReader: storage.Runs,
		runnerTasks: runners, runnerControls: controls, native: native}
	autoRunner := native != nil && native.ProjectAutoAvailable()
	runner := &runnersHandlers{deps: d, taskStore: runners, runnerWaiters: newRunnerWaiterRegistry(),
		runnerControls: controls, runnerBindCodes: map[string]runnerBindCode{}, nativeRunnerAuto: autoRunner}
	if native != nil && storage.GitHTTPS != nil {
		gitCheckout, ok := storage.Runs.(nativeGitCheckoutAuthority)
		if !ok {
			return nil, nil, errors.New("ScyllaDB Git HTTPS requires the authoritative native checkout reader")
		}
		runner.nativeGitCheckout = gitCheckout
	}
	_, managedCancellation := native.(*scyllaFixedRunCommands)
	tapd, hasTAPD := storage.Issues.(issuestore.TAPDIssues)
	tapdEnabled := hasTAPD && tapd.TAPDIssueSyncAvailable()
	accounts := &authHandlers{deps: d, fixedRunnerAuto: autoRunner, fixedNotifications: storage.Notifications != nil,
		fixedNotificationBindings: storage.NotificationBindings != nil, fixedManagedCancellation: managedCancellation,
		fixedBusinessDomains: storage.BusinessDomains != nil, fixedTAPDIssueSync: tapdEnabled}
	tokens := &tokenHandlers{deps: d}
	projects := &projectsHandlers{deps: d, store: storage.Projects}
	catalog := &catalogHandlers{deps: d, workflowStore: storage.Workflows, assetStore: storage.Assets}
	if storage.Notifications != nil {
		catalog.notifications = &notificationHandlers{deps: d, catalog: storage.Notifications, fixedStore: storage.Notifications,
			bindings: storage.NotificationBindings, trial: storage.NotificationTrial,
			channels: storage.NotificationChannels, service: &notification.Service{PublicURL: os.Getenv("AGENTFLOW_PUBLIC_URL")}}
	}
	credentials := &projectCredentialsHandlers{deps: d}
	issues := &issuesHandlers{deps: d}
	stream := &streamHandlers{deps: d}
	api := &Server{deps: d}

	if e != nil {
		controls.successor = relayRunnerWorkspaceToSuccessor(e)
		peer, err := newRunnerWorkspacePeer(storage.RunnerWorkspacePeerURL, e)
		if err != nil {
			return nil, nil, err
		}
		controls.peer = peer
		e.WorkspaceCheckpointTransport = func(ctx context.Context, run domain.Run, req domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error) {
			return controls.requestWorkspace(ctx, e.RunExecutionRunner(run), req)
		}
		e.SetRunnerDispatchNotify(func(provider string) { runner.runnerWaiters.notify([]string{provider}) })
		e.SetRunnerControlNotify(controls.sendControl)
	} else {
		stream.nativeTimeline = storage.Runs
	}

	g := gin.New()
	g.HandleMethodNotAllowed = true
	g.RedirectTrailingSlash = false
	// Authentication reads the direct peer when checking loopback login.
	_ = g.SetTrustedProxies(nil)
	g.Use(gin.Recovery(), logging(), securityHeaders(), cors(), gzipMaybe())
	g.Use(executionRequestTiming(time.Now, true))
	if storage.Ready != nil {
		g.Use(requireExecutionReady(storage.Ready))
	}
	g.Use(tokens.userAccessAuth())
	if storage.BasicUser != "" {
		checkBasic := basicAuth(storage.BasicUser, storage.BasicPass)
		g.Use(func(c *gin.Context) {
			path := c.Request.URL.Path
			if storage.InsightIntake != nil && path == insightIngestPath || isRunnerAgentPath(path) || path == "/internal/workspace-checkpoint" || path == runnerWorkspaceRelayPath || path == nativeRunnerWorkspacePeerPath {
				c.Next()
				return
			}
			checkBasic(c)
		})
	}
	g.Use(finishExecutionAuthentication)
	g.Use(d.runWriteGuard(), d.assetWriteGuard())
	g.NoMethod(func(c *gin.Context) {
		c.JSON(http.StatusMethodNotAllowed, gin.H{"error": "method not allowed"})
	})

	g.GET("/api/health", api.health)
	g.GET("/api/auth/current", accounts.authCurrent)
	g.GET("/api/auth/setup", accounts.authSetup)
	g.POST("/api/auth/register", accounts.authRegister)
	g.POST("/api/auth/password", accounts.authPassword)
	g.GET("/api/auth/local", accounts.authLocal)
	g.POST("/api/auth/local", accounts.authLocal)
	g.POST("/api/auth/logout", accounts.authLogout)
	g.GET("/api/auth/tokens", tokens.authTokens)
	g.POST("/api/auth/tokens", tokens.authTokens)
	g.DELETE("/api/auth/tokens/:id", tokens.authToken)
	if catalog.notifications != nil {
		registerFixedExecutionNotificationRoutes(g, catalog.notifications)
	}
	if d.gitHTTPS != nil {
		users := &usersHandlers{deps: d}
		hosts := &httpsHostTrustHandlers{deps: d, hosts: d.gitHTTPS, lookupIP: net.DefaultResolver.LookupNetIP}
		g.GET("/api/users/:id/git-http-credentials", users.gitHTTPCredentials)
		g.PUT("/api/users/:id/git-http-credentials", users.gitHTTPCredentials)
		g.DELETE("/api/users/:id/git-http-credentials/:credID", users.gitHTTPCredentials)
		g.POST("/api/users/:id/git-http-credentials/:credID/verify", users.verifyGitHTTPCredential)
		g.GET("/api/git-https-hosts", hosts.choices)
		g.GET("/api/platform/git-https-hosts", hosts.list)
		g.POST("/api/platform/git-https-hosts/preview", hosts.preview)
		g.POST("/api/platform/git-https-hosts", hosts.save)
		g.PUT("/api/platform/git-https-hosts/:host", hosts.save)
		g.DELETE("/api/platform/git-https-hosts/:host", hosts.remove)
	}

	registerFixedProjectRoutes(g, projects, credentials)
	if storage.InsightSources != nil || storage.InsightManagement != nil {
		registerInsightSourceRoutes(g, &insightsHandlers{deps: d, store: storage.InsightSources, authorized: storage.InsightManagement})
	}
	if storage.InsightIntake != nil {
		intake := &insightIngestHandlers{deps: d, store: storage.InsightIntake}
		g.POST(insightIngestPath, intake.ingest)
	}
	if storage.BusinessDomains != nil {
		registerBusinessDomainRoutes(g, &businessDomainsHandlers{deps: d, catalog: storage.BusinessDomains, scopedReport: storage.BusinessReports}, projects)
	}

	registerFixedRepositoryRoutes(g, catalog)

	g.GET("/api/executors", catalog.executors)
	registerFixedSandboxRoutes(g, catalog)
	g.GET("/api/agents", catalog.agents)
	g.PUT("/api/agents", catalog.agents)
	g.GET("/api/agents/:id", catalog.agent)
	g.GET("/api/agents/:id/revisions", catalog.agent)
	g.GET("/api/agents/:id/revisions/:rev", catalog.agent)
	g.GET("/api/rules", catalog.rules)
	g.PUT("/api/rules", catalog.rules)
	g.GET("/api/skills", catalog.skills)
	g.PUT("/api/skills", catalog.skills)
	g.POST("/api/skills/:id/files", catalog.skillFiles)
	g.GET("/api/skills/:id/files/*path", catalog.skillFile)
	g.DELETE("/api/skills/:id/files/*path", catalog.skillFile)
	if mcpStore, ok := storage.Assets.(assetstore.ScopedMCP); ok {
		registerMCPConfigurationRoutes(g, &mcpHandlers{deps: d, assetStore: mcpStore})
		registerMCPMarketRoutes(g, &marketHandlers{deps: d})
	}
	registerFixedWorkflowRoutes(g, catalog)

	g.GET("/api/issues", issues.issues)
	g.POST("/api/issues", issues.issues)
	g.PUT("/api/issues", issues.issues)
	g.GET("/api/issues/:id", issues.issue)
	g.GET("/api/issues/:id/images/:imageId", issues.issue)
	g.POST("/api/issues/:id/comments", issues.issue)
	if tapdEnabled {
		g.POST("/api/issues/import-tapd", issues.syncFixedTAPD(tapd, true))
		g.POST("/api/issues/:id/resync-tapd", issues.syncFixedTAPD(tapd, false))
	}
	if issues.fixedIssueDispatchAvailable() {
		g.POST("/api/issues/:id/dispatch", issues.dispatchFixedIssue)
		g.GET("/api/issues/:id/runs", issues.fixedIssueRuns)
		if _, ok := issues.fixedIssueDispatchCommands().(issuestore.DispatchTaskReader); ok {
			tasks := &tasksHandlers{deps: d}
			g.GET("/api/tasks", tasks.tasks)
			g.GET("/api/tasks/:id", tasks.task)
		}
	}
	if d.issueCalendar != nil {
		registerFixedIssueCalendarRoutes(g, d)
	}
	if storage.ProjectSchedules != nil {
		registerFixedProjectScheduleRoutes(g, d, storage.ProjectSchedules)
	}
	if d.fixedIssueDeletion() != nil {
		g.DELETE("/api/issues/:id", issues.deleteFixedIssue)
	}
	if d.fixedIssueClosure() != nil {
		g.POST("/api/issues/:id/close", issues.changeFixedIssueClosure(false))
		g.POST("/api/issues/:id/reopen", issues.changeFixedIssueClosure(true))
	}

	if _, ok := storage.Runs.(runstore.FixedWorkflowMetricsReader); ok {
		if _, ok := storage.Workflows.(workflowMetricsCatalog); ok {
			g.GET("/api/workflow-metrics", run.workflowMetrics)
		}
	}
	g.GET("/api/runs", run.runs)
	g.POST("/api/runs", run.runs)
	g.POST("/api/runs/dispatch", run.runs)
	g.GET("/api/runs/by-dispatch-key/:key", run.runByDispatchKey)
	g.POST("/api/runs/dispatch/:key/seal", run.runByDispatchKey)
	g.GET("/api/runs/:id", run.run)
	g.GET("/api/runs/:id/wait", run.waitRun)
	g.GET("/api/runs/:id/control", run.runControl)
	g.GET("/api/runs/:id/stream", stream.streamRun)
	g.GET("/api/runs/:id/logs", run.run)
	g.GET("/api/runs/:id/logs.txt", run.run)
	g.GET("/api/runs/:id/telemetry", run.run)
	g.GET("/api/runs/:id/artifacts/:name", run.run)
	g.POST("/api/runs/:id/approve", run.run)
	if native != nil {
		g.POST("/api/runs/:id/cancel", run.nativeCancel)
	}
	if e != nil {
		if e.SupportsGateRejection() {
			g.POST("/api/runs/:id/reject", run.rejectFixedApproval)
		}
		g.POST("/api/runs/:id/cancel", run.run)
		g.POST("/api/runs/:id/pause", run.run)
		registerRunWorkspaceCheckpointRoutes(g, run)
	} else if actions, ok := native.(*scyllaFixedRunCommands); ok {
		g.POST("/api/runs/:id/reject", run.nativeReject)
		if actions.checkpoints != nil {
			sessions, ok := runners.(nativeWorkspaceRunnerSessions)
			if !ok {
				return nil, nil, errors.New("native workspace checkpoint routes require durable Runner session verification")
			}
			peer, err := newNativeWorkspacePeer(storage.RunnerWorkspacePeerURL, storage.RunnerWorkspaceControlToken)
			if err != nil {
				return nil, nil, err
			}
			h := nativeWorkspaceRoutes{ctx: ctx, deps: d, commands: actions, controls: controls, sessions: sessions, peer: peer}
			h.register(g)
		}
	}

	g.GET("/api/runners", runner.runners)
	if runner.runnerPreferences() != nil {
		g.GET("/api/runners/default", runner.runnerDefault)
		g.PUT("/api/runners/default", runner.runnerDefaultSet)
	}
	g.POST("/api/runners/bind-codes", runner.issueRunnerBindCode)
	g.DELETE("/api/runners/:id", runner.runnerRemove)
	g.PUT("/api/runners/:id/shared-projects", runner.runnerSharedProjectsSet)
	g.PUT("/api/runners/:id/run-limit", runner.runnerRunLimitSet)
	g.PUT("/api/runners/runtimes", runner.runnerRuntimeStatus)
	g.POST("/api/runners/runtimes", runner.runnerRuntimeStatus)
	g.PUT("/api/runners/:id/models", runner.saveRunnerLoginModels)
	g.POST("/api/runners/:id/models/probe", runner.probeRunnerModels)
	g.GET("/api/runners/:id/maintenance", runner.runnerMaintenance)
	g.POST("/api/runners/:id/maintenance", runner.runnerMaintenance)
	g.GET("/api/runners/tasks", runner.runnerTasksCollection)
	g.GET("/api/runners/tasks/:id", runner.runnerTaskGet)
	if e != nil {
		g.POST("/api/runners/tasks/:id/cancel", runner.runnerTaskCancel)
	}
	g.GET("/api/runners/tasks/:id/events", runner.runnerTaskEventsOut)
	registerFixedRunnerMachineRoutes(g, runner, api.health)

	if e != nil {
		g.POST("/internal/workspace-checkpoint", func(c *gin.Context) { e.HandleWorkspaceCheckpoint(c.Writer, c.Request) })
		g.POST(runnerWorkspaceRelayPath, handleRunnerWorkspaceRelay(e, controls))
	}
	d.api = g
	registerFixedExecutionWeb(g, d, catalog, storage.Projects, storage.BusinessDomains, autoRunner, storage.ProjectSchedules != nil)

	workerContext, cancel := context.WithCancel(ctx)
	background := &Background{runnerControls: controls, stopRunnerSweeper: cancel}
	runner.startRunnerSweeper(workerContext)
	return g, background, nil
}

func registerRunWorkspaceCheckpointRoutes(g *gin.Engine, run *runsHandlers) {
	g.POST("/api/runs/:id/workspace/restore", run.workspaceRestore)
	g.GET("/api/runs/:id/workspace/restore", run.workspaceRestoreStatus)
	g.GET("/api/runs/:id/workspace/preparation", run.workspacePreparation)
	g.POST("/api/runs/:id/workspace/preparation", run.workspacePreparation)
	g.GET("/api/runs/:id/workspace", run.runWorkspace)
	g.GET("/api/runs/:id/workspace/tree", run.runWorkspace)
	g.GET("/api/runs/:id/workspace/file", run.runWorkspace)
}

func registerFixedProjectRoutes(g *gin.Engine, projects *projectsHandlers, credentials *projectCredentialsHandlers) {
	g.GET("/api/projects", projects.projects)
	g.POST("/api/projects", projects.projects)
	g.PUT("/api/projects", projects.projects)
	g.GET("/api/projects/:id", projects.project)
	g.POST("/api/projects/:id/join-requests", projects.createJoinRequest)
	g.GET("/api/project-join-requests", projects.joinRequests)
	g.POST("/api/project-join-requests/:id/approve", projects.approveJoinRequest)
	g.POST("/api/project-join-requests/:id/reject", projects.rejectJoinRequest)
	g.POST("/api/project-join-requests/:id/withdraw", projects.withdrawJoinRequest)
	g.GET("/api/projects/:id/credentials", credentials.list)
	g.POST("/api/projects/:id/credentials", credentials.save)
	g.PUT("/api/projects/:id/credentials/:credentialId", credentials.save)
	g.DELETE("/api/projects/:id/credentials/:credentialId", credentials.delete)
}

func registerFixedRepositoryRoutes(g *gin.Engine, catalog *catalogHandlers) {
	g.GET("/api/repositories", catalog.repositories)
	g.POST("/api/repositories", catalog.repositories)
	g.PUT("/api/repositories", catalog.repositories)
	g.DELETE("/api/repositories", catalog.repositories)
	g.GET("/api/repositories/:id", catalog.repository)
}

func registerFixedSandboxRoutes(g *gin.Engine, catalog *catalogHandlers) {
	g.GET("/api/sandboxes", catalog.sandboxes)
	g.PUT("/api/sandboxes", catalog.sandboxes)
	g.DELETE("/api/sandboxes", catalog.sandboxes)
}

func registerFixedWorkflowRoutes(g *gin.Engine, catalog *catalogHandlers) {
	g.GET("/api/workflows", catalog.workflows)
	g.PUT("/api/workflows", catalog.workflows)
	g.GET("/api/workflows/:id", catalog.workflow)
	if _, ok := catalog.workflowStore.(workflowstore.SnapshotDeleter); ok {
		g.DELETE("/api/workflows/:id", catalog.workflow)
	}
	g.GET("/api/workflows/:id/revisions", catalog.workflow)
	g.GET("/api/workflows/:id/revisions/:rev", catalog.workflow)
	g.POST("/api/workflows/:id/revisions/:rev/restore", catalog.workflow)
	g.POST("/api/workflows/:id/publish", catalog.workflow)
	g.GET("/api/workflows/:id/agents", catalog.workflow)
}

func registerFixedRunnerMachineRoutes(g *gin.Engine, runner *runnersHandlers, health gin.HandlerFunc) {
	// The CLI uses /runners so machine calls rely on Runner credentials.
	// Keep the legacy /api/runners aliases with their original session checks.
	for _, prefix := range []string{"/runners", "/api/runners"} {
		g.POST(prefix+"/register", runner.runnerRegister)
		g.POST(prefix+"/deregister", runner.runnerDeregister)
		registerFixedRunnerLeaseRoutes(g, prefix, runner)
		g.PUT(prefix+"/tasks/:id/output-file", runner.runnerTaskOutputFile)
		g.GET(prefix+"/tasks/:id/input-file", runner.runnerTaskInputFile)
	}
	registerFixedRunnerFamilyRoutes(g, runner)
	g.GET("/runners/health", health)
	g.GET("/runners/connect", runner.runnerControlConnect)
	g.GET("/runners/tasks/:id", runner.runnerTaskGet)
	g.GET("/runners/tasks/:id/events", runner.runnerTaskEventsOut)
	g.GET("/runners/privileged-sandbox", runner.runnerPrivilegedSandboxSetting)
	g.GET("/runners/install.sh", serveBindCLIScript)
	g.GET("/runners/agentflow-runner", serveRunnerBinary)
	g.GET("/runners/agentflow-gate-mcp", serveGateMCPBinary)
}

// NewFixedRunnerLeaseHandler serves the ordinary heartbeat and task lease
// routes for an already authenticated storage deployment. Its caller supplies
// the authorized Runner registry and task store before opening an HTTP listener.
func NewFixedRunnerLeaseHandler(registry runnerstore.Registry, tasks runnertaskstore.Store) http.Handler {
	controls := newRunnerControlHub()
	runner := &runnersHandlers{deps: &deps{fixedExecution: true, runnerStore: registry},
		taskStore: tasks, runnerWaiters: newRunnerWaiterRegistry(), runnerControls: controls}
	g := gin.New()
	_ = g.SetTrustedProxies(nil)
	g.Use(gin.Recovery(), securityHeaders())
	registerFixedRunnerLeaseRoutes(g, "/runners", runner)
	registerFixedRunnerFamilyRoutes(g, runner)
	return g
}

func registerFixedRunnerLeaseRoutes(g *gin.Engine, prefix string, runner *runnersHandlers) {
	g.POST(prefix+"/disconnect", runner.runnerDisconnect)
	g.POST(prefix+"/heartbeat", runner.runnerHeartbeat)
	g.POST(prefix+"/tasks/claim", runner.runnerTaskClaim)
	g.POST(prefix+"/tasks/:id/start", runner.runnerTaskStart)
	g.POST(prefix+"/tasks/:id/lease/renew", runner.runnerTaskLeaseRenew)
	g.POST(prefix+"/tasks/:id/events", runner.runnerTaskEventsIngest)
	g.POST(prefix+"/tasks/:id/complete", runner.runnerTaskComplete)
	g.GET(prefix+"/tasks/:id/control", runner.runnerTaskControl)
}

func fixedExecutionUnavailable(c *gin.Context) {
	c.JSON(http.StatusNotImplemented, gin.H{"error": "当前执行后端尚未接入此功能", "code": "fixed_execution_unsupported"})
}

func registerFixedExecutionWeb(g *gin.Engine, d *deps, catalog *catalogHandlers, projectCatalog projectstore.TeamStore, domains projectstore.BusinessDomainCatalog, autoRunner, projectSchedules bool) {
	g.GET("/api/capabilities", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"executionMode": "fixed-runner", "schedulerEnabled": false, "issueCalendarEnabled": d.issueCalendar != nil, "projectSchedulesEnabled": projectSchedules, "gitCheckoutEnabled": d.gitHTTPS != nil,
			"runnerAutoAssignmentEnabled": autoRunner || d.engine.ProjectAutoRunnerAvailable(),
			"notificationsEnabled":        catalog.notifications != nil, "notificationInteractionsEnabled": false,
			"notificationBindingsEnabled": catalog.notifications != nil && catalog.notifications.bindings != nil})
	})
	g.GET("/api/bootstrap", func(c *gin.Context) {
		projects := projectCatalog.Projects()
		allowed, restricted := d.visibleProjectIDSet(c.Request)
		agents, sandboxes := catalog.assetStore.Agents(), d.sandboxStorage().Sandboxes()
		flows := catalog.workflowStore.Workflows()
		if restricted {
			agents, sandboxes = readableAgents(agents, allowed), readableSandboxes(sandboxes, allowed)
			visible := make([]domain.WorkflowDefinition, 0, len(flows))
			for _, workflow := range flows {
				if d.workflowVisible(workflow, allowed, true) {
					visible = append(visible, workflow)
				}
			}
			flows = visible
		}
		payload := gin.H{
			"executionMode": "fixed-runner", "schedulerEnabled": false, "issueCalendarEnabled": d.issueCalendar != nil, "projectSchedulesEnabled": projectSchedules,
			"projects": domain.PublicProjects(d.filterVisibleProjects(c.Request, projects)),
			"agents":   catalogAgents(agents), "sandboxes": sandboxes, "workflows": flows, "executors": repo.BuiltInExecutors(),
			"repositories": catalog.publicRepositories(allowed, restricted),
		}
		if domains != nil {
			items, err := domains.BusinessDomains()
			if err != nil {
				respond(c, err)
				return
			}
			payload["businessDomains"] = items
		}
		c.JSON(http.StatusOK, payload)
	})
	static, err := fs.Sub(webassets.Files, ".")
	if err != nil {
		g.NoRoute(fixedExecutionUnavailable)
		return
	}
	studio := studioFileServer(static)
	g.NoRoute(func(c *gin.Context) {
		path := c.Request.URL.Path
		apiPath := false
		for _, prefix := range []string{"/api", "/runners", "/internal", "/mcp"} {
			if path == prefix || strings.HasPrefix(path, prefix+"/") {
				apiPath = true
				break
			}
		}
		if apiPath {
			fixedExecutionUnavailable(c)
			return
		}
		if c.Request.Method != http.MethodGet && c.Request.Method != http.MethodHead {
			c.Status(http.StatusNotFound)
			return
		}
		if path == "/" && executionUIAvailable(static) {
			c.Redirect(http.StatusTemporaryRedirect, "/execution/")
			return
		}
		c.Status(http.StatusOK)
		studio.ServeHTTP(c.Writer, c.Request)
	})
}
