package engine

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/knowledge"
	"agentflow/internal/preview"
	"agentflow/internal/repo"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"
	"agentflow/internal/workflowstore"
)

type Engine struct {
	repo                   *repo.Store
	workflowCatalog        workflowstore.Reader
	assetCatalog           assetstore.RuntimeReader
	executionConfiguration ExecutionConfiguration
	fixedRunnerRuntime     bool
	runLifecycle           runstore.Lifecycle
	workspaceStore         runstore.Workspaces
	artifactStore          runstore.Artifacts
	timelineStore          runstore.Timeline
	instanceStore          runstore.InstanceRegistry
	admissionStore         runstore.Admission
	runnerTaskStore        runnertaskstore.RunQueue
	sandboxes              *runtime.Manager
	runner                 *runtime.ExecutorRunner
	mu                     sync.Mutex
	stateMu                sync.Mutex
	running                map[string]context.CancelFunc
	runEnvMu               sync.Mutex
	runEnvs                map[string]*runEnvironment
	workspaceTerminals     runtime.TerminalPool

	checkpointTransfers runtime.CheckpointTransfers
	conversationSaves   sync.Map // background save token -> context.CancelFunc
	// workspaceFacts are the latest facts an execution machine reported
	// per run, read where the engine used to inspect its own workspace copy.
	workspaceFacts map[string]domain.RunnerWorkspaceFacts
	cloudPool      CloudRunnerPool
	execLocks      keyedLocks
	nodeExecMu     sync.Mutex
	nodeExecs      map[string]map[string]nodeExecution
	subMu          sync.Mutex
	subs           map[string]map[chan domain.Run]struct{}
	runnerTaskMu   sync.Mutex
	runnerTaskSubs map[string]map[chan struct{}]struct{}
	instanceID     string
	workspaceHost  string
	leaseTTL       time.Duration
	executeRuns    bool
	draining       bool
	claimKick      chan struct{}

	// MergeIntoBranch creates or reuses a Gongfeng MR from source→target and
	// merges it (merge commit, source branch kept). Scheduled LOOP uses this
	// to land each issue work branch on the integrate baseline. Nil means
	// the engine falls back to a direct push (local/dev without Gongfeng).
	// The default branch is never an automatic merge target.
	MergeIntoBranch func(projectID, sourceBranch, targetBranch, title, description string) (string, error)

	// FindBranchMR resolves the Gongfeng MR whose source is a run repository's
	// work branch. Nil (local/dev) falls back to MR links in run artifacts.
	FindBranchMR func(projectID, sourceBranch string) (domain.DeliveryMR, bool, error)

	// FindBranchMRsInto lists the MRs from a work branch into one target
	// branch with their head commits, for mode=mr gates. Nil cannot verify.
	FindBranchMRsInto func(domain.BranchMRQuery) ([]domain.DeliveryMR, error)

	// knowledgeExecutor resolves user-owned Connectors and builds L0 catalogs.
	knowledge *knowledge.Executor

	// runnerDispatchNotify wakes long-polling CLI runners when the engine
	// queues a runner task. Wired via SetRunnerDispatchNotify (httpapi.New);
	// nil falls back to the runner claim retry interval.
	runnerDispatchNotify func(provider string)
	// runnerControlNotify pushes durable task control changes to a connected
	// execution machine. The database desired_state remains authoritative.
	runnerControlNotify func(runnerID, taskID, desiredState string)
	// runControlNotify wakes the owning worker after pause/cancel flags are
	// written. Nil means this process looks up engine_instances (and optional
	// fallbackWorkerURL) and POSTs the interrupt itself.
	runControlNotify     func(runID string)
	controlRole          string
	controlURL           string
	controlToken         string
	workspaceControlBase string // Worker -> API; independent of the sandbox-facing MCP URL.
	fallbackWorkerURL    string
	controlClient        *http.Client

	// 平台 MCP 绑定：角色通过 AgentDefinition.PlatformMCP 显式接入
	// agentflow-platform（/mcp）。base 为平台 API 基地址，token 为可选
	// Bearer 令牌（仅来自环境变量，绝不落库）。空 base 表示未启用。
	platformMCPBase  string
	platformMCPToken string

	preview *preview.Service

	obsMu      sync.Mutex
	obsPending []pendingObservation
	obsKick    chan struct{}

	WorkspaceActive              func(domain.Run) bool
	WorkspaceCheckpointTransport func(context.Context, domain.Run, domain.RunnerWorkspaceRequest) (domain.RunnerWorkspaceResponse, error)
	SelectSOPSandbox             func(context.Context, SOPSandboxSelection) string
	GenerateSOPWorkBranch        func(context.Context, SOPWorkBranchRequest) (string, error)
	ResolveGitCommitIdentity     func(ctx context.Context, userID int64, cred domain.GitHTTPCredentialSecret) (name, email string)
	maintenanceOnce              sync.Once
	workspaceMaintenanceDone     <-chan struct{}
}

var ErrExecutionDisabled = errors.New("run execution is disabled on this instance")

func New(s *repo.Store, sm *runtime.Manager) *Engine {
	host, _ := os.Hostname()
	e := &Engine{
		repo: s, sandboxes: sm, runner: runtime.NewExecutorRunner(),
		running: map[string]context.CancelFunc{}, runEnvs: map[string]*runEnvironment{},
		workspaceFacts: map[string]domain.RunnerWorkspaceFacts{}, subs: map[string]map[chan domain.Run]struct{}{},
		runnerTaskSubs: map[string]map[chan struct{}]struct{}{}, instanceID: fmt.Sprintf("%s-%d", host, os.Getpid()),
		workspaceHost: host, leaseTTL: 30 * time.Second, executeRuns: true, claimKick: make(chan struct{}, 1), obsKick: make(chan struct{}, 1),
	}
	if s != nil {
		e.runLifecycle, e.workspaceStore, e.artifactStore, e.timelineStore = s.RunsRepo, s.RunsRepo, s.RunsRepo, s.RunsRepo
		e.instanceStore, e.admissionStore, e.runnerTaskStore = s.EngineInstancesRepo, s.RunsRepo, s.RunnersRepo
	}
	return e
}

// NewWithWorkflowCatalog selects the catalog that supplies future run graphs.
// Existing runs continue to use their stored workflow snapshots.
func NewWithWorkflowCatalog(s *repo.Store, sm *runtime.Manager, catalog workflowstore.Reader) *Engine {
	return NewWithExecutionCatalogs(s, sm, catalog, nil)
}

// NewWithExecutionCatalogs configures workflow and runtime asset reads without
// changing the engine's separate lifecycle, user or repository stores.
func NewWithExecutionCatalogs(s *repo.Store, sm *runtime.Manager, workflows workflowstore.Reader, assets assetstore.RuntimeReader) *Engine {
	e := New(s, sm)
	e.workflowCatalog, e.assetCatalog = workflows, assets
	return e
}

// ExecutionRuntimeStores selects the persistence used for run commands
// independently of catalogs, identities and Runner selection.
type ExecutionRuntimeStores struct {
	Lifecycle  runstore.Lifecycle
	Instances  runstore.InstanceRegistry
	Admission  runstore.Admission
	Workspaces runstore.Workspaces
	Artifacts  runstore.Artifacts
	Timeline   runstore.Timeline
}

func NewWithExecutionRuntime(s *repo.Store, sm *runtime.Manager, workflows workflowstore.Reader, assets assetstore.RuntimeReader,
	config ExecutionConfiguration, stores ExecutionRuntimeStores,
) *Engine {
	e := NewWithExecutionConfiguration(s, sm, workflows, assets, config)
	if stores.Lifecycle != nil {
		e.runLifecycle = stores.Lifecycle
	}
	if stores.Instances != nil {
		e.instanceStore = stores.Instances
	}
	if stores.Admission != nil {
		e.admissionStore = stores.Admission
	}
	if stores.Workspaces != nil {
		e.workspaceStore = stores.Workspaces
	} else if workspaces, ok := stores.Lifecycle.(runstore.Workspaces); ok {
		e.workspaceStore = workspaces
	}
	if stores.Artifacts != nil {
		e.artifactStore = stores.Artifacts
	}
	if stores.Timeline != nil {
		e.timelineStore = stores.Timeline
	} else if timeline, ok := stores.Lifecycle.(runstore.Timeline); ok {
		e.timelineStore = timeline
	}
	return e
}

func (e *Engine) workflowDefinition(id string) (domain.WorkflowDefinition, bool) {
	if strings.TrimSpace(id) == "" {
		return domain.WorkflowDefinition{}, false
	}
	if e.workflowCatalog != nil {
		return e.workflowCatalog.Workflow(id)
	}
	if e.repo == nil {
		return domain.WorkflowDefinition{}, false
	}
	return e.repo.Workflow(id)
}

func (e *Engine) admission() runstore.Admission {
	if e.admissionStore != nil {
		return e.admissionStore
	}
	return e.repo.RunsRepo
}

func (e *Engine) instances() runstore.InstanceRegistry {
	if e.instanceStore != nil {
		return e.instanceStore
	}
	return e.repo.EngineInstancesRepo
}

func (e *Engine) timeline() runstore.Timeline {
	if e.timelineStore != nil {
		return e.timelineStore
	}
	return e.repo.RunsRepo
}

func (e *Engine) artifacts() runstore.Artifacts {
	if e.artifactStore != nil {
		return e.artifactStore
	}
	return e.repo.RunsRepo
}

func (e *Engine) workspaces() runstore.Workspaces {
	if e.workspaceStore != nil {
		return e.workspaceStore
	}
	return e.repo.RunsRepo
}

// ConfigureKnowledge attaches the user-scoped knowledge Connector Executor.
func (e *Engine) ConfigureKnowledge(exec *knowledge.Executor) {
	if e == nil {
		return
	}
	e.mu.Lock()
	e.knowledge = exec
	e.mu.Unlock()
}

func (e *Engine) knowledgeExecutor() *knowledge.Executor {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	exec := e.knowledge
	e.mu.Unlock()
	if exec != nil {
		return exec
	}
	if e.repo == nil {
		return nil
	}
	exec = knowledge.NewExecutor(knowledge.NewService(e.repo, nil))
	e.mu.Lock()
	if e.knowledge == nil {
		e.knowledge = exec
	}
	exec = e.knowledge
	e.mu.Unlock()
	return exec
}

// StartMaintenance starts the process-lifetime background work owned by the
// engine. New deliberately does not start goroutines: short-lived callers
// (especially tests) can construct an Engine without leaving sweepers behind
// after their Store has closed.
// The returned channel closes after workspace maintenance has stopped.
func (e *Engine) StartMaintenance(ctx context.Context) <-chan struct{} {
	e.startMaintenance(ctx, true)
	return e.workspaceMaintenanceDone
}

// StartObservationMaintenance flushes API observations. A separate Worker owns
// workspace checkpoint publication and cleanup.
func (e *Engine) StartObservationMaintenance(ctx context.Context) {
	e.startMaintenance(ctx, false)
}

func (e *Engine) startMaintenance(ctx context.Context, maintainWorkspaces bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	e.maintenanceOnce.Do(func() {
		done := make(chan struct{})
		e.workspaceMaintenanceDone = done
		if maintainWorkspaces {
			go func() {
				defer close(done)
				e.sandboxSweep(ctx)
			}()
		} else {
			close(done)
		}
		go e.observationFlushLoop(ctx)
	})
}

func (e *Engine) ConfigureExecution(instanceID, workspaceHost string, ttl time.Duration, enabled bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if strings.TrimSpace(instanceID) != "" {
		e.instanceID = strings.TrimSpace(instanceID)
	}
	if strings.TrimSpace(workspaceHost) != "" {
		e.workspaceHost = strings.TrimSpace(workspaceHost)
	}
	if ttl > 0 {
		e.leaseTTL = ttl
	}
	e.executeRuns = enabled
}

// ConfigurePlatformMCP sets the base URL and optional bearer token of this
// AgentFlow deployment's own MCP endpoint (/mcp), used to materialize the
// reserved agentflow-platform server for roles that opt in via
// AgentDefinition.PlatformMCP. An empty base disables the binding.
func (e *Engine) ConfigurePlatformMCP(baseURL, token string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.platformMCPBase = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	e.platformMCPToken = strings.TrimSpace(token)
}

func (e *Engine) SetPreview(svc *preview.Service) {
	if e.fixedRunnerRuntime {
		return
	}
	e.preview = svc
	if svc != nil {
		svc.SetHost(e)
	}
}

func (e *Engine) Preview() *preview.Service { return e.preview }

func (e *Engine) OnRunnerTaskCompleted(task domain.RunnerTask) {
	if e.fixedRunnerRuntime && task.Action == domain.RunnerTaskActionCleanupRun && task.Status == domain.RunnerTaskSuccess {
		e.cleanupRunWorkspace(task.RunID)
	}
	if e.preview != nil {
		e.preview.OnArchiveTaskCompleted(task)
	}
}
