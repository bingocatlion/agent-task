package hub

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
	"mantis.local/mantis/hub/storage/sqlite"
)

const hubAPIVersion = "v1"

// APIPrefix selects the Hub API without colliding with LoopForge platform tasks.
const APIPrefix = "/api/hub/" + hubAPIVersion

type actorContext struct{}
type taskCreationTimingContext struct{}
type taskCreationTimingRequest struct {
	started                 time.Time
	requestBody             *timedHubRequestBody
	authentication          time.Duration
	samples                 <-chan scylladb.TaskCreationTiming
	mongoBackoff            map[storage.WriteConflictPhase]mongoWriteBackoff
	mongoQueue              *mongoProjectQueueTiming
	postgresHeartbeat       *storage.PostgresHeartbeatTiming
	postgresClaim           *storage.PostgresClaimTiming
	postgresPool            *storage.PostgresPoolTiming
	heartbeatAuthentication time.Duration
}

// Body reads may wait for the client to upload the request. Keep them visible
// without charging request transport time to the Hub processing SLO.
type timedHubRequestBody struct {
	io.ReadCloser
	elapsed time.Duration
}

func (b *timedHubRequestBody) Read(p []byte) (int, error) {
	start := time.Now()
	n, err := b.ReadCloser.Read(p)
	b.elapsed += time.Since(start)
	return n, err
}

type mongoProjectQueueTiming struct {
	gather, queued time.Duration
	width          int
}

type mongoWriteBackoff struct {
	duration time.Duration
	retries  int
}

type empty struct{}

type httpAPI struct {
	store           *Store
	ownerKey        string
	managedDispatch bool
	dispatchStep    DispatchStep
	dispatchControl DispatchControlStep
}

func NewHandler(store *Store, ownerKey string) (http.Handler, error) {
	return newHandler(&httpAPI{store: store, ownerKey: ownerKey})
}

// DispatchStep executes one reconciliation step using server-held platform credentials.
type DispatchStep func(context.Context, Actor, DispatchInput) (Dispatch, error)
type DispatchControlStep func(context.Context, Actor, DispatchControlInput) (Dispatch, error)

// NewManagedHandler keeps platform writes and verified results on the server.
func NewManagedHandler(store *Store, ownerKey string, dispatch DispatchStep, control DispatchControlStep) (http.Handler, error) {
	return newHandler(&httpAPI{store: store, ownerKey: ownerKey, managedDispatch: true, dispatchStep: dispatch, dispatchControl: control})
}

func newHandler(api *httpAPI) (http.Handler, error) {
	if !validOwnerKey(api.ownerKey) {
		return nil, errors.New("MANTIS_OWNER_TOKEN must have at least 32 non-whitespace characters")
	}
	store := api.store
	registry := registerHubTools(store)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.Handle(hubMCPPath, api.withActor(accessMCP, withTaskLinkPeer(registry.handler())))
	mux.Handle("GET "+APIPrefix+"/capabilities", api.withActor(accessREST, readResponse(func(ctx context.Context, actor Actor, _ *http.Request) (Capabilities, error) {
		capabilities, err := registry.capabilities(ctx, actor)
		capabilities.TaskLinks = true
		capabilities.MVPStages = true
		if err != nil {
			return capabilities, err
		}
		capabilities.TaskHierarchy, err = sqlite.TaskHierarchyAvailable(ctx, store.db)
		capabilities.TaskQuestions = true
		capabilities.RegistrationApproval = actor.Owner
		capabilities.CredentialLifecycle = actor.Owner
		capabilities.IndependentCredentials = actor.Owner
		capabilities.CredentialChannels = actor.Owner
		capabilities.AgentProjectGrants = actor.Owner
		capabilities.CredentialPermissions = actor.Owner
		return capabilities, err
	})))
	rest := api.restRoutes()
	registerEnrollmentRoutes(mux, rest, store)
	mux.Handle(APIPrefix+"/", api.withActor(accessREST, rest))
	return mux, nil
}

func (a *httpAPI) withActor(channel string, next http.Handler) http.Handler {
	return withHubActor(channel, next, func(ctx context.Context, token string) (Actor, error) {
		return a.store.Authenticate(ctx, token, a.ownerKey)
	})
}

func withHubActor(channel string, next http.Handler, authenticate func(context.Context, string) (Actor, error)) http.Handler {
	measureMongoBackoff := os.Getenv("MANTIS_HUB_MONGO_BACKOFF_TIMING") == "1"
	measureWrites := os.Getenv("MANTIS_HUB_LEASE_WRITE_TIMING") == "1"
	measurePostgresHeartbeat := os.Getenv("MANTIS_HUB_POSTGRES_HEARTBEAT_TIMING") == "1"
	measurePostgresClaim := os.Getenv("MANTIS_HUB_POSTGRES_CLAIM_TIMING") == "1"
	measurePostgresPool := measureWrites && os.Getenv("MANTIS_HUB_POSTGRES_POOL_TIMING") == "1"
	measureAuth := os.Getenv("MANTIS_HUB_TASK_CREATE_AUTH_TIMING") == "1"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		defer func() {
			slog.Debug("hub request", "method", r.Method, "route", r.Pattern, "duration", time.Since(start))
		}()
		kind, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		if !ok || !strings.EqualFold(kind, "Bearer") {
			writeFault(w, fault("UNAUTHORIZED", "Bearer authentication is required."))
			return
		}
		ctx := storage.WithCredentialRequestChannel(r.Context(), channel)
		var writeTiming *taskCreationTimingRequest
		if measureWrites && channel == accessREST && r.Method == http.MethodPost {
			switch r.URL.Path {
			case APIPrefix + "/tasks/claim", APIPrefix + "/tasks/heartbeat", APIPrefix + "/tasks/snapshot", APIPrefix + "/tasks/handoff":
				body := &timedHubRequestBody{ReadCloser: r.Body}
				writeTiming = &taskCreationTimingRequest{started: start, requestBody: body}
				if measurePostgresPool {
					writeTiming.postgresPool = &storage.PostgresPoolTiming{}
					ctx = storage.WithPostgresPoolTiming(ctx, writeTiming.postgresPool)
				}
			}
		}
		if channel == accessREST && r.Method == http.MethodPost {
			switch r.URL.Path {
			case APIPrefix + "/tasks/create", APIPrefix + "/tasks/create-batch":
				ctx = scylladb.WithTaskCreationTransportAuthentication(ctx)
			}
		}
		authStarted := time.Now()
		actor, err := authenticate(ctx, token)
		var authElapsed time.Duration
		if measureAuth || writeTiming != nil {
			authElapsed = time.Since(authStarted)
		}
		if r.Context().Err() != nil {
			return
		}
		if err != nil {
			writeFault(w, err)
			return
		}
		if measureAuth && channel == accessREST && r.Method == http.MethodPost && r.URL.Path == APIPrefix+"/tasks/create-batch" {
			w.Header().Set("Server-Timing", hubTiming("hub_auth", authElapsed))
			// The publication worker may report after the request is canceled.
			samples := make(chan scylladb.TaskCreationTiming, 1)
			ctx = scylladb.WithTaskCreationTiming(ctx, func(sample scylladb.TaskCreationTiming) {
				samples <- sample
			})
			ctx = context.WithValue(ctx, taskCreationTimingContext{}, taskCreationTimingRequest{started: start, samples: samples})
		}
		if timing := writeTiming; timing != nil {
			timing.authentication = authElapsed
			if measurePostgresHeartbeat && r.URL.Path == APIPrefix+"/tasks/heartbeat" {
				timing.postgresHeartbeat = &storage.PostgresHeartbeatTiming{}
				timing.heartbeatAuthentication = authElapsed
				ctx = storage.WithPostgresHeartbeatTiming(ctx, timing.postgresHeartbeat)
			}
			if measurePostgresClaim && r.URL.Path == APIPrefix+"/tasks/claim" {
				timing.postgresClaim = &storage.PostgresClaimTiming{Authentication: authElapsed}
				ctx = storage.WithPostgresClaimTiming(ctx, timing.postgresClaim)
			}
			if measureMongoBackoff {
				timing.mongoBackoff = make(map[storage.WriteConflictPhase]mongoWriteBackoff)
				timing.mongoQueue = &mongoProjectQueueTiming{}
				ctx = storage.WithProjectWriteQueueTiming(ctx, func(gather, queued time.Duration, width int) {
					*timing.mongoQueue = mongoProjectQueueTiming{gather: gather, queued: queued, width: width}
				})
				ctx = storage.WithWriteConflictTiming(ctx, func(phase storage.WriteConflictPhase, wait time.Duration) {
					sample := timing.mongoBackoff[phase]
					sample.duration += wait
					sample.retries++
					timing.mongoBackoff[phase] = sample
				})
			}
			ctx = context.WithValue(ctx, taskCreationTimingContext{}, *timing)
		}
		releaseCredential, permitted := permitHubCredential(w, r, token)
		if !permitted {
			return
		}
		defer releaseCredential()
		if channel == accessMCP && !boundMCPBody(w, r) {
			return
		}
		actor.accessChannel = channel
		r = r.WithContext(context.WithValue(ctx, actorContext{}, actor))
		if writeTiming != nil {
			r.Body = writeTiming.requestBody
		}
		next.ServeHTTP(w, r)
	})
}

func getActor(ctx context.Context) Actor {
	actor, _ := ctx.Value(actorContext{}).(Actor)
	return actor
}

func (a *httpAPI) restRoutes() *http.ServeMux {
	s := a.store
	m := http.NewServeMux()
	m.HandleFunc("GET "+APIPrefix+"/storage/identity", read(func(ctx context.Context, actor Actor, _ *http.Request) (storage.Identity, error) {
		return s.StorageIdentity(ctx, actor)
	}))
	m.HandleFunc("GET "+APIPrefix+"/whoami", readResponse(func(ctx context.Context, actor Actor, _ *http.Request) (IdentityReport, error) {
		return s.ReportIdentity(ctx, actor, PresenceInput{})
	}))
	m.HandleFunc("POST "+APIPrefix+"/whoami", action(s.reportIdentityInput))
	m.HandleFunc("POST "+APIPrefix+"/agents/{id}/rotate", read(func(ctx context.Context, a Actor, r *http.Request) (IssuedAgent, error) {
		return s.rotateAgent(ctx, a, r.PathValue("id"), r.URL.Query().Get("request_id"))
	}))
	registerAgentCredentialRoutes(m, s.RotateCredentials, s.RenewCredentials)
	registerIndependentCredentials(m, s)
	registerProjectGrantRoutes(m, s)
	m.HandleFunc("GET "+APIPrefix+"/projects", read(func(ctx context.Context, a Actor, _ *http.Request) ([]Project, error) { return s.Projects(ctx, a) }))
	m.HandleFunc("POST "+APIPrefix+"/projects", action(s.CreateProject))
	m.HandleFunc("POST "+APIPrefix+"/repositories", action(s.LinkRepository))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/repositories", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RepositoryBinding, error) {
		return s.ListRepositories(ctx, actor, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/repositories/{id}", read(func(ctx context.Context, actor Actor, r *http.Request) (RepositoryBinding, error) {
		return s.GetRepository(ctx, actor, r.PathValue("project"), r.PathValue("id"))
	}))
	registerTaskLinkRoutes(m, s)
	registerRepositoryBranchRoutes(m, s)
	registerRepositoryGraphRoutes(m, s)

	m.HandleFunc("POST "+APIPrefix+"/agents", action(s.CreateAgent))
	m.HandleFunc("POST "+APIPrefix+"/reviewers", action(s.CreateReviewer))
	m.HandleFunc("DELETE "+APIPrefix+"/agents/{id}", read(func(ctx context.Context, a Actor, r *http.Request) (empty, error) {
		return empty{}, s.revokeAgent(ctx, a, r.PathValue("id"), r.URL.Query().Get("request_id"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks", compressProjectJSON(read(func(ctx context.Context, a Actor, r *http.Request) ([]Task, error) {
		return s.listTasks(ctx, a, listTaskInput{Project: r.PathValue("project"), Change: r.URL.Query().Get("change")})
	})))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks/{task}", readCredentialTask(s.GetTask))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks/{task}/dispatch", read(func(ctx context.Context, actor Actor, r *http.Request) (TaskDispatchView, error) {
		return s.TaskDispatch(ctx, actor, r.PathValue("project"), r.PathValue("task"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/execution-projects", read(func(ctx context.Context, actor Actor, r *http.Request) ([]ExecutionProject, error) {
		return s.executionProjects(ctx, actor, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/dispatches", read(func(ctx context.Context, actor Actor, r *http.Request) ([]ProjectDispatchView, error) {
		return s.ProjectDispatches(ctx, actor, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/dispatches/{request}", read(func(ctx context.Context, actor Actor, r *http.Request) (DispatchLink, error) {
		return s.dispatchLink(ctx, actor, r.PathValue("project"), r.PathValue("request"))
	}))
	m.HandleFunc("POST "+APIPrefix+"/tasks/next", action(s.claimNextWithRules))
	m.HandleFunc("POST "+APIPrefix+"/tasks/claim", credentialAction("claim_task", s.ClaimTask))
	m.HandleFunc("POST "+APIPrefix+"/tasks/create", action(s.CreateTask))
	m.HandleFunc("POST "+APIPrefix+"/tasks/create-batch", action(s.CreateTasks))
	m.HandleFunc("POST "+APIPrefix+"/tasks/update", credentialAction("update_task", s.UpdateTask))
	m.HandleFunc("POST "+APIPrefix+"/tasks/reorder", action(s.ReorderTask))
	m.HandleFunc("POST "+APIPrefix+"/tasks/dependencies/add", action(s.AddTaskDependency))
	m.HandleFunc("POST "+APIPrefix+"/tasks/dependencies/remove", action(s.RemoveTaskDependency))
	m.HandleFunc("POST "+APIPrefix+"/tasks/resume/prepare", credentialAction("prepare_resume", s.PrepareResume))
	m.HandleFunc("POST "+APIPrefix+"/tasks/resume", credentialAction("resume_task", s.ResumeTask))
	m.HandleFunc("POST "+APIPrefix+"/tasks/heartbeat", credentialAction("heartbeat", s.heartbeatWithRules))
	m.HandleFunc("POST "+APIPrefix+"/tasks/notes", credentialAction("add_note", s.AddTaskNote))
	registerTaskQuestionRoutes(m, s)
	m.HandleFunc("POST "+APIPrefix+"/tasks/snapshot", credentialAction("save_snapshot", s.SaveSnapshot))
	m.HandleFunc("POST "+APIPrefix+"/tasks/release", credentialAction("release_task", s.ReleaseTask))
	m.HandleFunc("POST "+APIPrefix+"/tasks/handoff", credentialAction("handoff", s.Handoff))
	m.HandleFunc("POST "+APIPrefix+"/tasks/review", credentialAction("review_task", s.Review))
	m.HandleFunc("POST "+APIPrefix+"/tasks/review-batch", action(s.ReviewBatch))
	registerPendingReviewRoute(m, "", s.pendingReviews)
	m.HandleFunc("POST "+APIPrefix+"/dispatches/bindings", action(s.PutDispatchBinding))
	m.HandleFunc("POST "+APIPrefix+"/dispatches/auto-policy", action(s.PutAutoDispatchPolicy))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/dispatch-auto", read(func(ctx context.Context, a Actor, r *http.Request) (AutoDispatchPolicy, error) {
		return s.AutoDispatchPolicy(ctx, a, r.PathValue("project"))
	}))
	if !a.managedDispatch {
		m.HandleFunc("POST "+APIPrefix+"/dispatches/reserve", action(s.ReserveDispatch))
		m.HandleFunc("POST "+APIPrefix+"/dispatches/update", action(s.UpdateDispatch))
	}
	if a.managedDispatch {
		m.HandleFunc("POST "+APIPrefix+"/dispatches/submit", action(func(ctx context.Context, actor Actor, in DispatchInput) (Dispatch, error) {
			if a.dispatchStep == nil {
				return Dispatch{}, fault("CONFLICT", "This Hub has no configured execution platform.")
			}
			return a.dispatchStep(ctx, actor, in)
		}))
		m.HandleFunc("POST "+APIPrefix+"/dispatches/reconcile", action(func(ctx context.Context, actor Actor, in DispatchControlInput) (Dispatch, error) {
			if err := ownerOnly(actor); err != nil {
				return Dispatch{}, err
			}
			if a.dispatchControl == nil {
				return Dispatch{}, fault("CONFLICT", "This Hub has no configured execution platform.")
			}
			return a.dispatchControl(ctx, actor, in)
		}))
	}
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/mvp-stages", read(func(ctx context.Context, a Actor, r *http.Request) ([]StageProgress, error) {
		return s.stageProgress(ctx, a, projectRef{Project: r.PathValue("project")})
	}))
	m.HandleFunc("POST "+APIPrefix+"/mvp-stage", action(s.SetMVPStage))
	m.HandleFunc("POST "+APIPrefix+"/openspec/import", action(s.Import))
	m.HandleFunc("POST "+APIPrefix+"/openspec/import/preview", action(s.PreviewPlanBundle))
	m.HandleFunc("POST "+APIPrefix+"/openspec/import/apply", action(s.ApplyPlanBundle))
	m.HandleFunc("POST "+APIPrefix+"/openspec/stages", action(s.StartPlanStage))
	m.HandleFunc("POST "+APIPrefix+"/openspec/stages/files", action(s.PutPlanStageFile))
	m.HandleFunc("POST "+APIPrefix+"/openspec/stages/preview", action(s.PreviewPlanStage))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/changes/{change}/imports", read(func(ctx context.Context, actor Actor, r *http.Request) ([]PlanImportHistoryEntry, error) {
		return s.PlanImportHistory(ctx, actor, PlanImportHistoryInput{Project: r.PathValue("project"), Change: r.PathValue("change")})
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/changes/{change}/import-conflicts", read(func(ctx context.Context, actor Actor, r *http.Request) ([]PlanImportConflict, error) {
		return s.PlanImportConflicts(ctx, actor, PlanImportHistoryInput{Project: r.PathValue("project"), Change: r.PathValue("change")})
	}))
	m.HandleFunc("POST "+APIPrefix+"/openspec/import/conflicts/review", action(s.ReviewPlanImportConflict))
	registerWritebackRoutes(m, s)
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/agents", read(func(ctx context.Context, a Actor, r *http.Request) ([]Presence, error) {
		return s.Agents(ctx, a, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/plans", read(func(ctx context.Context, a Actor, r *http.Request) ([]Plan, error) {
		return s.Plans(ctx, a, r.PathValue("project"))
	}))
	registerBoardBootstrap(m, s.ReportIdentity, s.Projects, s.SnapshotProject)
	registerProjectEventRoutes(m, s.SnapshotProject, s.Events, s.streamEventPage)
	m.HandleFunc("POST "+APIPrefix+"/documents", credentialAction("put_document", s.PutDocument))
	m.HandleFunc("POST "+APIPrefix+"/documents/list", action(s.ListDocuments))
	m.HandleFunc("POST "+APIPrefix+"/documents/get", credentialAction("get_document", s.GetDocument))
	m.HandleFunc("POST "+APIPrefix+"/rules", action(s.PublishRule))
	m.HandleFunc("POST "+APIPrefix+"/rules/bind", action(s.BindRule))
	m.HandleFunc("POST "+APIPrefix+"/rules/resolve", action(s.Rules))
	m.HandleFunc("POST "+APIPrefix+"/rules/workspaces/status", action(s.GetRuleSyncStatus))
	m.HandleFunc("POST "+APIPrefix+"/rules/workspaces/sync", action(s.ReportRuleSync))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-sync-receipts", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleSyncReceipt, error) {
		return s.ListRuleSyncReceipts(ctx, actor, projectRef{Project: r.PathValue("project")})
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-sync-statuses", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleSyncOverview, error) {
		return s.ListRuleSyncStatuses(ctx, actor, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-management", read(func(ctx context.Context, actor Actor, r *http.Request) (RuleManagement, error) {
		return s.ReadRuleManagement(ctx, actor, RuleSetScope{Project: r.PathValue("project"), RepositoryID: r.URL.Query().Get("repository_id")})
	}))
	m.HandleFunc("GET "+APIPrefix+"/rule-sets", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleSetSelection, error) {
		return s.ListRuleSets(ctx, actor, ruleSetScopeFromQuery(r))
	}))
	m.HandleFunc("POST "+APIPrefix+"/rule-sets", action(s.CreateRuleSet))
	m.HandleFunc("PUT "+APIPrefix+"/rule-sets/files", action(s.PutRuleFile))
	m.HandleFunc("POST "+APIPrefix+"/rule-sets/releases", action(s.ReleaseRuleSet))
	m.HandleFunc("PUT "+APIPrefix+"/rule-sets/bindings", action(s.BindRuleSet))
	m.HandleFunc("DELETE "+APIPrefix+"/rule-sets/bindings", action(s.UnbindRuleSet))
	m.HandleFunc("PUT "+APIPrefix+"/rule-overrides", action(s.PutProjectRuleOverride))
	m.HandleFunc("POST "+APIPrefix+"/rule-overrides/get", action(s.GetProjectRuleOverride))
	m.HandleFunc("PUT "+APIPrefix+"/rule-grants", action(s.PutRuleGrant))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/agents/{agent}/rule-grants", read(func(ctx context.Context, actor Actor, r *http.Request) ([]RuleGrant, error) {
		return s.ListRuleGrants(ctx, actor, RuleGrantActor{Project: r.PathValue("project"), AgentID: r.PathValue("agent")})
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/rule-variables", read(func(ctx context.Context, actor Actor, r *http.Request) (ProjectRuleVariables, error) {
		return s.GetProjectRuleVariables(ctx, actor, projectRef{Project: r.PathValue("project")})
	}))
	m.HandleFunc("PUT "+APIPrefix+"/rule-variables", action(s.SetProjectRuleVariables))
	m.HandleFunc("GET "+APIPrefix+"/rule-sets/{slug}", read(func(ctx context.Context, actor Actor, r *http.Request) (RuleSetDetails, error) {
		in, err := ruleSetQueryFromRequest(r)
		if err != nil {
			return RuleSetDetails{}, err
		}
		return s.GetRuleSet(ctx, actor, in)
	}))
	m.HandleFunc("POST "+APIPrefix+"/memory", credentialAction("memory_put", s.PutMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/get", credentialAction("memory_get", s.GetMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/list", action(s.ListMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/export", action(s.ExportMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/delete", credentialAction("memory_delete", s.DeleteMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/files", action(s.PutMemoryFile))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/get", action(s.GetMemoryFile))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/pin", action(s.PinMemoryFile))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/retention", action(s.RetainMemoryFiles))
	m.HandleFunc("POST "+APIPrefix+"/knowledge/retention", action(s.RetainKnowledge))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/head", action(s.GetMemoryFileHead))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/sync", action(s.SyncMemoryFile))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/sync/receipt", action(s.ReadMemoryFileSyncReceipt))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/list", action(s.ListMemoryFileConflicts))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/get", action(s.GetMemoryFileConflict))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/resolve", action(s.ResolveMemoryFileConflict))
	m.HandleFunc("POST "+APIPrefix+"/memory/files/conflicts/resolve/receipt", action(s.ReadMemoryFileResolutionReceipt))
	m.HandleFunc("POST "+APIPrefix+"/memory/search", action(s.SearchMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/search/rebuild", action(s.RebuildMemorySearch))
	m.HandleFunc("POST "+APIPrefix+"/memory/history", credentialAction("memory_history", s.MemoryHistory))
	return m
}

func ruleSetScopeFromQuery(r *http.Request) RuleSetScope {
	query := r.URL.Query()
	return RuleSetScope{Project: query.Get("project"), RepositoryID: query.Get("repository_id")}
}

func read[T any](fn func(context.Context, Actor, *http.Request) (T, error)) http.HandlerFunc {
	return readResponse(func(ctx context.Context, actor Actor, r *http.Request) (T, error) {
		if actor.credentialPolicy != "" {
			var zero T
			return zero, credentialPermissionDenied()
		}
		return fn(ctx, actor, r)
	})
}

func hubTiming(name string, duration time.Duration) string {
	return name + ";dur=" + strconv.FormatFloat(float64(duration)/float64(time.Millisecond), 'f', 3, 64)
}

// readResponse is also used by routes that enforce an explicit credential operation.
func readResponse[T any](fn func(context.Context, Actor, *http.Request) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		res, err := fn(r.Context(), getActor(r.Context()), r)
		if r.Context().Err() != nil {
			return
		}
		if err != nil {
			writeFault(w, err)
			return
		}
		if timing, ok := r.Context().Value(taskCreationTimingContext{}).(taskCreationTimingRequest); ok {
			if timing.requestBody == nil {
				// ScyllaDB task-creation diagnostics retain their existing boundary.
				w.Header().Add("Server-Timing", hubTiming("hub_system", time.Since(timing.started)))
			}
			if pool := timing.postgresPool; pool != nil {
				duration, count := pool.Sample()
				if count > 0 {
					w.Header().Add("Server-Timing", hubTiming("pg_pool_acquire", duration)+";desc="+strconv.FormatInt(count, 10))
				}
			}
			if claim := timing.postgresClaim; claim != nil && claim.ObservedProjectLock {
				w.Header().Add("Server-Timing", hubTiming("pg_claim_auth", claim.Authentication))
				w.Header().Add("Server-Timing", hubTiming("pg_claim_transaction", claim.Transaction))
				w.Header().Add("Server-Timing", hubTiming("pg_claim_detail", claim.Detail))
				w.Header().Add("Server-Timing", hubTiming("pg_claim_mutation", claim.Mutation))
				w.Header().Add("Server-Timing", hubTiming("pg_claim_receipt_commit", claim.ReceiptCommit))
				w.Header().Add("Server-Timing", hubTiming("pg_claim_project_lock", claim.ProjectLock))
			}
			if heartbeat := timing.postgresHeartbeat; heartbeat != nil && heartbeat.Lease > 0 {
				w.Header().Add("Server-Timing", hubTiming("pg_heartbeat_auth", timing.heartbeatAuthentication))
				w.Header().Add("Server-Timing", hubTiming("pg_heartbeat_lease", heartbeat.Lease))
				w.Header().Add("Server-Timing", hubTiming("pg_heartbeat_rules", heartbeat.Rules))
				w.Header().Add("Server-Timing", "pg_heartbeat_rule_serialization;desc="+strconv.Itoa(heartbeat.RuleSerializationConflicts))
				if heartbeat.ObservedLease {
					w.Header().Add("Server-Timing", hubTiming("pg_heartbeat_lease_lock", heartbeat.LeaseLock))
				}
				if heartbeat.ObservedRules {
					w.Header().Add("Server-Timing", hubTiming("pg_heartbeat_rules_lock", heartbeat.RulesLock))
				}
			}
			if queue := timing.mongoQueue; queue != nil && queue.width > 0 {
				w.Header().Add("Server-Timing", hubTiming("mongo_batch_gather", queue.gather)+";desc="+strconv.Itoa(queue.width))
				w.Header().Add("Server-Timing", hubTiming("mongo_batch_queue", queue.queued))
			}
			if timing.mongoBackoff != nil {
				var total mongoWriteBackoff
				for _, phase := range []storage.WriteConflictPhase{storage.WriteConflictAdmission, storage.WriteConflictMutation, storage.WriteConflictCommit} {
					sample := timing.mongoBackoff[phase]
					total.duration += sample.duration
					total.retries += sample.retries
					w.Header().Add("Server-Timing", hubTiming("mongo_backoff_"+string(phase), sample.duration)+";desc="+strconv.Itoa(sample.retries))
				}
				w.Header().Add("Server-Timing", hubTiming("mongo_backoff", total.duration)+";desc="+strconv.Itoa(total.retries))
			}
			select {
			case sample := <-timing.samples:
				w.Header().Add("Server-Timing", hubTiming("scylla_queue", sample.Queue))
				w.Header().Add("Server-Timing", hubTiming("scylla_publication", sample.Publication))
				w.Header().Add("Server-Timing", hubTiming("scylla_batch_start", sample.Started)+";desc="+strconv.Itoa(sample.Attempts))
				for _, phase := range []struct {
					name     string
					duration time.Duration
				}{
					{"admission", sample.Admission}, {"pin", sample.Pin}, {"plan", sample.Plan},
					{"stage", sample.Stage}, {"witness", sample.Witness}, {"head", sample.Head},
					{"cleanup", sample.Cleanup}, {"other", sample.Other},
					{"pin_initial_read", sample.PinInitialRead}, {"pin_register", sample.PinRegister}, {"pin_confirm", sample.PinConfirm},
					{"pin_wait", sample.PinWait}, {"pin_other", sample.PinOther},
				} {
					w.Header().Add("Server-Timing", hubTiming("scylla_phase_"+phase.name, phase.duration))
				}
			default:
			}
			if timing.requestBody != nil {
				writeTimedHubJSON(w, res, timing)
				return
			}
		}
		writeJSON(w, http.StatusOK, res)
	}
}

func action[In, Out any](fn func(context.Context, Actor, In) (Out, error)) http.HandlerFunc {
	return limitedAction((4<<20)+1, fn)
}

// registrationBodyLimit bounds the public invitation and proof endpoints.
const registrationBodyLimit = 4 << 10

// limitedAction uses the same JSON contract with an endpoint-specific size limit.
func limitedAction[In, Out any](limit int64, fn func(context.Context, Actor, In) (Out, error)) http.HandlerFunc {
	return read(func(ctx context.Context, actor Actor, r *http.Request) (Out, error) {
		var input In
		var zero Out
		if err := decodeActionBody(r.Body, limit, &input); err != nil {
			return zero, err
		}
		return fn(ctx, actor, input)
	})
}

func decodeActionBody(body io.Reader, limit int64, input any) error {
	limited := &io.LimitedReader{R: body, N: limit + 1}
	dec := json.NewDecoder(limited)
	dec.DisallowUnknownFields()
	err := dec.Decode(input)
	if limited.N == 0 {
		return fault("TOO_LARGE", "Request body exceeds the Hub limit.")
	}
	if err != nil {
		return fault("VALIDATION", "Request body must match the Hub JSON contract.")
	}
	var extra any
	err = dec.Decode(&extra)
	if limited.N == 0 {
		return fault("TOO_LARGE", "Request body exceeds the Hub limit.")
	}
	if !errors.Is(err, io.EOF) {
		return fault("VALIDATION", "Expected exactly one JSON object.")
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	setJSONHeaders(w.Header())
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Debug("hub response closed", "status", status)
	}
}

func setJSONHeaders(headers http.Header) {
	headers.Set("Content-Type", "application/json")
	headers.Set("Cache-Control", "no-store")
}

func writeFault(w http.ResponseWriter, err error) {
	f := PublicFault(err)
	var status int
	switch f.Code {
	case "UNAUTHORIZED":
		status = http.StatusUnauthorized
		w.Header().Set("WWW-Authenticate", "Bearer")
	case "FORBIDDEN":
		status = http.StatusForbidden
	case "NOT_FOUND":
		status = http.StatusNotFound
	case "VALIDATION":
		status = http.StatusBadRequest
	case "RULE_TEMPLATE":
		status = http.StatusUnprocessableEntity
	case "TOO_LARGE":
		status = http.StatusRequestEntityTooLarge
	case "UNSUPPORTED_MEDIA_TYPE":
		status = http.StatusUnsupportedMediaType
	case "RATE_LIMITED":
		status = http.StatusTooManyRequests
	case "COMMIT_UNKNOWN", "STORAGE_UNAVAILABLE":
		status = http.StatusServiceUnavailable
	case "CONFLICT", "LEASE_LOST", "DEPS_UNMET", "NOT_CLAIMABLE", "VERSION_CONFLICT", "DEPENDENCY_CYCLE", "CURSOR_RESET", "STORAGE_FROZEN":
		status = http.StatusConflict
	default:
		status = http.StatusInternalServerError
		slog.Error("Hub request failed", "code", f.Code, "stack", string(debug.Stack()))
	}
	writeJSON(w, status, f)
}

func ruleSetQueryFromRequest(r *http.Request) (RuleSetQuery, error) {
	query := r.URL.Query()
	in := RuleSetQuery{RuleSetScope: ruleSetScopeFromQuery(r), RuleSet: r.PathValue("slug")}
	if raw := query.Get("release"); raw != "" {
		var err error
		in.Release, err = strconv.Atoi(raw)
		if err != nil || in.Release < 1 {
			return RuleSetQuery{}, fault("VALIDATION", "Release must be a positive integer.")
		}
	}
	if raw := query.Get("draft"); raw != "" {
		var err error
		in.Draft, err = strconv.ParseBool(raw)
		if err != nil {
			return RuleSetQuery{}, fault("VALIDATION", "Draft must be true or false.")
		}
	}
	return in, nil
}
