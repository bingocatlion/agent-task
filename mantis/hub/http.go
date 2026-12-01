package hub

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

// APIPrefix selects the Hub API without colliding with LoopForge platform tasks.
const APIPrefix = "/api/hub/v1"

type actorContext struct{}
type empty struct{}
type reviewReply struct {
	Acknowledged int `json:"acknowledged"`
}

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
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.Handle("/mcp", api.withActor(api.mcpHandler()))
	mux.HandleFunc("POST "+APIPrefix+"/agents/enroll", action(func(ctx context.Context, _ Actor, in EnrollInput) (IssuedAgent, error) { return store.Enroll(ctx, in) }))
	mux.Handle(APIPrefix+"/", api.withActor(api.restRoutes()))
	return mux, nil
}

func (a *httpAPI) withActor(next http.Handler) http.Handler {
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
		actor, err := a.store.Authenticate(r.Context(), token, a.ownerKey)
		if err != nil {
			writeFault(w, err)
			return
		}
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), actorContext{}, actor)))
	})
}

func getActor(ctx context.Context) Actor {
	actor, _ := ctx.Value(actorContext{}).(Actor)
	return actor
}

func (a *httpAPI) restRoutes() http.Handler {
	s := a.store
	m := http.NewServeMux()
	m.HandleFunc("GET "+APIPrefix+"/whoami", read(func(_ context.Context, a Actor, _ *http.Request) (Actor, error) { return a, nil }))
	m.HandleFunc("POST "+APIPrefix+"/whoami", action(s.Identify))
	m.HandleFunc("POST "+APIPrefix+"/agents/enrollment", action(s.CreateEnrollment))
	m.HandleFunc("POST "+APIPrefix+"/agents/{id}/rotate", read(func(ctx context.Context, a Actor, r *http.Request) (IssuedAgent, error) {
		return s.RotateAgent(ctx, a, r.PathValue("id"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects", read(func(ctx context.Context, a Actor, _ *http.Request) ([]Project, error) { return s.Projects(ctx, a) }))
	m.HandleFunc("POST "+APIPrefix+"/projects", action(s.CreateProject))
	m.HandleFunc("POST "+APIPrefix+"/agents", action(s.CreateAgent))
	m.HandleFunc("DELETE "+APIPrefix+"/agents/{id}", read(func(ctx context.Context, a Actor, r *http.Request) (empty, error) {
		return empty{}, s.RevokeAgent(ctx, a, r.PathValue("id"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks", read(func(ctx context.Context, a Actor, r *http.Request) ([]Task, error) {
		return s.ListTasks(ctx, a, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks/{task}", read(func(ctx context.Context, a Actor, r *http.Request) (TaskDetail, error) {
		return s.GetTask(ctx, a, r.PathValue("project"), r.PathValue("task"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/tasks/{task}/dispatch", read(func(ctx context.Context, actor Actor, r *http.Request) (TaskDispatchView, error) {
		return s.TaskDispatch(ctx, actor, r.PathValue("project"), r.PathValue("task"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/dispatches", read(func(ctx context.Context, actor Actor, r *http.Request) ([]ProjectDispatchView, error) {
		return s.ProjectDispatches(ctx, actor, r.PathValue("project"))
	}))
	m.HandleFunc("POST "+APIPrefix+"/tasks/next", action(s.ClaimNext))
	m.HandleFunc("POST "+APIPrefix+"/tasks/heartbeat", action(s.Heartbeat))
	m.HandleFunc("POST "+APIPrefix+"/tasks/snapshot", action(s.SaveSnapshot))
	m.HandleFunc("POST "+APIPrefix+"/tasks/handoff", action(s.Handoff))
	m.HandleFunc("POST "+APIPrefix+"/tasks/review", action(s.Review))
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
	m.HandleFunc("POST "+APIPrefix+"/openspec/import", action(s.Import))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/changes/{change}/pending", read(func(ctx context.Context, a Actor, r *http.Request) ([]PendingTask, error) {
		return s.Pending(ctx, a, r.PathValue("project"), r.PathValue("change"))
	}))
	m.HandleFunc("POST "+APIPrefix+"/openspec/ack", action(func(ctx context.Context, a Actor, in SyncInput) (reviewReply, error) {
		n, err := s.Acknowledge(ctx, a, in)
		return reviewReply{n}, err
	}))
	m.HandleFunc("POST "+APIPrefix+"/openspec/conflict", action(func(ctx context.Context, a Actor, in SyncInput) (reviewReply, error) {
		n, err := s.RecordWritebackConflict(ctx, a, in)
		return reviewReply{n}, err
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/agents", read(func(ctx context.Context, a Actor, r *http.Request) ([]Presence, error) {
		return s.Agents(ctx, a, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/plans", read(func(ctx context.Context, a Actor, r *http.Request) ([]Plan, error) {
		return s.Plans(ctx, a, r.PathValue("project"))
	}))
	m.HandleFunc("GET "+APIPrefix+"/projects/{project}/events", read(func(ctx context.Context, a Actor, r *http.Request) (EventPage, error) {
		var after int64
		if query := r.URL.Query().Get("after"); query != "" {
			value, err := strconv.ParseInt(query, 10, 64)
			if err != nil {
				return EventPage{}, fault("VALIDATION", "Invalid event cursor.")
			}
			after = value
		}
		return s.Events(ctx, a, r.PathValue("project"), after)
	}))
	m.HandleFunc("POST "+APIPrefix+"/documents", action(s.PutDocument))
	m.HandleFunc("POST "+APIPrefix+"/documents/list", action(s.ListDocuments))
	m.HandleFunc("POST "+APIPrefix+"/documents/get", action(s.GetDocument))
	m.HandleFunc("POST "+APIPrefix+"/rules", action(s.PublishRule))
	m.HandleFunc("POST "+APIPrefix+"/rules/bind", action(s.BindRule))
	m.HandleFunc("POST "+APIPrefix+"/rules/resolve", action(s.Rules))
	m.HandleFunc("POST "+APIPrefix+"/memory", action(s.PutMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/search", action(s.SearchMemory))
	m.HandleFunc("POST "+APIPrefix+"/memory/history", action(s.MemoryHistory))
	return m
}

func read[T any](fn func(context.Context, Actor, *http.Request) (T, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		res, err := fn(r.Context(), getActor(r.Context()), r)
		if err != nil {
			writeFault(w, err)
			return
		}
		writeJSON(w, http.StatusOK, res)
	}
}

func action[In, Out any](fn func(context.Context, Actor, In) (Out, error)) http.HandlerFunc {
	return read(func(ctx context.Context, actor Actor, r *http.Request) (Out, error) {
		var input In
		var zero Out
		dec := json.NewDecoder(io.LimitReader(r.Body, (4<<20)+1))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&input); err != nil {
			return zero, fault("VALIDATION", "Request body must match the Hub JSON contract.")
		}
		var extra any
		if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
			return zero, fault("VALIDATION", "Expected exactly one JSON object.")
		}
		return fn(ctx, actor, input)
	})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		slog.Debug("hub response closed", "status", status)
	}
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
	case "CONFLICT", "LEASE_LOST":
		status = http.StatusConflict
	default:
		status = http.StatusInternalServerError
		slog.Error("Hub request failed", "code", f.Code, "stack", string(debug.Stack()))
	}
	writeJSON(w, status, f)
}

type taskInput struct {
	Project string `json:"project"`
	TaskID  string `json:"task_id"`
}

func (a *httpAPI) mcpHandler() http.Handler {
	s := a.store
	srv := mcp.NewServer(&mcp.Implementation{Name: "mantis-hub", Version: "0.1.0"}, nil)
	tool(srv, "whoami", "Return the current Hub identity.", s.Identify)
	tool(srv, "list_projects", "List projects visible to the current identity.", func(ctx context.Context, a Actor, _ empty) ([]Project, error) { return s.Projects(ctx, a) })
	tool(srv, "next_task", "Atomically claim the next ready task and return its resume context.", s.ClaimNext)
	tool(srv, "heartbeat", "Renew an active task lease.", s.Heartbeat)
	tool(srv, "save_snapshot", "Store resumable work and renew its lease.", s.SaveSnapshot)
	tool(srv, "handoff", "Commit a handoff with a stable request_id; optionally claim another task.", s.Handoff)
	tool(srv, "review_task", "Approve or reject a task with an Owner credential, the inspected submission revision, and a stable review request ID.", s.Review)
	tool(srv, "get_resume_context", "Read a task, the newest snapshot and its notes.", func(ctx context.Context, a Actor, in taskInput) (TaskDetail, error) {
		return s.GetTask(ctx, a, in.Project, in.TaskID)
	})
	tool(srv, "put_document", "Store a versioned project, change or task document.", s.PutDocument)
	tool(srv, "list_documents", "List accessible document metadata.", s.ListDocuments)
	tool(srv, "get_document", "Read a version of an accessible document.", s.GetDocument)
	tool(srv, "get_rules", "Get the effective rules for codex, claude or cursor.", s.Rules)
	tool(srv, "memory_put", "Save versioned project, task or private Agent memory.", s.PutMemory)
	tool(srv, "memory_search", "Search the latest visible memory entries.", s.SearchMemory)
	tool(srv, "memory_history", "Read the accessible versions of a memory key.", s.MemoryHistory)
	tool(srv, "list_plans", "List imported plans in one project.", func(ctx context.Context, a Actor, in Project) ([]Plan, error) { return s.Plans(ctx, a, in.ID) })
	tool(srv, "list_tasks", "List tasks in one project.", func(ctx context.Context, a Actor, in ClaimInput) ([]Task, error) {
		return s.ListTasks(ctx, a, in.Project)
	})
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return srv }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
}

func tool[In, Out any](srv *mcp.Server, name, description string, fn func(context.Context, Actor, In) (Out, error)) {
	mcp.AddTool(srv, &mcp.Tool{Name: name, Description: description}, func(ctx context.Context, _ *mcp.CallToolRequest, in In) (*mcp.CallToolResult, map[string]any, error) {
		out, err := fn(ctx, getActor(ctx), in)
		if err == nil {
			return nil, map[string]any{"data": out}, nil
		}
		f := PublicFault(err)
		if f.Code == "INTERNAL" {
			slog.Error("Hub tool failed", "tool", name, "stack", string(debug.Stack()))
		}
		b, encodeErr := json.Marshal(f)
		if encodeErr != nil {
			return nil, nil, encodeErr
		}
		return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}, nil, nil
	})
}
