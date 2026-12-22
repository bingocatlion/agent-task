package hub

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"runtime/debug"
	"sort"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub/storage"
)

// hubMCPPath is the direct Streamable HTTP endpoint advertised to clients.
const hubMCPPath = "/mcp"

// Capabilities describes the installed Hub API and tools visible to a caller.
type Capabilities struct {
	TaskHierarchy          bool     `json:"task_hierarchy,omitempty"`
	TaskLinks              bool     `json:"task_links,omitempty"`
	TaskQuestions          bool     `json:"task_questions,omitempty"`
	MVPStages              bool     `json:"mvp_stages,omitempty"`
	APIVersion             string   `json:"api_version"`
	MCPPath                string   `json:"mcp_path"`
	MCPTransports          []string `json:"mcp_transports"`
	MCPTools               []string `json:"mcp_tools"`
	RegistrationApproval   bool     `json:"registration_approval,omitempty"`
	CredentialLifecycle    bool     `json:"credential_lifecycle,omitempty"`
	IndependentCredentials bool     `json:"independent_credentials,omitempty"`
	CredentialChannels     bool     `json:"credential_channels,omitempty"`
	AgentProjectGrants     bool     `json:"agent_project_grants,omitempty"`
	CredentialPermissions  bool     `json:"credential_permissions,omitempty"`
}

// toolAccess is the existing Hub role policy at discovery time. Domain
// methods separately check the requested project, credential and task.
type toolAccess uint8

const (
	readerTool       toolAccess = iota + 1 // Reads available to authenticated credentials.
	writerTool                             // Writes allowed for project Agents and the Owner.
	workerTool                             // Work that requires an Agent identity and lease.
	ownerTool                              // Operations reserved for the Owner.
	reviewerTool                           // Decisions from an independent human.
	ruleDraftTool                          // Object and channel are fenced by the rule draft transaction.
	ruleOverrideTool                       // Project and channel are fenced by the override transaction.
)

// permits reports whether the caller has a role that may invoke the tool.
func (t toolAccess) permits(actor Actor) bool {
	switch t {
	case readerTool, ruleDraftTool, ruleOverrideTool:
		return actor.ID != ""
	case writerTool:
		return actor.Owner || actor.Scope == "write" || actor.Scope == "admin"
	case workerTool:
		return !actor.Owner && (actor.Scope == "write" || actor.Scope == "admin")
	case ownerTool:
		return actor.Owner
	case reviewerTool:
		return actor.Owner || actor.Reviewer
	default:
		return false
	}
}

type mcpRegistry struct {
	server        *mcp.Server
	access        map[string]toolAccess
	ruleGrants    func(context.Context, Actor) (bool, bool, error)
	resolveWindow mcpWindowResolver
}

// newMCPRegistry builds the shared schema registry. Each authenticated HTTP
// request uses its own actor when filtering the current tool list.
func newMCPRegistry(grants func(context.Context, Actor) (bool, bool, error), instructions string, windows mcpWindowResolver) *mcpRegistry {
	options := &mcp.ServerOptions{Instructions: instructions}
	if windows != nil {
		options.Capabilities = &mcp.ServerCapabilities{
			Logging: &mcp.LoggingCapabilities{}, Experimental: map[string]any{MCPWindowMeta: MCPWindowCapability()},
		}
	}
	r := &mcpRegistry{
		server:        mcp.NewServer(&mcp.Implementation{Name: "mantis-hub", Version: "0.1.0"}, options),
		access:        make(map[string]toolAccess),
		ruleGrants:    grants,
		resolveWindow: windows,
	}
	r.server.AddReceivingMiddleware(r.filterTools)
	return r
}

// filterTools returns a copy of the list so concurrent requests never mutate
// shared tool metadata. The SDK keeps ownership of its pagination cursor.
func (r *mcpRegistry) filterTools(next mcp.MethodHandler) mcp.MethodHandler {
	return func(ctx context.Context, method string, req mcp.Request) (mcp.Result, error) {
		ctx, release, err := r.mcpWindowContext(ctx, method, req)
		if err != nil {
			return nil, PublicFault(err)
		}
		if release != nil {
			defer release()
		}
		actor := getActor(ctx)
		if actor.credentialPolicy != "" && (strings.HasPrefix(method, "prompts/") || strings.HasPrefix(method, "resources/")) {
			return nil, credentialPermissionDenied()
		}
		res, err := next(ctx, method, req)
		if method != "tools/list" || err != nil {
			return res, err
		}
		page := res.(*mcp.ListToolsResult)
		filtered := *page
		filtered.Tools = make([]*mcp.Tool, 0, len(page.Tools))
		draft, override, err := r.discoverRuleGrants(ctx, actor)
		if err != nil {
			return nil, PublicFault(err)
		}
		for _, tool := range page.Tools {
			if r.access[tool.Name].discoverable(actor, draft, override) && credentialToolVisible(actor, tool.Name) {
				filtered.Tools = append(filtered.Tools, tool)
			}
		}
		return &filtered, nil
	}
}

func (r *mcpRegistry) discoverRuleGrants(ctx context.Context, actor Actor) (bool, bool, error) {
	if r.ruleGrants == nil {
		return false, false, nil
	}
	return r.ruleGrants(ctx, actor)
}

func (t toolAccess) discoverable(actor Actor, draft, override bool) bool {
	switch t {
	case ruleDraftTool:
		return draft
	case ruleOverrideTool:
		return override
	default:
		return t.permits(actor)
	}
}

// listTaskInput keeps the published list schema independent of queue filters.
type listTaskInput struct {
	Project string `json:"project"`
	Change  string `json:"change,omitempty"`
}

type taskInput struct {
	Project string `json:"project"`
	TaskID  string `json:"task_id"`
}

// capabilities derives REST discovery from the same policy as tools/list.
func (r *mcpRegistry) capabilities(ctx context.Context, actor Actor) (Capabilities, error) {
	draft, override, err := r.discoverRuleGrants(ctx, actor)
	if err != nil {
		return Capabilities{}, err
	}
	names := make([]string, 0, len(r.access))
	for name, access := range r.access {
		if access.discoverable(actor, draft, override) && credentialToolVisible(actor, name) {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return Capabilities{
		APIVersion: hubAPIVersion, MCPPath: hubMCPPath,
		MCPTransports: []string{"streamable-http", "stdio"}, MCPTools: names,
	}, nil
}

// handler serves stateless MCP so every HTTP request authenticates independently.
func (r *mcpRegistry) handler() http.Handler {
	return mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return r.server }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
}

// registerHubTools registers the published schemas and their authorization roles.
func registerHubTools(s *Store) *mcpRegistry {
	srv := newMCPRegistry(s.discoverRuleGrants, hubInstructions, s.resolveMCPWindow)
	registerHubSession(srv.server, mcpHubSession{instructions: hubInstructions, readRules: s.readPromptRules,
		readResume: s.readMCPResumeContext, rulesResource: s.mcpRulesResource})
	registerCollaborationTools(srv, s)
	registerTaskQuestionTools(srv, s)
	registerTaskLinkTools(srv, s)
	tool(srv, workerTool, "instance_heartbeat", "Report liveness for this registered instance.", func(ctx context.Context, a Actor, _ empty) (empty, error) { return s.instanceLifecycle(ctx, a, false) })
	tool(srv, workerTool, "exit_instance", "Close this instance and invalidate its credential. Submit or release work first.", func(ctx context.Context, a Actor, _ empty) (empty, error) { return s.instanceLifecycle(ctx, a, true) })
	tool(srv, readerTool, "whoami", "Return the current Hub identity. Supply request_id with machine or model to retry a presence update safely.", s.reportIdentityInput)
	tool(srv, ownerTool, "import_openspec_checklist", "Import one parsed tasks.md checklist. Reuse request_id after a lost response.", s.Import)
	tool(srv, ownerTool, "preview_openspec", "Preview an OpenSpec bundle without publishing tasks. Reuse request_id to recover the original preview.", s.PreviewPlanBundle)
	tool(srv, ownerTool, "apply_openspec", "Publish an inspected OpenSpec bundle using its manifest fingerprint.", s.ApplyPlanBundle)
	tool(srv, ownerTool, "list_openspec_imports", "Read recent OpenSpec import previews and publication receipts for an authorized change.", s.PlanImportHistory)
	tool(srv, ownerTool, "list_openspec_import_conflicts", "List pending import conflicts that require an Owner to review the source or version.", s.PlanImportConflicts)
	tool(srv, ownerTool, "review_openspec_import_conflict", "Record that an Owner reviewed an import conflict.", s.ReviewPlanImportConflict)
	tool(srv, ownerTool, "start_openspec_stage", "Register a file manifest for a segmented OpenSpec import.", s.StartPlanStage)
	tool(srv, ownerTool, "put_openspec_stage_file", "Upload one immutable OpenSpec file from a registered manifest.", s.PutPlanStageFile)
	tool(srv, ownerTool, "preview_openspec_stage", "Build an immutable preview from a complete staged OpenSpec manifest.", s.PreviewPlanStage)
	tool(srv, ownerTool, "link_repo", "Register a project-scoped Git repository and OpenSpec root. Reuse request_id after a lost response.", s.LinkRepository)
	tool(srv, readerTool, "list_repositories", "List repository bindings in an authorized project for branch and code graph queries.", func(ctx context.Context, a Actor, in projectRef) ([]RepositoryBinding, error) {
		return s.ListRepositories(ctx, a, in.Project)
	})
	registerRepositoryBranchTools(srv, s)
	registerRepositoryGraphTools(srv, s)
	tool(srv, readerTool, "list_projects", "List projects visible to the current identity.", func(ctx context.Context, a Actor, _ empty) ([]Project, error) { return s.Projects(ctx, a) })
	tool(srv, workerTool, "next_task", "Atomically claim the next ready task and report its current rules digest. Reload get_rules if rules_changed is true.", s.claimNextWithRules)
	tool(srv, workerTool, "claim_task", "Atomically claim a particular eligible task and return its resume context.", s.ClaimTask)
	tool(srv, workerTool, "prepare_resume", "Issue a short-lived credential for an active lease held by this Agent.", s.PrepareResume)
	tool(srv, workerTool, "resume_task", "Exchange a recovery credential for a new generation of the same attempt.", s.ResumeTask)
	tool(srv, workerTool, "heartbeat", "Renew the active lease and optionally record progress. Reload get_rules if rules_changed is true. Reuse request_id to recover the original renewal receipt.", s.heartbeatWithRules)
	tool(srv, writerTool, "add_note", "Append a note and renew the active Agent lease when provided. Reuse request_id to retry the same note after a lost response.", s.AddTaskNote)
	tool(srv, workerTool, "save_snapshot", "Store resumable work and renew its lease. Reuse request_id to recover the original receipt after a lost response.", s.SaveSnapshot)
	tool(srv, writerTool, "release_task", "Release a held lease or force release an inspected lease as Owner.", s.ReleaseTask)
	tool(srv, workerTool, "handoff", "Commit a handoff with a stable request_id; optionally claim another task.", s.Handoff)
	tool(srv, reviewerTool, "review_task", "Approve or reject an inspected submission as an independent Owner or Reviewer.", s.Review)
	tool(srv, reviewerTool, "review_tasks", "Review inspected submissions and return independent item results.", s.ReviewBatch)
	tool(srv, ownerTool, "create_reviewer", "Issue a project-scoped credential for a human Reviewer.", s.CreateReviewer)
	tool(srv, readerTool, "get_resume_context", "Read a task, the newest snapshot and its notes.", func(ctx context.Context, a Actor, in taskInput) (TaskDetail, error) {
		return s.GetTask(ctx, a, in.Project, in.TaskID)
	})
	tool(srv, readerTool, "get_task", "Read task details, dependencies and the current edit version.", func(ctx context.Context, a Actor, in taskInput) (TaskDetail, error) {
		return s.GetTask(ctx, a, in.Project, in.TaskID)
	})
	tool(srv, writerTool, "create_task", "Create one task using a stable request ID.", s.CreateTask)
	tool(srv, writerTool, "create_tasks", "Atomically create tasks and link their prerequisite references.", s.CreateTasks)
	tool(srv, writerTool, "update_task", "Update an unclaimed task using its current edit version.", s.UpdateTask)
	tool(srv, writerTool, "reorder_task", "Reorder tasks within the same queue group using both current task versions.", s.ReorderTask)
	tool(srv, writerTool, "add_dependency", "Add a prerequisite using the current task version.", s.AddTaskDependency)
	tool(srv, writerTool, "remove_dependency", "Remove a prerequisite using the current task version.", s.RemoveTaskDependency)
	tool(srv, writerTool, "put_document", "Store a versioned project, change or task document.", s.PutDocument)
	tool(srv, readerTool, "list_documents", "List accessible document metadata.", s.ListDocuments)
	tool(srv, readerTool, "get_document", "Read a version of an accessible document.", s.GetDocument)
	tool(srv, readerTool, "get_rules", "Get the effective rules for codex, claude or cursor.", s.Rules)
	tool(srv, writerTool, "memory_put", "Save versioned project, task or private Agent memory.", s.PutMemory)
	tool(srv, readerTool, "memory_get", "Read the current or specified visible revision of one memory key.", s.GetMemory)
	tool(srv, readerTool, "memory_list", "List authorized memory summaries with a continuation cursor.", s.ListMemory)
	tool(srv, readerTool, "memory_export", "Export an authorized page of latest memory as JSONL or Markdown.", s.ExportMemory)
	tool(srv, writerTool, "memory_delete", "Soft-delete an inspected memory version using a stable request ID.", s.DeleteMemory)
	tool(srv, ownerTool, "memory_file_put", "Back up a supported text file under a machine and logical path.", s.PutMemoryFile)
	tool(srv, ownerTool, "memory_file_get", "Read a specified or current revision of an authorized file backup.", s.GetMemoryFile)
	tool(srv, ownerTool, "memory_file_pin", "Set whether an exact file revision is protected from retention cleanup.", s.PinMemoryFile)
	tool(srv, ownerTool, "prune_memory_files", "Preview or prune expired workspace file revisions.", s.RetainMemoryFiles)
	tool(srv, ownerTool, "prune_project_knowledge", "Preview retention cleanup or explicitly apply it to an authorized project.", s.RetainKnowledge)
	tool(srv, ownerTool, "rebuild_memory_search", "Rebuild the local memory search projection from authorized project revisions. Reuse request_id to recover the completed rebuild report.", s.RebuildMemorySearch)
	tool(srv, ownerTool, "memory_file_head", "Read the current memory file version, digest and deletion state.", s.GetMemoryFileHead)
	tool(srv, ownerTool, "memory_file_sync", "Publish a memory file against its observed version or stage it for conflict review.", s.SyncMemoryFile)
	tool(srv, ownerTool, "memory_file_sync_receipt", "Read the original workspace sync receipt using its request ID and input digest.", s.ReadMemoryFileSyncReceipt)
	tool(srv, ownerTool, "memory_file_conflicts", "List pending memory file conflicts for Owner review.", s.ListMemoryFileConflicts)
	tool(srv, ownerTool, "memory_file_conflict", "Read the base, current and incoming copies of a memory file conflict.", s.GetMemoryFileConflict)
	tool(srv, ownerTool, "memory_file_conflict_resolve", "Record a reviewed decision against the current memory file version.", s.ResolveMemoryFileConflict)
	tool(srv, ownerTool, "memory_file_resolution_receipt", "Read the original memory file decision receipt using its request ID and input digest.", s.ReadMemoryFileResolutionReceipt)
	tool(srv, readerTool, "memory_search", "Search the latest visible memory entries.", s.SearchMemory)
	tool(srv, readerTool, "memory_history", "Read the accessible versions of a memory key.", s.MemoryHistory)
	tool(srv, readerTool, "list_mvp_stages", "Read project MVP phase progress. Reviewed completions and synced OpenSpec checkboxes are counted separately.", s.stageProgress)
	tool(srv, readerTool, "list_plans", "List imported plans in one project.", func(ctx context.Context, a Actor, in Project) ([]Plan, error) { return s.Plans(ctx, a, in.ID) })
	tool(srv, readerTool, "list_tasks", "List tasks in one project.", s.listTasks)
	return srv
}

// tool uses the same policy for discovery and for cached tool invocations.
func tool[In, Out any](registry *mcpRegistry, access toolAccess, name, description string, fn func(context.Context, Actor, In) (Out, error)) {
	registry.access[name] = access
	mcp.AddTool(registry.server, &mcp.Tool{Name: name, Description: description}, func(ctx context.Context, _ *mcp.CallToolRequest, in In) (*mcp.CallToolResult, map[string]any, error) {
		actor := getActor(ctx)
		if !access.permits(actor) {
			return mcpFault(name, fault("FORBIDDEN", "This identity is not authorized to use the tool."))
		}
		if actor.credentialPolicy != "" {
			var err error
			ctx, err = authorizeCredentialTool(ctx, actor, name, in)
			if err != nil {
				return mcpFault(name, err)
			}
		}
		out, err := fn(ctx, actor, in)
		if err != nil {
			return mcpFault(name, err)
		}
		return nil, map[string]any{"data": filterCredentialOutcome(ctx, actor, in, out)}, nil
	})
}

// credentialToolVisible lists an operation only when at least one matching object can be used.
func credentialToolVisible(actor Actor, name string) bool {
	if actor.credentialPolicy == "" || name == "whoami" {
		return true
	}
	resource, action := "task", credentialTaskTools[name]
	if action == "" {
		resource, action = "document", credentialDocumentTools[name]
	}
	if action == "" {
		resource, action = "memory", credentialMemoryTools[name]
	}
	if action == "" {
		return false
	}
	items, err := storage.CredentialPermissions(actor.credentialPolicy)
	if err != nil {
		return false
	}
	for _, item := range items {
		if item.Resource != resource || item.Action != action || (item.Channel != accessMCP && item.Channel != storage.CredentialChannelBoth) {
			continue
		}
		if resource == "memory" && !credentialMemoryToolUsable(actor, name, item.ResourceID) {
			continue
		}
		return true
	}
	return false
}

func credentialMemoryToolUsable(actor Actor, name, resourceID string) bool {
	if !actor.Owner && strings.HasPrefix(resourceID, "agent:") && !strings.HasPrefix(resourceID, "agent:"+actor.ID+":") {
		return false
	}
	return name != "memory_history" || !strings.Contains(resourceID, ":version:")
}

var credentialDocumentTools = map[string]string{"get_document": storage.CredentialDocumentRead, "put_document": storage.CredentialDocumentWrite}

var credentialMemoryTools = map[string]string{
	"memory_get": storage.CredentialMemoryRead, "memory_history": storage.CredentialMemoryRead,
	"memory_put": storage.CredentialMemoryWrite, "memory_delete": storage.CredentialMemoryDelete,
}

var credentialTaskTools = map[string]string{
	"get_task": readTaskPermission, "update_task": updateTaskPermission,
	"claim_task": storage.CredentialTaskClaim, "heartbeat": storage.CredentialTaskHeartbeat,
	"add_note": storage.CredentialTaskNote, "save_snapshot": storage.CredentialTaskSnapshot,
	"prepare_resume": storage.CredentialTaskResume, "resume_task": storage.CredentialTaskResume,
	"release_task": storage.CredentialTaskRelease, "handoff": storage.CredentialTaskHandoff,
	"review_task":       storage.CredentialTaskReview,
	askTaskQuestionTool: storage.CredentialTaskAsk, answerTaskQuestionTool: storage.CredentialTaskAnswer,
	listTaskQuestionsTool: storage.CredentialTaskRead,
	createTaskLinkTool:    storage.CredentialTaskLink, deleteTaskLinkTool: storage.CredentialTaskLink,
	listTaskLinksTool: storage.CredentialTaskRead,
}

// authorizeCredentialTool checks the decoded object even for previously discovered tools.
func authorizeCredentialTool(ctx context.Context, actor Actor, name string, in any) (context.Context, error) {
	if name == "whoami" {
		if presence, ok := in.(PresenceInput); ok && presence == (PresenceInput{}) {
			return ctx, nil
		}
		return ctx, credentialPermissionDenied()
	}
	if action := credentialDocumentTools[name]; action != "" {
		switch in := in.(type) {
		case DocumentRef:
			return authorizeDocumentCredential(ctx, actor, in, action)
		case DocumentInput:
			return authorizeDocumentCredential(ctx, actor, in.DocumentRef, action)
		}
	}
	if action := credentialMemoryTools[name]; action != "" {
		switch in := in.(type) {
		case MemoryRef:
			return authorizeMemoryCredential(ctx, actor, in, action)
		case MemoryInput:
			return authorizeMemoryCredential(ctx, actor, memoryQueryRef(in.MemoryQuery), action)
		case MemoryDeleteInput:
			return authorizeMemoryCredential(ctx, actor, in.MemoryRef, action)
		case MemoryQuery:
			return authorizeMemoryCredential(ctx, actor, memoryQueryRef(in), action)
		}
	}
	if action := credentialTaskTools[name]; action != "" {
		switch in := in.(type) {
		case taskInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case UpdateTaskInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case ClaimTaskInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case heartbeatRuleInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case TaskNoteInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case AskTaskQuestionInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case AnswerTaskQuestionInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case ListTaskQuestionsInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case CreateTaskLinkInput:
			return authorizeTaskCredential(ctx, actor, in.Source.Project, in.Source.TaskID, action)
		case DeleteTaskLinkInput:
			return authorizeTaskCredential(ctx, actor, in.Source.Project, in.Source.TaskID, action)
		case ListTaskLinksInput:
			return authorizeTaskCredential(ctx, actor, in.Anchor.Project, in.Anchor.TaskID, action)
		case SnapshotInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case PrepareResumeInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case ResumeTaskInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case ReleaseTaskInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case ReviewInput:
			return authorizeTaskCredential(ctx, actor, in.Project, in.TaskID, action)
		case HandoffInput:
			ctx = storage.WithTaskHandoffOperation(ctx, in.Project, in.TaskID, in.ClaimNext, in.Snapshot != nil)
			if storage.AllowsCredentialOperation(ctx, actor.credentialPolicy, actor.Project) {
				return ctx, nil
			}
		}
	}
	return ctx, credentialPermissionDenied()
}

// mcpFault preserves the public error structure used by existing MCP clients.
func mcpFault(name string, err error) (*mcp.CallToolResult, map[string]any, error) {
	f := PublicFault(err)
	if f.Code == "INTERNAL" {
		slog.Error("Hub tool failed", "tool", name, "stack", string(debug.Stack()))
	}
	b, encodeErr := json.Marshal(f)
	if encodeErr != nil {
		return nil, nil, encodeErr
	}
	// The typed SDK serializes a nil map as structuredContent:null. MCP
	// clients expect an object when the field is present, including on errors.
	details := map[string]any{"code": f.Code, "message": f.Message}
	return &mcp.CallToolResult{IsError: true, Content: []mcp.Content{&mcp.TextContent{Text: string(b)}}}, details, nil
}
