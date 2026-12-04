package hub_test

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"mantis.local/mantis/hub"
)

type createdWork struct {
	Ref  string   `json:"ref"`
	Task hub.Task `json:"task"`
}

type createdBatch struct {
	Tasks []createdWork `json:"tasks"`
}

// TestTaskBatch_MCPResolvesReferencesAndReplaysAtomically uses the public
// tool contract to prove graph validation and persisted success receipts.
func TestTaskBatch_MCPResolvesReferencesAndReplaysAtomically(t *testing.T) {
	f := newDispatchFixture(t)
	server := httptest.NewServer(f.server)
	t.Cleanup(server.Close)
	worker := connect(t, server.URL, f.token)
	owner := connect(t, server.URL, dispatchOwner)
	cyclic := map[string]any{
		"project": "demo", "request_id": "cycle",
		"tasks": []map[string]any{
			{"ref": "prepare", "title": "Prepare", "depends_on_refs": []string{"execute"}},
			{"ref": "execute", "title": "Execute", "depends_on_refs": []string{"prepare"}},
		},
	}
	_, err := call[createdBatch](t.Context(), worker, "create_tasks", cyclic)
	if code := hub.PublicFault(err).Code; code != "DEPENDENCY_CYCLE" {
		t.Fatalf("batch cycle returned %s, want DEPENDENCY_CYCLE: %v", code, err)
	}
	existing := exercise[[]hub.Task](t, owner, "list_tasks", hub.ClaimInput{Project: "demo"})
	if len(existing) != 1 {
		t.Fatalf("failed batch created tasks: %d total", len(existing))
	}

	commands := []map[string]any{
		{"ref": "execute", "title": "Execute", "priority": 20, "depends_on_refs": []string{"prepare"}},
		{"ref": "prepare", "title": "Prepare"},
	}
	batch := map[string]any{"project": "demo", "request_id": "batch", "tasks": commands}
	first := exercise[createdBatch](t, worker, "create_tasks", batch)
	second := exercise[createdBatch](t, worker, "create_tasks", batch)
	if len(first.Tasks) != 2 || len(second.Tasks) != 2 || first.Tasks[0].Ref != "execute" ||
		first.Tasks[0].Task.ID != second.Tasks[0].Task.ID || first.Tasks[1].Task.ID != second.Tasks[1].Task.ID {
		t.Fatal("creation did not return stable IDs in reference order")
	}
	execute, prepare := first.Tasks[0].Task.ID, first.Tasks[1].Task.ID
	_, err = call[*hub.Claim](t.Context(), worker, "claim_task", hub.ClaimTaskInput{Project: "demo", TaskID: execute})
	if code := hub.PublicFault(err).Code; code != "DEPS_UNMET" {
		t.Fatalf("batch dependency was not enforced: %s", code)
	}
	detail := exercise[hub.TaskDetail](t, worker, "get_task", hub.ClaimTaskInput{Project: "demo", TaskID: execute})
	if len(detail.Dependencies) != 1 || detail.Dependencies[0].ID != prepare {
		t.Fatalf("wrong prerequisite: %+v", detail.Dependencies)
	}
	commands[0]["title"] = "Different payload"
	_, err = call[createdBatch](t.Context(), worker, "create_tasks", batch)
	if code := hub.PublicFault(err).Code; code != "CONFLICT" {
		t.Fatalf("same request ID with different payload returned %s", code)
	}
}

// TestTaskEdit_RESTGuardsVersionScopeAndWorkflow covers metadata edits,
// dependency edits and Owner-only status transitions on the real REST mux.
func TestTaskEdit_RESTGuardsVersionScopeAndWorkflow(t *testing.T) {
	f := newDispatchFixture(t)
	var work hub.Task
	f.request(t, http.MethodPost, "/tasks/create", f.token, map[string]any{
		"project": "demo", "request_id": "manual", "title": "Manual work", "description": "Working reference", "labels": []string{"backend"},
	}, http.StatusOK, &work)
	if work.ID == "" || work.Version != 1 || work.Status != "todo" {
		t.Fatalf("bad created task: %+v", work)
	}
	identity := map[string]any{"project": "demo", "task_id": work.ID, "expected_version": work.Version}
	edit := map[string]any{"project": "demo", "task_id": work.ID, "expected_version": work.Version, "title": "Edited work", "priority": 42}
	f.request(t, http.MethodPost, "/tasks/update", f.token, edit, http.StatusOK, &work)
	if work.Title != "Edited work" || work.Priority != 42 || work.Version != 2 {
		t.Fatalf("bad updated task: %+v", work)
	}
	var fault hub.Fault
	f.request(t, http.MethodPost, "/tasks/update", f.token, edit, http.StatusConflict, &fault)
	if fault.Code != "VERSION_CONFLICT" {
		t.Fatalf("stale edit returned %s", fault.Code)
	}
	identity["expected_version"] = work.Version
	identity["status"] = "blocked"
	f.request(t, http.MethodPost, "/tasks/update", f.token, identity, http.StatusForbidden, nil)
	f.request(t, http.MethodPost, "/tasks/update", dispatchOwner, identity, http.StatusOK, &work)
	if work.Status != "blocked" || work.Version != 3 {
		t.Fatalf("bad Owner status transition: %+v", work)
	}
	identity["expected_version"] = work.Version
	identity["status"] = "done"
	f.request(t, http.MethodPost, "/tasks/update", dispatchOwner, identity, http.StatusBadRequest, nil)
	identity["status"] = "todo"
	f.request(t, http.MethodPost, "/tasks/update", dispatchOwner, identity, http.StatusOK, &work)

	var claim hub.Claim
	f.request(t, http.MethodPost, "/tasks/claim", f.token, hub.ClaimTaskInput{Project: "demo", TaskID: work.ID}, http.StatusOK, &claim)
	identity["expected_version"] = work.Version
	delete(identity, "status")
	identity["title"] = "Attempt to change active work"
	f.request(t, http.MethodPost, "/tasks/update", f.token, identity, http.StatusConflict, &fault)
	f.request(t, http.MethodPost, "/tasks/update", f.token, map[string]any{
		"project": "private", "task_id": work.ID, "expected_version": work.Version, "title": "Cross project",
	}, http.StatusForbidden, nil)
}

// TestTaskDependency_ManualOverrideSurvivesReimport proves source metadata
// and the effective dependency graph are kept in agreement across commands.
func TestTaskDependency_ManualOverrideSurvivesReimport(t *testing.T) {
	f := newDispatchFixture(t)
	owner, err := f.store.Authenticate(t.Context(), dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	in := hub.ImportInput{Project: "demo", Change: "overrides", Entries: []hub.ImportEntry{
		{Key: "base", Title: "Original prerequisite", Fingerprint: strings.Repeat("a", 64)},
		{Key: "work", Title: "Task with a prior prerequisite", Fingerprint: strings.Repeat("b", 64), Dependencies: []string{"base"}},
	}}
	tasks, err := f.store.Import(t.Context(), owner, in)
	requireNoError(t, err)
	base, work := tasks[0], tasks[1]
	edit := map[string]any{
		"project": "demo", "task_id": work.ID, "prerequisite_id": base.ID, "expected_version": 1,
	}
	var result hub.TaskDetail
	f.request(t, http.MethodPost, "/tasks/dependencies/remove", f.token, edit, http.StatusOK, &result)
	if len(result.Dependencies) != 0 || result.Version != 2 {
		t.Fatalf("source edge is still active or version unchanged: %+v", result.Task)
	}

	// A reverse link is now legal. Restoring the original would cause a cycle.
	edit["task_id"], edit["prerequisite_id"] = base.ID, work.ID
	f.request(t, http.MethodPost, "/tasks/dependencies/add", f.token, edit, http.StatusOK, &result)
	if len(result.Dependencies) != 1 || result.Dependencies[0].ID != work.ID {
		t.Fatalf("reverse dependency missing: %+v", result.Dependencies)
	}
	edit["task_id"], edit["prerequisite_id"], edit["expected_version"] = work.ID, base.ID, 2
	var rejected hub.Fault
	f.request(t, http.MethodPost, "/tasks/dependencies/add", f.token, edit, http.StatusConflict, &rejected)
	if rejected.Code != "DEPENDENCY_CYCLE" {
		t.Fatalf("cycle returned %s", rejected.Code)
	}

	reimported, err := f.store.Import(t.Context(), owner, in)
	requireNoError(t, err)
	if reimported[0].ID != base.ID || reimported[1].ID != work.ID {
		t.Fatal("reimport replaced existing task identities")
	}
	current, err := f.store.GetTask(t.Context(), owner, "demo", work.ID)
	requireNoError(t, err)
	if len(current.Dependencies) != 0 || current.Version != 2 {
		t.Fatalf("reimport reactivated an overridden source edge: %+v", current.Task)
	}
	_, err = f.store.CreateProject(t.Context(), owner, hub.Project{ID: "other"})
	requireNoError(t, err)
	outside, err := f.store.Import(t.Context(), owner, hub.ImportInput{Project: "other", Change: in.Change, Entries: in.Entries})
	requireNoError(t, err)
	edit["prerequisite_id"] = outside[0].ID
	f.request(t, http.MethodPost, "/tasks/dependencies/add", f.token, edit, http.StatusNotFound, nil)
}

// TestManualTask_ApprovalDoesNotEnqueueOpenSpecWriteback prevents an Owner's
// approval from creating a checklist acknowledgement for a synthetic key.
func TestManualTask_ApprovalDoesNotEnqueueOpenSpecWriteback(t *testing.T) {
	f := newDispatchFixture(t)
	var work hub.Task
	f.request(t, http.MethodPost, "/tasks/create", f.token, map[string]any{
		"project": "demo", "change": "runner", "request_id": "manual", "title": "Untracked test",
	}, http.StatusOK, &work)
	var claim hub.Claim
	f.request(t, http.MethodPost, "/tasks/claim", f.token, hub.ClaimTaskInput{Project: "demo", TaskID: work.ID}, http.StatusOK, &claim)
	var handoff hub.HandoffResult
	f.request(t, http.MethodPost, "/tasks/handoff", f.token, hub.HandoffInput{
		LeaseInput: hub.LeaseInput{Project: "demo", TaskID: work.ID, ClaimToken: claim.Token},
		ToStatus:   "review", Note: "Check the result", RequestID: "handoff",
	}, http.StatusOK, &handoff)
	var approved hub.TaskDetail
	f.request(t, http.MethodPost, "/tasks/review", dispatchOwner, hub.ReviewInput{
		Project: "demo", TaskID: work.ID, Verdict: "approve", RequestID: "approve", ExpectedRevision: &claim.Attempt,
	}, http.StatusOK, &approved)
	if approved.Status != "done" || approved.SpecSyncStatus != "" {
		t.Fatalf("manual approval returned unexpected writeback status: %+v", approved.Task)
	}
	var pending []hub.PendingTask
	f.request(t, http.MethodGet, "/projects/demo/changes/runner/pending", dispatchOwner, nil, http.StatusOK, &pending)
	if len(pending) != 0 {
		t.Fatal("manually created task leaked into OpenSpec writeback")
	}
}

// TestTaskBatch_RetriesAfterCommittedResponseWasLost drops a real HTTP
// connection after the command commits, then replays the same request.
func TestTaskBatch_RetriesAfterCommittedResponseWasLost(t *testing.T) {
	f := newDispatchFixture(t)
	const endpoint = hub.APIPrefix + "/tasks/create-batch"
	var lost atomic.Bool
	committed := make(chan []byte, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != endpoint || lost.Swap(true) {
			f.server.ServeHTTP(w, r)
			return
		}
		buffer := httptest.NewRecorder()
		f.server.ServeHTTP(buffer, r)
		if buffer.Code != http.StatusOK {
			t.Errorf("first create returned HTTP %d", buffer.Code)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		committed <- buffer.Body.Bytes()
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(server.Close)

	request := func() (*http.Response, error) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+endpoint, strings.NewReader(
			`{"project":"demo","request_id":"lost-receipt","tasks":[{"ref":"left","title":"Left"},{"ref":"right","title":"Right"}]}`,
		))
		requireNoError(t, err)
		req.Header.Set("Authorization", "Bearer "+f.token)
		return server.Client().Do(req)
	}
	// Go does not retry this POST on transport loss because the client did
	// not mark it retryable. Receipt reconciliation happens in the Hub.
	unexpected, err := request()
	if err == nil {
		requireNoError(t, unexpected.Body.Close())
		t.Fatal("expected transport loss after commit")
	}
	response, err := request()
	requireNoError(t, err)
	defer func() { requireNoError(t, response.Body.Close()) }()
	got, err := io.ReadAll(response.Body)
	requireNoError(t, err)
	var original []byte
	select {
	case original = <-committed:
	default:
		t.Fatal("connection failure occurred before the response could be recorded")
	}
	if response.StatusCode != http.StatusOK || !bytes.Equal(got, original) {
		t.Fatal("replay did not return the original committed receipt")
	}
	owner, err := f.store.Authenticate(t.Context(), dispatchOwner, dispatchOwner)
	requireNoError(t, err)
	events, err := f.store.Events(t.Context(), owner, "demo", 0)
	requireNoError(t, err)
	created := 0
	for _, event := range events.Items {
		if event.Kind == "task_created" {
			created++
		}
	}
	if created != 2 {
		t.Fatalf("expected two task creation events, got %d", created)
	}
}

func TestTaskEdit_ReplaysMetadataAndDependencyCommandsWithTheirOriginalVersion(t *testing.T) {
	f := newDispatchFixture(t)
	var tasks []hub.Task
	const project = "demo"
	f.request(t, http.MethodGet, "/projects/demo/tasks", dispatchOwner, nil, http.StatusOK, &tasks)
	var prerequisite hub.Task
	f.request(t, http.MethodPost, "/tasks/create", dispatchOwner, hub.CreateTaskInput{
		Project: project, RequestID: "new-prerequisite", TaskDraft: hub.TaskDraft{Title: "A prerequisite"},
	}, http.StatusOK, &prerequisite)
	task := tasks[0]
	input := map[string]any{"project": project, "task_id": task.ID, "expected_version": task.Version,
		"title": "Edited title", "request_id": "metadata-edit"}
	var edited, duplicate hub.TaskDetail
	f.request(t, http.MethodPost, "/tasks/update", dispatchOwner, input, http.StatusOK, &edited)
	f.request(t, http.MethodPost, "/tasks/update", dispatchOwner, input, http.StatusOK, &duplicate)
	if edited.Title != "Edited title" || edited.Version != task.Version+1 || duplicate.Version != edited.Version {
		t.Fatal("metadata replay did not recover its committed revision")
	}
	input["title"] = "Different title"
	var conflict hub.Fault
	f.request(t, http.MethodPost, "/tasks/update", dispatchOwner, input, http.StatusConflict, &conflict)
	if conflict.Code != "CONFLICT" {
		t.Fatalf("reuse of the same edit key returned %s", conflict.Code)
	}
	dependency := map[string]any{"project": project, "task_id": task.ID, "prerequisite_id": prerequisite.ID,
		"expected_version": edited.Version, "request_id": "dependency-edit"}
	var added, replayed hub.TaskDetail
	f.request(t, http.MethodPost, "/tasks/dependencies/add", dispatchOwner, dependency, http.StatusOK, &added)
	f.request(t, http.MethodPost, "/tasks/dependencies/add", dispatchOwner, dependency, http.StatusOK, &replayed)
	if added.Version != edited.Version+1 || replayed.Version != added.Version {
		t.Fatal("dependency replay did not recover its committed revision")
	}
}

func TestTaskReorder_RESTChangesBoardAndClaimOrderAndRejectsStaleAnchor(t *testing.T) {
	f := newDispatchFixture(t)
	var reviewer hub.IssuedAgent
	f.request(t, http.MethodPost, "/reviewers", dispatchOwner, hub.ReviewerInput{Project: "demo", Name: "Reviewer"}, http.StatusOK, &reviewer)
	var batch hub.CreateTasksResult
	f.request(t, http.MethodPost, "/tasks/create-batch", f.token, hub.CreateTasksInput{
		Project: "demo", RequestID: "board-items",
		Tasks: []hub.BatchTaskDraft{
			{Ref: "one", TaskDraft: hub.TaskDraft{Title: "One", Labels: []string{"reorder-fixture"}}},
			{Ref: "two", TaskDraft: hub.TaskDraft{Title: "Two", Labels: []string{"reorder-fixture"}}},
			{Ref: "three", TaskDraft: hub.TaskDraft{Title: "Three", Labels: []string{"reorder-fixture"}}},
		},
	}, http.StatusOK, &batch)
	one, two, three := batch.Tasks[0].Task, batch.Tasks[1].Task, batch.Tasks[2].Task
	input := map[string]any{
		"project": "demo", "task_id": three.ID, "expected_version": three.Version, "request_id": "move-first",
		"anchor_id": one.ID, "expected_anchor_version": one.Version, "side": "before",
	}
	const route = "/tasks/reorder"
	f.request(t, http.MethodPost, route, reviewer.Token, input, http.StatusForbidden, nil)
	const audit = "/projects/demo/audit"
	f.request(t, http.MethodGet, audit, reviewer.Token, nil, http.StatusForbidden, nil)
	var received, replayed hub.TaskDetail
	f.request(t, http.MethodPost, route, f.token, input, http.StatusOK, &received)
	f.request(t, http.MethodPost, route, f.token, input, http.StatusOK, &replayed)
	if received.ID != three.ID || received.Version <= three.Version || replayed.Version != received.Version {
		t.Fatalf("reordering did not retain its replayed task version: %+v, %+v", received.Task, replayed.Task)
	}

	input["request_id"], input["expected_version"] = "stale-anchor", received.Version
	var fault hub.Fault
	f.request(t, http.MethodPost, route, f.token, input, http.StatusConflict, &fault)
	if fault.Code != "VERSION_CONFLICT" {
		t.Fatalf("a changed anchor should reject the command, got %s", fault.Code)
	}
	var auditPage hub.EventPage
	f.request(t, http.MethodGet, audit+"?after=0", dispatchOwner, nil, http.StatusOK, &auditPage)
	reorders := 0
	for _, item := range auditPage.Items {
		if item.Kind == "task_reordered" && item.TaskID == three.ID {
			reorders++
		}
	}
	if reorders != 1 {
		t.Fatalf("owner audit should contain one accepted reorder, got %d", reorders)
	}
	var board []hub.Task
	f.request(t, http.MethodGet, "/projects/demo/tasks", f.token, nil, http.StatusOK, &board)
	var ids []string
	for _, task := range board {
		if task.Change == three.Change {
			ids = append(ids, task.ID)
		}
	}
	if len(ids) != 3 || ids[0] != three.ID || ids[1] != one.ID || ids[2] != two.ID {
		t.Fatalf("board did not order the moved task before its anchor: %v", ids)
	}
	var claim hub.Claim
	f.request(t, http.MethodPost, "/tasks/next", f.token, hub.ClaimInput{Project: "demo", Change: three.Change, Labels: []string{"reorder-fixture"}}, http.StatusOK, &claim)
	if claim.ID != three.ID {
		t.Fatalf("Agent claim ignored the persisted queue order: %+v", claim.Task)
	}
}

func TestTaskBoard_DoesNotReportServerFaultWhenBrowserCancels(t *testing.T) {
	f := newDispatchFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, hub.APIPrefix+"/projects/demo/snapshot", nil)
	req.Header.Set("Authorization", "Bearer "+f.token)
	out := httptest.NewRecorder()
	f.server.ServeHTTP(out, req)
	if out.Code == http.StatusInternalServerError || out.Body.Len() != 0 {
		t.Fatalf("a disconnected board request produced an error response: HTTP %d %s", out.Code, out.Body)
	}
}
