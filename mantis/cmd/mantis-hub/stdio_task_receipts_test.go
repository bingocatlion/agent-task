// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestStdioProxy_ReplaysKeyedTaskWrites(t *testing.T) {
	const addressEnv = "MANTIS_STDIO_TASK_RECEIPT_TEST_URL"
	if address := os.Getenv(addressEnv); address != "" {
		if err := stdioProxy(t.Context(), []string{"-url", address}); err != nil {
			t.Fatal(err)
		}
		os.Exit(0)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	store, err := hub.Open(filepath.Join(t.TempDir(), "hub.db"), hub.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const ownerKey = "synthetic-stdio-task-receipt-owner-local"
	owner, err := store.Authenticate(ctx, ownerKey, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, hub.Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	agent, err := store.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "stdio worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	handler, err := hub.NewHandler(store, ownerKey)
	if err != nil {
		t.Fatal(err)
	}

	type observedCall struct {
		args, result json.RawMessage
	}
	failures := map[string]string{
		"claim_task": "lost-response", "save_snapshot": "truncated-response", "handoff": "commit-unknown",
		"heartbeat": "lost-response", "review_task": "lost-response",
		"resume_task": "truncated-response", "review_tasks": "lost-response",
		"import_openspec_checklist": "lost-response", "create_task": "truncated-response",
		"update_task": "commit-unknown", "add_dependency": "lost-response",
		"remove_dependency": "truncated-response", "reorder_task": "lost-response",
		"create_tasks": "lost-response", "put_document": "truncated-response", "memory_put": "commit-unknown",
		"create_project": "lost-response", "admin_create_agent": "truncated-response",
		"whoami": "commit-unknown", "publish_rule": "lost-response", "memory_delete": "truncated-response",
		"start_openspec_stage": "lost-response", "put_openspec_stage_file": "truncated-response",
		"preview_openspec_stage": "commit-unknown", "apply_openspec": "lost-response",
		"mark_spec_synced": "lost-response",
	}
	var mutex sync.Mutex
	calls := make(map[string][]observedCall)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		call, ok, err := readStdioFixtureCall(request)
		if err != nil {
			http.Error(w, "cannot read fixture request", http.StatusBadRequest)
			return
		}
		mode, intercepted := failures[call.Params.Name]
		if !ok || !intercepted {
			handler.ServeHTTP(w, request)
			return
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		var wire struct {
			Result json.RawMessage
			Error  json.RawMessage
		}
		if err := json.Unmarshal(response.Body.Bytes(), &wire); err != nil || len(wire.Result) == 0 {
			t.Errorf("unable to record %s result: HTTP %d, %v, protocol error %s", call.Params.Name, response.Code, err, wire.Error)
			http.Error(w, "fixture could not read result", http.StatusInternalServerError)
			return
		}
		mutex.Lock()
		calls[call.Params.Name] = append(calls[call.Params.Name], observedCall{args: call.Params.Arguments, result: wire.Result})
		first := len(calls[call.Params.Name]) == 1
		mutex.Unlock()
		if !first {
			mode = ""
		}
		writeStdioFixtureResponse(t, w, response, call.ID, mode)
	}))
	defer server.Close()

	connect := func(token string) *mcp.ClientSession {
		t.Helper()
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStdioProxy_ReplaysKeyedTaskWrites$")
		cmd.Env = append(os.Environ(), addressEnv+"="+server.URL, "MANTIS_TOKEN="+token)
		cmd.Stderr = os.Stderr
		client := mcp.NewClient(&mcp.Implementation{Name: "stdio-task-receipt-fixture", Version: "1"}, nil)
		session, err := client.Connect(ctx, &mcp.CommandTransport{Command: cmd}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return session
	}
	worker := connect(agent.Token)
	defer worker.Close()
	send := func(session *mcp.ClientSession, tool string, args any) (*mcp.CallToolResult, error) {
		return session.CallTool(ctx, &mcp.CallToolParams{Name: tool, Arguments: args})
	}
	assertCalls := func(tool string, want int) []observedCall {
		t.Helper()
		mutex.Lock()
		defer mutex.Unlock()
		got := calls[tool]
		if len(got) != want {
			t.Fatalf("%s made %d calls; want %d", tool, len(got), want)
		}
		return append([]observedCall(nil), got...)
	}
	recover := func(session *mcp.ClientSession, tool string, input any, out any) {
		t.Helper()
		result, err := send(session, tool, input)
		if err != nil || result == nil || result.IsError {
			t.Fatalf("%s did not recover its committed response: %v", tool, err)
		}
		got := assertCalls(tool, 2)
		if !bytes.Equal(got[0].args, got[1].args) || !bytes.Equal(got[0].result, got[1].result) {
			t.Fatalf("%s changed the original parameters or result", tool)
		}
		data, err := json.Marshal(result.StructuredContent)
		if err != nil {
			t.Fatal(err)
		}
		envelope := struct{ Data any }{Data: out}
		if err := json.Unmarshal(data, &envelope); err != nil {
			t.Fatal(err)
		}
	}
	ownerClient := connect(ownerKey)
	defer ownerClient.Close()
	var project hub.Project
	recover(ownerClient, "create_project", hub.Project{ID: "recovered", UnblockOn: "done", RequestID: "stdio-project"}, &project)
	if project.ID != "recovered" || project.UnblockOn != "done" {
		t.Fatalf("unexpected recovered project: %+v", project)
	}
	var issued hub.IssuedAgent
	recover(ownerClient, "admin_create_agent", hub.AgentInput{Project: project.ID, Name: "Recovered agent", Scope: "write", RequestID: "stdio-agent"}, &issued)
	if issued.Project != project.ID || issued.Token == "" {
		t.Fatal("the original Agent credential is missing")
	}
	var identity hub.IdentityReport
	recover(worker, "whoami", hub.IdentityInput{PresenceInput: hub.PresenceInput{Machine: "test-machine"}, RequestID: "stdio-presence"}, &identity)
	if identity.PresenceReceipt == nil || identity.PresenceReceipt.Machine != "test-machine" {
		t.Fatal("the original presence receipt is missing")
	}
	var rule hub.Rule
	recover(ownerClient, "publish_rule", hub.RuleInput{Slug: "stdio-rule", Body: "Inspect the execution evidence.", RequestID: "stdio-rule"}, &rule)
	if rule.Version != 1 {
		t.Fatalf("the replay created additional rule versions: %d", rule.Version)
	}
	const stagedChecklist = "## 1 Work\n\n- [ ] 1.1 Confirm the staged proposal\n"
	digest := sha256.Sum256([]byte(stagedChecklist))
	proof := hub.PlanStageFileProof{SHA256: hex.EncodeToString(digest[:]), Size: len(stagedChecklist)}
	var stage hub.PlanStage
	recover(ownerClient, "start_openspec_stage", hub.PlanStageInput{
		Bundle: hub.PlanBundleInput{Project: project.ID, Change: "staged", Files: map[string]string{}}, RequestID: "stdio-stage",
		FileProofs: map[string]hub.PlanStageFileProof{"tasks.md": proof},
	}, &stage)
	stageRef := hub.PlanStageRef{Project: project.ID, Change: "staged", StageID: stage.StageID}
	var file hub.PlanStageFile
	recover(ownerClient, "put_openspec_stage_file", hub.PutPlanStageFileInput{
		PlanStageRef: stageRef, Path: "tasks.md", ContentBase64: base64.StdEncoding.EncodeToString([]byte(stagedChecklist)),
	}, &file)
	if file.SHA256 != proof.SHA256 {
		t.Fatal("the recovered upload does not match the original file")
	}
	var preview hub.PlanImportPreview
	recover(ownerClient, "preview_openspec_stage", stageRef, &preview)
	var applied hub.PlanImportResult
	recover(ownerClient, "apply_openspec", hub.ApplyPlanBundleInput{
		Project: project.ID, Change: stageRef.Change, ImportID: preview.ImportID,
		ManifestSHA256: preview.ManifestSHA256, ExpectedPlanVersion: &preview.ExpectedPlanVersion,
	}, &applied)
	stagedTasks, err := store.ListTasks(ctx, owner, project.ID)
	if err != nil || len(stagedTasks) != 1 || stagedTasks[0].SpecKey != "1.1" {
		t.Fatalf("expected one published task from the staged proposal: %+v (%v)", stagedTasks, err)
	}
	var tasks []hub.Task
	recover(ownerClient, "import_openspec_checklist", hub.ImportInput{
		Project: "demo", Change: "receipt-plan", RequestID: "stdio-import",
		Entries: []hub.ImportEntry{{Key: "1.1", Title: "Verify stdio replay", Fingerprint: strings.Repeat("a", 64)}},
	}, &tasks)
	if len(tasks) != 1 || tasks[0].SpecKey != "1.1" {
		t.Fatalf("unexpected recovered checklist: %+v", tasks)
	}
	task := tasks[0]

	var batch hub.CreateTasksResult
	recover(worker, "create_tasks", hub.CreateTasksInput{Project: "demo", RequestID: "stdio-batch",
		Tasks: []hub.BatchTaskDraft{
			{Ref: "first", TaskDraft: hub.TaskDraft{Title: "Collect diagnostics"}},
			{Ref: "second", TaskDraft: hub.TaskDraft{Title: "Review diagnostics"}, DependsOnRefs: []string{"first"}},
		}}, &batch)
	if len(batch.Tasks) != 2 || batch.Tasks[0].Ref != "first" || batch.Tasks[1].Ref != "second" {
		t.Fatalf("unexpected recovered task batch: %+v", batch)
	}
	second, err := store.GetTask(ctx, owner, "demo", batch.Tasks[1].Task.ID)
	if err != nil || len(second.Dependencies) != 1 || second.Dependencies[0].ID != batch.Tasks[0].Task.ID {
		t.Fatalf("recovered batch dependency = %v, err = %v", second.Dependencies, err)
	}
	var single hub.Task
	recover(worker, "create_task", hub.CreateTaskInput{
		Project: "demo", RequestID: "stdio-single", TaskDraft: hub.TaskDraft{Title: "Confirm diagnostics"},
	}, &single)
	title := "Confirm diagnostic details"
	editInput := hub.UpdateTaskInput{
		TaskEditInput: hub.TaskEditInput{Project: "demo", TaskID: single.ID, ExpectedVersion: single.Version, RequestID: "stdio-edit"},
		Title:         &title,
	}
	var updated hub.TaskDetail
	recover(worker, "update_task", editInput, &updated)
	if updated.Title != title || updated.Version != single.Version+1 {
		t.Fatalf("unexpected recovered task edit: %+v", updated.Task)
	}

	firstTask := batch.Tasks[0].Task
	dependency := hub.TaskDependencyInput{
		TaskEditInput:  hub.TaskEditInput{Project: "demo", TaskID: single.ID, ExpectedVersion: updated.Version, RequestID: "stdio-add-edge"},
		PrerequisiteID: firstTask.ID,
	}
	var linked hub.TaskDetail
	recover(worker, "add_dependency", dependency, &linked)
	if linked.Version != updated.Version+1 || len(linked.Dependencies) != 1 || linked.Dependencies[0].ID != firstTask.ID {
		t.Fatalf("unexpected recovered dependency: %+v", linked.Task)
	}
	dependency.ExpectedVersion, dependency.RequestID = linked.Version, "stdio-remove-edge"
	var unlinked hub.TaskDetail
	recover(worker, "remove_dependency", dependency, &unlinked)
	if unlinked.Version != linked.Version+1 || len(unlinked.Dependencies) != 0 {
		t.Fatalf("unexpected recovered dependency removal: %+v", unlinked.Task)
	}

	var reordered hub.TaskDetail
	recover(worker, "reorder_task", hub.TaskReorderInput{
		TaskEditInput: hub.TaskEditInput{Project: "demo", TaskID: single.ID, ExpectedVersion: unlinked.Version, RequestID: "stdio-reorder"},
		AnchorID:      firstTask.ID, ExpectedAnchorVersion: firstTask.Version, Side: "before",
	}, &reordered)
	ordered, err := store.ListTasks(ctx, owner, "demo")
	if err != nil || len(ordered) != 4 || ordered[0].ID != single.ID || ordered[1].ID != firstTask.ID ||
		reordered.Version != unlinked.Version+1 {
		t.Fatalf("unexpected queue after recovered reorder: %+v, err = %v", ordered, err)
	}

	changedTitle := "Conflict after the original edit"
	editInput.Title = &changedTitle
	conflicting, err := send(worker, "update_task", editInput)
	if err != nil || conflicting == nil {
		t.Fatalf("unable to verify changed edit input: %v", err)
	}
	var editFault *hub.Fault
	if !errors.As(stdioToolError(conflicting), &editFault) || editFault.Code != "CONFLICT" {
		t.Fatal("the Hub did not reject a changed edit with the original request ID")
	}
	assertCalls("update_task", 3)

	var document hub.DocumentMeta
	recover(worker, "put_document", hub.DocumentInput{
		DocumentRef: hub.DocumentRef{DocumentScope: hub.DocumentScope{Project: "demo"}, Name: "manual.md"},
		MediaType:   "text/markdown", Content: base64.StdEncoding.EncodeToString([]byte("# Maintenance")),
		RequestID: "stdio-manual",
	}, &document)
	if document.Name != "manual.md" || document.Version != 1 {
		t.Fatalf("unexpected recovered document: %+v", document)
	}
	var memory hub.Memory
	recover(worker, "memory_put", hub.MemoryInput{
		MemoryQuery: hub.MemoryQuery{Project: "demo", Scope: "project", Key: "bugs/diagnostics"},
		Body:        "Check the original diagnostic context", RequestID: "stdio-bug-record",
	}, &memory)
	if memory.Key != "bugs/diagnostics" || memory.Version != 1 || memory.Body != "Check the original diagnostic context" {
		t.Fatalf("unexpected recovered memory: %+v", memory)
	}
	var deleted hub.MemoryDeletion
	recover(worker, "memory_delete", hub.MemoryDeleteInput{
		MemoryRef:       hub.MemoryRef{Project: "demo", Scope: "project", Key: memory.Key},
		ExpectedVersion: memory.Version, RequestID: "stdio-delete-memory",
	}, &deleted)
	if deleted.ThroughVersion != memory.Version {
		t.Fatalf("memory deletion returned version %d, want %d", deleted.ThroughVersion, memory.Version)
	}

	var claim hub.Claim
	recover(worker, "claim_task", hub.ClaimTaskInput{Project: "demo", TaskID: task.ID, RequestID: "stdio-claim"}, &claim)
	lease := hub.LeaseInput{Project: "demo", TaskID: task.ID, ClaimToken: claim.Token, LeaseGeneration: claim.LeaseGeneration}
	if result, err := send(worker, "heartbeat", hub.HeartbeatInput{LeaseInput: lease}); err == nil && (result == nil || !result.IsError) {
		t.Fatal("an unkeyed heartbeat unexpectedly recovered its dropped response")
	}
	assertCalls("heartbeat", 1)

	var checkpoint hub.TaskDetail
	recover(worker, "save_snapshot", hub.SnapshotInput{LeaseInput: lease,
		Snapshot: hub.Snapshot{NextStep: "Inspect the committed checkpoint"}, RequestID: "stdio-checkpoint"}, &checkpoint)
	if checkpoint.Snapshot == nil || checkpoint.Snapshot.NextStep != "Inspect the committed checkpoint" {
		t.Fatal("the recovered checkpoint is missing")
	}
	workerActor, err := store.Authenticate(ctx, agent.Token, ownerKey)
	if err != nil {
		t.Fatal(err)
	}
	ticket, err := store.PrepareResume(ctx, workerActor, hub.PrepareResumeInput{
		Project: "demo", TaskID: task.ID, LeaseGeneration: lease.LeaseGeneration, RequestID: "stdio-prepare-resume",
	})
	if err != nil {
		t.Fatal(err)
	}
	var resumed hub.Claim
	recover(worker, "resume_task", hub.ResumeTaskInput{
		Project: "demo", TaskID: task.ID, RecoveryToken: ticket.RecoveryToken,
	}, &resumed)
	if resumed.Token == "" || resumed.Token == lease.ClaimToken || resumed.Attempt != claim.Attempt ||
		resumed.LeaseGeneration != lease.LeaseGeneration+1 || resumed.Snapshot == nil ||
		resumed.Snapshot.NextStep != checkpoint.Snapshot.NextStep {
		t.Fatal("recovered lease did not preserve the attempt and checkpoint with one new generation")
	}
	_, err = store.Heartbeat(ctx, workerActor, lease)
	var lost *hub.Fault
	if !errors.As(err, &lost) || lost.Code != "LEASE_LOST" {
		t.Fatalf("obsolete lease did not return LEASE_LOST: %v", err)
	}
	lease.ClaimToken, lease.LeaseGeneration = resumed.Token, resumed.LeaseGeneration

	handoff := hub.HandoffInput{LeaseInput: lease, ToStatus: "review",
		Note: "Verified the checkpoint", RequestID: "stdio-handoff"}
	var submission hub.HandoffResult
	recover(worker, "handoff", handoff, &submission)
	if submission.Task.Status != "review" {
		t.Fatalf("handoff status = %q", submission.Task.Status)
	}
	handoff.Note = "Changed input"
	conflict, err := send(worker, "handoff", handoff)
	if err != nil || conflict == nil || !conflict.IsError {
		t.Fatalf("changed handoff did not return a Hub fault: %v", err)
	}
	meta, ok := conflict.StructuredContent.(map[string]any)
	if !ok || meta["code"] != "CONFLICT" {
		t.Fatal("the Hub did not reject the changed handoff as a conflict")
	}
	assertCalls("handoff", 3)

	reviewer, err := store.CreateReviewer(ctx, owner, hub.ReviewerInput{Project: "demo", Name: "stdio reviewer"})
	if err != nil {
		t.Fatal(err)
	}
	reviewClient := connect(reviewer.Token)
	defer reviewClient.Close()
	var approved hub.TaskDetail
	recover(reviewClient, "review_task", hub.ReviewInput{Project: "demo", TaskID: task.ID, Verdict: "approve",
		ExpectedRevision: &submission.Task.SubmissionRevision, RequestID: "stdio-approve"}, &approved)
	if approved.Status != "done" {
		t.Fatalf("approved task status = %q", approved.Status)
	}
	first, err := store.ClaimTask(ctx, workerActor, hub.ClaimTaskInput{
		Project: "demo", TaskID: batch.Tasks[0].Task.ID, RequestID: "stdio-batch-review-claim",
	})
	if err != nil {
		t.Fatal(err)
	}
	ready, err := store.Handoff(ctx, workerActor, hub.HandoffInput{LeaseInput: hub.LeaseInput{
		Project: "demo", TaskID: first.ID, ClaimToken: first.Token, LeaseGeneration: first.LeaseGeneration,
	}, ToStatus: "review", Note: "Diagnostics ready", RequestID: "stdio-batch-submit"})
	if err != nil {
		t.Fatal(err)
	}
	var report hub.BatchReviewReport
	recover(reviewClient, "review_tasks", hub.BatchReviewInput{Project: "demo", Items: []hub.BatchReviewItem{
		{TaskID: first.ID, Verdict: "approve", Revision: ready.Task.SubmissionRevision, Request: "stdio-batch-approve"},
		{TaskID: second.ID, Verdict: "approve", Revision: 1, Request: "stdio-batch-stale"},
	}}, &report)
	if len(report.Results) != 2 || report.Results[0].TaskID != first.ID ||
		report.Results[0].Task == nil || report.Results[0].Task.Status != "done" ||
		report.Results[1].TaskID != second.ID || report.Results[1].Error == nil || report.Results[1].Error.Code != "CONFLICT" {
		t.Fatalf("unexpected recovered review batch: %+v", report.Results)
	}

	pending, err := store.Pending(ctx, owner, "demo", "receipt-plan")
	if err != nil || len(pending) != 1 || pending[0].TaskID != task.ID ||
		pending[0].SubmissionRevision != submission.Task.SubmissionRevision {
		t.Fatalf("review did not preserve a single writeback item for the submitted revision: %v", err)
	}
	written := sha256.Sum256([]byte("- [x] 1.1 Verify stdio replay\n"))
	var acknowledged int
	recover(ownerClient, "mark_spec_synced", hub.SyncInput{
		Project: "demo", Change: "receipt-plan", Tasks: pending,
		ConfirmationID: "stdio-checklist-written", FileSHA256: hex.EncodeToString(written[:]),
	}, &acknowledged)
	remaining, err := store.Pending(ctx, owner, "demo", "receipt-plan")
	if err != nil || acknowledged != 1 || len(remaining) != 0 {
		t.Fatalf("writeback confirmation did not settle exactly one task: acknowledged=%d, pending=%d, err=%v", acknowledged, len(remaining), err)
	}

	page, err := store.Events(ctx, owner, "demo", 0)
	if err != nil {
		t.Fatal(err)
	}
	projectCounts := map[string]int{}
	for _, event := range page.Items {
		projectCounts[event.Kind]++
	}
	for kind, want := range map[string]int{
		"task_created": 3, "document_saved": 1, "memory_saved": 1, "review_approve": 2,
		"task_updated": 1, "task_reordered": 1, "dependency_added": 1, "dependency_removed": 1, "plan_imported": 1,
	} {
		if got := projectCounts[kind]; got != want {
			t.Fatalf("project has %d %s events, want %d", got, kind, want)
		}
	}

	counts := map[string]int{}
	for _, event := range page.Items {
		if event.TaskID == task.ID {
			counts[event.Kind]++
		}
	}
	for _, kind := range []string{"task_claimed", "snapshot_saved", "task_resumed", "task_handoff", "review_approve"} {
		if counts[kind] != 1 {
			t.Fatalf("expected one %s event, got %d", kind, counts[kind])
		}
	}
}
