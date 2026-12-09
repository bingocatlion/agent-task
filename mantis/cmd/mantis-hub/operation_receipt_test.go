// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub"
)

func TestCLIRecoversReviewRepositoryPlanAndMaintenanceReceipts(t *testing.T) {
	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "receipts.sqlite")
	const token = "synthetic-owner-token-for-cli-command-receipts"
	t.Setenv("MANTIS_TOKEN", token)
	var now atomic.Int64
	start := time.Now().UTC().Add(-48 * time.Hour)
	now.Store(start.UnixMilli())
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	open := func() *hub.Store {
		t.Helper()
		s, err := hub.Open(dbPath, hub.Options{Now: func() time.Time { return time.UnixMilli(now.Load()) }})
		check(err)
		t.Cleanup(func() { check(s.Close()) })
		return s
	}
	writer := open()
	check(writer.Init(ctx))
	peer := open()
	owner, err := writer.Authenticate(ctx, token, token)
	check(err)
	for _, project := range []string{"demo", "knowledge"} {
		_, err := writer.CreateProject(ctx, owner, hub.Project{ID: project})
		check(err)
		file := hub.MemoryFileRef{Project: project, Machine: "shared", LogicalPath: "AGENTS.md"}
		for _, body := range []string{"Old workspace backup", "Current workspace backup"} {
			_, err := writer.PutMemoryFile(ctx, owner, hub.MemoryFileInput{MemoryFileRef: file, Content: body})
			check(err)
		}
	}
	now.Store(start.Add(48 * time.Hour).UnixMilli())
	firstHandler, err := hub.NewHandler(writer, token)
	check(err)
	peerHandler, err := hub.NewHandler(peer, token)
	check(err)

	type reply struct {
		request, response string
		status            int
	}
	var mu sync.Mutex
	recorded := make(map[string][]reply)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			peerHandler.ServeHTTP(w, r)
			return
		}
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(data))
		mu.Lock()
		first := len(recorded[r.URL.Path]) == 0
		mu.Unlock()
		handler := peerHandler
		if first {
			handler = firstHandler
		}
		result := httptest.NewRecorder()
		handler.ServeHTTP(result, r)
		mu.Lock()
		recorded[r.URL.Path] = append(recorded[r.URL.Path], reply{string(data), result.Body.String(), result.Code})
		mu.Unlock()
		if first && result.Code == http.StatusOK {
			conn, _, err := http.NewResponseController(w).Hijack()
			if err != nil {
				t.Error(err)
				return
			}
			if err := conn.Close(); err != nil {
				t.Error(err)
			}
			return
		}
		w.WriteHeader(result.Code)
		_, _ = w.Write(result.Body.Bytes())
	}))
	t.Cleanup(server.Close)
	invoke := func(project, name string, flags ...string) error {
		return run(ctx, append([]string{name, "-url", server.URL, "-project", project}, flags...))
	}
	replies := func(path string) []reply {
		mu.Lock()
		defer mu.Unlock()
		return append([]reply(nil), recorded[hub.APIPrefix+path]...)
	}
	recovered := func(path string, output any) []byte {
		t.Helper()
		attempts := replies(path)
		if len(attempts) != 2 || attempts[0].status != http.StatusOK || attempts[0] != attempts[1] {
			t.Fatalf("%s did not recover the first response using the original input (%d attempts)", path, len(attempts))
		}
		check(json.Unmarshal([]byte(attempts[1].response), output))
		return []byte(attempts[1].request)
	}

	const remote = "https://fixture.invalid/demo/repo.git"
	check(invoke("demo", "link-repo", "-remote", remote))
	var binding hub.RepositoryBinding
	var link hub.RepositoryInput
	check(json.Unmarshal(recovered("/repositories", &binding), &link))
	repositories, err := peer.ListRepositories(ctx, owner, "demo")
	check(err)
	if link.RequestID == "" || len(repositories) != 1 || repositories[0] != binding {
		t.Fatal("repository link lacked a stable key or did not preserve the original binding")
	}
	err = invoke("demo", "link-repo", "-remote", "https://fixture.invalid/demo/different.git", "-repository-request-id", link.RequestID)
	var conflict *hub.Fault
	if !errors.As(err, &conflict) || conflict.Code != "CONFLICT" || len(replies("/repositories")) != 3 {
		t.Fatalf("the changed repository identity was not rejected without further retries: %v", err)
	}

	checklist := filepath.Join(t.TempDir(), "tasks.md")
	check(os.WriteFile(checklist, []byte("- [ ] 1.1 Confirm the first submission\n"), 0o600))
	check(invoke("demo", "import", "-change", "review", "-file", checklist))
	var tasks []hub.Task
	var imported hub.ImportInput
	check(json.Unmarshal(recovered("/openspec/import", &tasks), &imported))
	if len(tasks) != 1 || imported.RequestID == "" || tasks[0].SpecKey != "1.1" {
		t.Fatal("the single-file import did not return the first task")
	}
	task := tasks[0]
	// Returned PostgreSQL records keep the submission counter independently
	// of the attempt count. Seed that coordinate on this actual SQLite row.
	db, err := sql.Open("sqlite", dbPath)
	check(err)
	_, err = db.ExecContext(ctx, "UPDATE tasks SET return_submission_revision = 0 WHERE id = ?", task.ID)
	check(errors.Join(err, db.Close()))
	issued, err := writer.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "CLI worker"})
	check(err)
	actor, err := writer.Authenticate(ctx, issued.Token, token)
	check(err)
	claim := func() hub.Claim {
		t.Helper()
		lease, err := writer.ClaimTask(ctx, actor, hub.ClaimTaskInput{Project: "demo", TaskID: task.ID})
		check(err)
		if lease == nil {
			t.Fatal("fixture worker could not claim the review task")
		}
		return *lease
	}
	firstLease := claim()
	_, err = writer.ReleaseTask(ctx, actor, hub.ReleaseTaskInput{
		Project: "demo", TaskID: task.ID, ClaimToken: firstLease.Token, LeaseGeneration: firstLease.LeaseGeneration,
		RequestID: "release-before-submission", Reason: "reproduce separate attempt and submission coordinates",
	})
	check(err)
	submit := func(lease hub.Claim, requestID string) hub.TaskDetail {
		t.Helper()
		result, err := writer.Handoff(ctx, actor, hub.HandoffInput{LeaseInput: hub.LeaseInput{
			Project: "demo", TaskID: task.ID, ClaimToken: lease.Token, LeaseGeneration: lease.LeaseGeneration,
		}, ToStatus: "review", Note: "Ready for independent review", RequestID: requestID})
		check(err)
		return result.Task
	}
	submitted := submit(claim(), "first-review-submission")
	if submitted.Attempt != 2 || submitted.SubmissionRevision != 1 {
		t.Fatalf("fixture does not have distinct attempt and submission coordinates: %+v", submitted.Task)
	}
	reviewFlags := []string{"-id", task.ID, "-verdict", "reject", "-note", "Add the review evidence"}
	check(invoke("demo", "review", reviewFlags...))
	var reviewed hub.TaskDetail
	var review hub.ReviewInput
	check(json.Unmarshal(recovered("/tasks/review", &reviewed), &review))
	if review.ExpectedRevision == nil || *review.ExpectedRevision != 1 || review.RequestID == "" || reviewed.Status != "todo" {
		t.Fatalf("CLI did not review the inspected submission: %+v (%s)", review, reviewed.Status)
	}
	resubmitted := submit(claim(), "second-review-submission")
	if resubmitted.SubmissionRevision != 2 {
		t.Fatalf("fixture did not advance the submission: %+v", resubmitted.Task)
	}
	check(invoke("demo", "review", append(reviewFlags, "-expected-submission-revision", "1", "-review-request-id", review.RequestID)...))
	reviewReplies := replies("/tasks/review")
	if len(reviewReplies) != 3 || reviewReplies[2] != reviewReplies[0] {
		t.Fatal("the original review receipt did not survive a later submission")
	}
	pending, err := peer.ListTasks(ctx, owner, "demo")
	check(err)
	if len(pending) != 1 || pending[0].Status != "review" || pending[0].SubmissionRevision != 2 {
		t.Fatal("the old review replay modified the current submission")
	}

	preview, err := writer.PreviewPlanBundle(ctx, owner, hub.PlanBundleInput{
		Project: "demo", Change: "manual", Files: map[string]string{"tasks.md": "- [ ] 1.1 Publish the inspected bundle\n"},
	})
	check(err)
	check(invoke("demo", "apply-import", "-change", "manual", "-import-id", preview.ImportID,
		"-manifest-sha256", preview.ManifestSHA256, "-plan-version", strconv.FormatInt(preview.ExpectedPlanVersion, 10)))
	var published hub.PlanImportResult
	recovered("/openspec/import/apply", &published)
	if published.ImportID != preview.ImportID || published.PlanVersion != 1 || len(published.Tasks) != 1 {
		t.Fatal("the manual publish did not return the original plan revision")
	}

	check(invoke("demo", "memory-index-rebuild"))
	var index hub.MemorySearchIndexReport
	var rebuild hub.MemorySearchRebuild
	check(json.Unmarshal(recovered("/memory/search/rebuild", &index), &rebuild))
	if rebuild.RequestID == "" {
		t.Fatal("memory index rebuild lacks a durable request ID")
	}
	events, err := peer.Events(ctx, owner, "demo", 0)
	check(err)
	rebuilds := 0
	for _, event := range events.Items {
		if event.Kind == "memory_search_rebuilt" {
			rebuilds++
		}
	}
	if rebuilds != 1 {
		t.Fatalf("expected exactly one index rebuild event, got %d", rebuilds)
	}

	for _, cleanup := range []struct{ project, command, path string }{
		{"demo", "prune-memory-files", "/memory/files/retention"},
		{"knowledge", "prune-knowledge", "/knowledge/retention"},
	} {
		settings := []string{"-file-keep-versions", "1", "-file-max-age-hours", "1"}
		check(invoke(cleanup.project, cleanup.command, append(settings, "-apply")...))
		var deleted hub.MemoryFileRetentionReport
		var request hub.MemoryFileRetentionInput
		check(json.Unmarshal(recovered(cleanup.path, &deleted), &request))
		if request.RequestID == "" || !deleted.Applied || deleted.FileVersions != 1 {
			t.Fatalf("%s did not return the original nonempty pruning receipt: %+v", cleanup.command, deleted)
		}
		check(invoke(cleanup.project, cleanup.command, settings...))
		attempts := replies(cleanup.path)
		var plan hub.MemoryFileRetentionReport
		var planned hub.MemoryFileRetentionInput
		if len(attempts) != 3 || attempts[2].status != http.StatusOK {
			t.Fatalf("%s preview did not run once", cleanup.command)
		}
		check(json.Unmarshal([]byte(attempts[2].request), &planned))
		check(json.Unmarshal([]byte(attempts[2].response), &plan))
		if planned.RequestID != "" || plan.Applied || plan.FileVersions != 0 {
			t.Fatalf("%s preview did not read the current unmodified retention state: %+v", cleanup.command, plan)
		}
	}
}
