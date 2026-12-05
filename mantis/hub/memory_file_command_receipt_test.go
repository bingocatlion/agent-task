// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestPutMemoryFile_ReplaysOriginalVersionAfterCommitResponseLoss(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "workspace-file-write"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	file := MemoryFileRef{Project: project, Machine: "workspace", LogicalPath: "AGENTS.md"}
	zero := 0
	input := struct {
		MemoryFileInput
		Request string `json:"request_id"`
	}{MemoryFileInput{MemoryFileRef: file, Content: "Original file backup", ExpectedVersion: &zero}, "first-backup"}
	const route = "/memory/files"
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	postPlanControl(t, fail(cancel), route, input, http.StatusServiceUnavailable, "COMMIT_UNKNOWN")
	if interrupted.Err() == nil {
		t.Fatal("post-commit cancellation was not injected")
	}
	original := postPlanControl(t, peer, route, input, http.StatusOK, `"version":1`)
	postPlanControl(t, peer, route, MemoryFileInput{MemoryFileRef: file, Content: "Newer file backup"}, http.StatusOK, `"version":2`)
	if got := postPlanControl(t, writer, route, input, http.StatusOK, `"version":1`); got != original {
		t.Fatal("retry did not return the original version and timestamp")
	}
	input.Content = "Changed original data"
	postPlanControl(t, peer, route, input, http.StatusConflict, "CONFLICT")
	latest, err := peer.GetMemoryFile(ctx, owner, file)
	if err != nil || latest.Version != 2 || latest.Body != "Newer file backup" {
		t.Fatalf("retry modified current workspace data: version=%d (%v)", latest.Version, err)
	}
	if _, err := writer.db.ExecContext(ctx, `UPDATE memories SET created=? WHERE project=? AND scope='file' AND version=1`,
		writer.now().Add(-2*time.Hour).UnixMilli(), project); err != nil {
		t.Fatal(err)
	}
	if report, err := writer.RetainMemoryFiles(ctx, owner, MemoryFileRetentionInput{Project: project,
		FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 1, Apply: true}); err != nil || report.FileVersions != 1 {
		t.Fatalf("could not prune the original backup: %+v (%v)", report, err)
	}
	input.Content = "Original file backup"
	postPlanControl(t, peer, route, input, http.StatusNotFound, "NOT_FOUND")
	if current, err := peer.GetMemoryFile(ctx, owner, file); err != nil || current.Version != latest.Version {
		t.Fatalf("replay of a pruned backup advanced the workspace: version=%d (%v)", current.Version, err)
	}
}

func TestRetainMemoryFiles_ReplaysTheOriginalBatchAndEmptyResult(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "workspace-file-pruning"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	file := MemoryFileRef{Project: project, Machine: "workspace", LogicalPath: "AGENTS.md"}
	for _, content := range []string{"Oldest backup", "Second backup", "Last backup"} {
		if _, err := writer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: content}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writer.db.ExecContext(ctx, `UPDATE memories SET created=?+version WHERE project=? AND scope='file'`,
		writer.now().Add(-2*time.Hour).UnixMilli(), project); err != nil {
		t.Fatal(err)
	}
	policy := struct {
		MemoryFileRetentionInput
		Request string `json:"request_id"`
	}{MemoryFileRetentionInput{Project: project, FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 1}, "original-batch"}
	const route = "/memory/files/retention"
	postPlanControl(t, writer, route, policy, http.StatusOK, `"applied":false,"file_versions":1`)
	policy.Apply = true
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	postPlanControl(t, fail(cancel), route, policy, http.StatusServiceUnavailable, "COMMIT_UNKNOWN")
	if interrupted.Err() == nil {
		t.Fatal("cleanup commit disconnect was not injected")
	}
	original := postPlanControl(t, peer, route, policy, http.StatusOK, `"applied":true,"file_versions":1`)
	if replay := postPlanControl(t, writer, route, policy, http.StatusOK, `"file_versions":1`); replay != original {
		t.Fatal("retry changed the published cleanup receipt")
	}
	first, second := file, file
	first.Version, second.Version = 1, 2
	if _, err := peer.GetMemoryFile(ctx, owner, first); PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("first batch failed to remove version one: %v", err)
	}
	if _, err := peer.GetMemoryFile(ctx, owner, second); err != nil {
		t.Fatalf("retry removed version two: %v", err)
	}
	policy.Limit++
	postPlanControl(t, peer, route, policy, http.StatusConflict, "CONFLICT")
	policy.Limit--
	policy.Request = "next-batch"
	postPlanControl(t, peer, route, policy, http.StatusOK, `"file_versions":1`)
	policy.Request = "empty-batch"
	postPlanControl(t, peer, route, policy, http.StatusOK, `"file_versions":0`)
	if _, err := peer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: "New backup after empty cleanup"}); err != nil {
		t.Fatal(err)
	}
	postPlanControl(t, peer, route, policy, http.StatusOK, `"file_versions":0`)
	policy.Apply = false
	postPlanControl(t, peer, route, policy, http.StatusOK, `"applied":false,"file_versions":1`)
	var audits int
	if err := peer.db.QueryRowContext(ctx, `SELECT count(*) FROM events WHERE project=? AND kind='knowledge_retention_applied'`, project).Scan(&audits); err != nil || audits != 2 {
		t.Fatalf("expected events only for the two applied nonempty batches: count=%d (%v)", audits, err)
	}
}
