// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func TestPrepareGraph_RecoversOriginalBuildAfterDefaultBranchMoves(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "graph-build-receipts"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/graph.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := RepositoryRef{Project: project, RepositoryID: repo.ID}
	setBranchHead := func(version int64, commit string) {
		t.Helper()
		if _, err := writer.SyncRepositoryBranches(ctx, owner, BranchObservation{RepositoryRef: ref, ExpectedVersion: &version,
			DefaultBranch: "main", Branches: []RepositoryBranch{{Name: "main", Commit: commit}}}); err != nil {
			t.Fatal(err)
		}
	}
	oldCommit, newCommit := strings.Repeat("b", 40), strings.Repeat("c", 40)
	setBranchHead(0, oldCommit)
	profile := codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("a", 64)}
	command := fmt.Sprintf(`{"project":%q,"repository_id":%q,"expected_commit":%q,"indexer_version":%q,"index_config_sha256":%q,"request_id":"original-build"}`,
		project, repo.ID, oldCommit, profile.IndexerVersion, profile.IndexConfigSHA256)
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	postGraphBuild(t, interrupted, fail(cancel), "/graphs/builds", command, 0, "")
	original := postGraphBuild(t, ctx, peer, "/graphs/builds", command, 200, oldCommit)
	var originalBuild GraphBuild
	if err := json.Unmarshal([]byte(original), &originalBuild); err != nil || originalBuild.ID == "" {
		t.Fatalf("expected an original build identity, got %s (%v)", original, err)
	}
	setBranchHead(1, newCommit)
	newest, err := writer.PrepareGraphBuild(ctx, owner, GraphBuildInput{RepositoryRef: ref, Profile: profile})
	if err != nil || newest.Commit != newCommit || newest.ID == originalBuild.ID {
		t.Fatalf("expected an independent build for the new commit: %+v (%v)", newest, err)
	}
	if replay := postGraphBuild(t, ctx, peer, "/graphs/builds", command, 200, oldCommit); replay != original {
		t.Fatalf("historical replay returned a different build: %s", replay)
	}
	changed := strings.Replace(command, oldCommit, newCommit, 1)
	postGraphBuild(t, ctx, peer, "/graphs/builds", changed, 409, "CONFLICT")
	current, err := peer.PrepareGraphBuild(ctx, owner, GraphBuildInput{RepositoryRef: ref, Profile: profile})
	if err != nil || current.ID != newest.ID || current.Commit != newCommit {
		t.Fatalf("historical replay changed the current target: %+v (%v)", current, err)
	}
	assertGraphBuildAuditCount(t, peer, project, storage.GraphBuildPreparedEvent)
}

func TestGraphFailure_RecoversOriginalFailureAfterReplacementBuild(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "graph-failure-receipts"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/team/graph.git"})
	if err != nil {
		t.Fatal(err)
	}
	ref := RepositoryRef{Project: project, RepositoryID: repo.ID}
	version := int64(0)
	if _, err := writer.SyncRepositoryBranches(ctx, owner, BranchObservation{RepositoryRef: ref, ExpectedVersion: &version,
		DefaultBranch: "main", Branches: []RepositoryBranch{{Name: "main", Commit: strings.Repeat("b", 40)}}}); err != nil {
		t.Fatal(err)
	}
	input := GraphBuildInput{RepositoryRef: ref, Profile: codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("a", 64)}}
	build, err := writer.PrepareGraphBuild(ctx, owner, input)
	if err != nil {
		t.Fatal(err)
	}
	route := fmt.Sprintf("/projects/%s/repositories/%s/graphs/builds/%s/fail", project, repo.ID, build.ID)
	const failure = `{"code":"indexer_failed","request_id":"original-failure"}`
	interrupted, cancel := context.WithCancel(ctx)
	defer cancel()
	postGraphBuild(t, interrupted, fail(cancel), route, failure, 0, "")
	original := postGraphBuild(t, ctx, peer, route, failure, 200, `"failure_code":"indexer_failed"`)
	replacement, err := writer.PrepareGraphBuild(ctx, owner, input)
	if err != nil || replacement.ID == build.ID || replacement.State != "building" {
		t.Fatalf("expected a replacement graph build, got %+v (%v)", replacement, err)
	}
	if replay := postGraphBuild(t, ctx, peer, route, failure, 200, build.ID); replay != original {
		t.Fatalf("historical failure response changed: %s", replay)
	}
	postGraphBuild(t, ctx, peer, route, strings.Replace(failure, "indexer_failed", "invalid_artifact", 1), 409, "CONFLICT")
	current, err := peer.PrepareGraphBuild(ctx, owner, input)
	if err != nil || current.ID != replacement.ID || current.State != "building" {
		t.Fatalf("historical failure changed the replacement build: %+v (%v)", current, err)
	}
	assertGraphBuildAuditCount(t, peer, project, storage.GraphBuildFailedEvent)
}

func assertGraphBuildAuditCount(t *testing.T, store *Store, project, kind string) {
	t.Helper()
	var count int
	if err := store.db.QueryRowContext(t.Context(), `SELECT count(*) FROM events WHERE project=? AND kind=?`, project, kind).Scan(&count); err != nil || count != 1 {
		t.Fatalf("expected one %s event, got %d (%v)", kind, count, err)
	}
}

func postGraphBuild(t *testing.T, ctx context.Context, store *Store, path, payload string, status int, expected string) string {
	t.Helper()
	handler, err := NewHandler(store, ownerCommandReceiptFixtureKey)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequestWithContext(ctx, http.MethodPost, APIPrefix+path, strings.NewReader(payload))
	request.Header.Set("Authorization", "Bearer "+ownerCommandReceiptFixtureKey)
	request.Header.Set("Content-Type", "application/json")
	reply := &httptest.ResponseRecorder{Body: new(bytes.Buffer)}
	handler.ServeHTTP(reply, request)
	body := reply.Body.String()
	if reply.Code != status || (status == 0 && body != "") || !strings.Contains(body, expected) {
		t.Fatalf("expected HTTP %d %s, got %d %s", status, expected, reply.Code, body)
	}
	return body
}
