// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage/graphblob"
)

type pausedBackupBlobStore struct {
	graphblob.Store
	opened, resume chan struct{}
}

func (s pausedBackupBlobStore) Open(ctx context.Context, repo, digest string) (io.ReadCloser, error) {
	close(s.opened)
	select {
	case <-s.resume:
		return s.Store.Open(ctx, repo, digest)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestKnowledgeRetention_ProtectsPinsRecentVersionsAndLiveGraphObjects(t *testing.T) {
	ctx := t.Context()
	filename := filepath.Join(t.TempDir(), "hub.sqlite")
	clock := time.Now().UTC().Add(-72 * time.Hour)
	store, err := Open(filename, Options{Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Error(err)
		}
	})
	if err := store.Init(ctx); err != nil {
		t.Fatal(err)
	}
	const token = "owner-acceptance-data-retention-fixture"
	owner, err := store.Authenticate(ctx, token, token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
		t.Fatal(err)
	}
	bound, err := store.LinkRepository(ctx, owner, RepositoryInput{Project: "demo", Remote: "https://fixture.example/team/repo.git"})
	if err != nil {
		t.Fatal(err)
	}
	file := MemoryFileRef{Project: "demo", Machine: "shared", LogicalPath: "AGENTS.md"}
	for _, version := range []string{"Pinned history", "Expired history", "Referenced by review", "Latest backup"} {
		if _, err := store.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: version}); err != nil {
			t.Fatal(err)
		}
	}
	base := 3
	staged, err := store.SyncMemoryFile(ctx, owner, MemoryFileSyncInput{MemoryFileInput: MemoryFileInput{MemoryFileRef: file,
		ExpectedVersion: &base, Content: "Conflicting backup"}, RequestID: "retain-review-versions"})
	if err != nil || staged.ConflictID == "" {
		t.Fatalf("could not stage the backup review: %v", err)
	}
	repoRef := RepositoryRef{Project: "demo", RepositoryID: bound.ID}
	commit, zero := strings.Repeat("f", 40), int64(0)
	if _, err := store.SyncRepositoryBranches(ctx, owner, BranchObservation{RepositoryRef: repoRef, ExpectedVersion: &zero,
		DefaultBranch: "main", Branches: []RepositoryBranch{{Name: "main", Commit: commit}}}); err != nil {
		t.Fatal(err)
	}
	profile := codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("e", 64)}
	build, err := store.PrepareGraphBuild(ctx, owner, GraphBuildInput{RepositoryRef: repoRef, Profile: profile})
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := json.Marshal(codeindex.Artifact{Commit: commit, Profile: profile,
		Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
		Nodes:    []codeindex.Node{{ID: "active", Name: "ActiveGraph", Kind: "function", Path: "source.go", Line: 1}}, Edges: []codeindex.Edge{}})
	if err != nil {
		t.Fatal(err)
	}
	digest := graphByteDigest(artifact)
	if _, err := store.PublishRepositoryGraph(ctx, owner, repoRef, build.ID, GraphArtifactInput{ContentSHA256: digest, Artifact: artifact}); err != nil {
		t.Fatal(err)
	}
	object, err := graphObjectFor(ctx, store.db, bound.ID, digest)
	if err != nil {
		t.Fatal(err)
	}
	old := strings.Repeat("a", 64)
	fresh := strings.Repeat("b", 64)
	for _, digest := range []string{old, fresh} {
		if err := store.graphBlobs.Put(ctx, bound.ID, digest, []byte("retention fixture")); err != nil {
			t.Fatal(err)
		}
	}
	oldBlob := filepath.Join(filename+".graphs", bound.ID, old+".json")
	freshBlob := filepath.Join(filename+".graphs", bound.ID, fresh+".json")
	activeBlob := filepath.Join(filename+".graphs", bound.ID, object.digest+".json")
	stagedBlob := filepath.Join(filename+".graphs", bound.ID, ".stage-fixture")
	if err := os.WriteFile(stagedBlob, []byte("staged test object"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{oldBlob, activeBlob, stagedBlob} {
		if err := os.Chtimes(path, clock, clock); err != nil {
			t.Fatal(err)
		}
	}
	clock = time.Now().UTC()
	handler, err := NewHandler(store, token)
	if err != nil {
		t.Fatal(err)
	}
	post := func(path string, params any) *httptest.ResponseRecorder {
		t.Helper()
		input, err := json.Marshal(params)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, APIPrefix+path, bytes.NewReader(input))
		req.Header.Set("Authorization", "Bearer "+token)
		writer := httptest.NewRecorder()
		handler.ServeHTTP(writer, req)
		return writer
	}
	pin := post("/memory/files/pin", map[string]any{"project": "demo", "machine": "shared", "logical_path": "AGENTS.md", "version": 1, "pinned": true})
	if pin.Code != 200 {
		t.Fatalf("pin memory version: %d %s", pin.Code, pin.Body.String())
	}
	policy := map[string]any{"project": "demo", "file_keep_versions": 1, "file_max_age_hours": 24, "blob_min_age_hours": 24}
	preview := post("/knowledge/retention", policy)
	var previewReport KnowledgeRetentionReport
	if preview.Code != 200 || json.Unmarshal(preview.Body.Bytes(), &previewReport) != nil ||
		previewReport.FileVersions != 1 || previewReport.GraphObjects != 2 || previewReport.Applied {
		t.Fatalf("preview data retention: %d %s", preview.Code, preview.Body.String())
	}
	expired := file
	expired.Version = 2
	if _, err := store.GetMemoryFile(ctx, owner, expired); err != nil {
		t.Fatalf("preview removed history: %v", err)
	}
	if _, err := os.Stat(oldBlob); err != nil {
		t.Fatalf("preview removed an object: %v", err)
	}
	peer, err := Open(filename, Options{Now: func() time.Time { return clock }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := peer.Close(); err != nil {
			t.Error(err)
		}
	})
	paused := pausedBackupBlobStore{Store: store.graphBlobs, opened: make(chan struct{}), resume: make(chan struct{})}
	store.graphBlobs = paused
	backupComplete := make(chan error, 1)
	go func() {
		_, err := store.Backup(ctx, filepath.Join(filepath.Dir(filename), "backup"))
		backupComplete <- err
	}()
	select {
	case <-paused.opened:
	case err := <-backupComplete:
		t.Fatalf("backup did not reach Graph Blob copying: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("backup did not start Graph Blob copying")
	}
	type result struct {
		report KnowledgeRetentionReport
		err    error
	}
	cleanupComplete := make(chan result, 1)
	go func() {
		report, err := peer.RetainKnowledge(ctx, owner, KnowledgeRetentionInput{Project: "demo", Apply: true,
			FileKeepVersions: 1, FileMaxAgeHours: 24, BlobMinAgeHours: 24})
		cleanupComplete <- result{report, err}
	}()
	select {
	case <-cleanupComplete:
		t.Fatal("retention ran while a peer was copying a protected backup")
	case <-time.After(120 * time.Millisecond):
	}
	close(paused.resume)
	if err := <-backupComplete; err != nil {
		t.Fatal(err)
	}
	select {
	case applied := <-cleanupComplete:
		if applied.err != nil || !applied.report.Applied || applied.report.FileVersions != 1 || applied.report.GraphObjects != 2 {
			t.Fatalf("apply data retention: %+v %v", applied.report, applied.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retention did not resume after the backup finished")
	}
	if _, err := store.GetMemoryFile(ctx, owner, expired); PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("expired revision remains readable: %v", err)
	}
	for _, version := range []int{1, 3, 4} {
		ref := file
		ref.Version = version
		if _, err := store.GetMemoryFile(ctx, owner, ref); err != nil {
			t.Fatalf("removed a pinned or current revision: %v", err)
		}
	}
	for _, path := range []string{oldBlob, stagedBlob} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatal("the aged unreferenced object was not removed")
		}
	}
	for _, path := range []string{freshBlob, activeBlob} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("removed a recent or referenced object: %v", err)
		}
	}
}
