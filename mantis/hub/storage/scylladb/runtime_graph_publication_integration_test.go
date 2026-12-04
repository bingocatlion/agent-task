//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaCodeGraphPublishesEncryptedCommits(t *testing.T) {
	verifyLiveGraphPublication(t, buildCodeGraphFixture(t, "PreviousStep"), buildCodeGraphFixture(t, "CurrentStep"))
}

func TestLiveScyllaTenantPublishesEncryptedGraphHistory(t *testing.T) {
	profile := codeindex.Profile{IndexerVersion: "codegraph-fixture", IndexConfigSHA256: strings.Repeat("c", 64)}
	makeArtifact := func(commit, symbol string) codeindex.Artifact {
		return codeindex.Artifact{Commit: commit, Profile: profile,
			Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
			Nodes:    []codeindex.Node{{ID: symbol, Name: symbol, Kind: "function", Path: "fixture.go", Line: 1}}, Edges: []codeindex.Edge{}}
	}
	verifyLiveGraphPublication(t, makeArtifact(strings.Repeat("a", 40), "Before"), makeArtifact(strings.Repeat("b", 40), "After"))
}

func verifyLiveGraphPublication(t *testing.T, old, next codeindex.Artifact) {
	t.Helper()
	_, writer, reader := liveRuntimeStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ref := linkTestRepository(t, writer, project)
	blobs, keys := testGraphStorage(t)
	writer.graphBlobs, writer.graphKeys = blobs, keys
	reader.graphBlobs, reader.graphKeys = blobs, keys
	ctx := t.Context()

	observe := func(expected int64, artifact codeindex.Artifact) storage.GraphBuild {
		t.Helper()
		branch := storage.RepositoryBranch{Name: "main", Commit: artifact.Commit}
		if _, err := writer.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, expected, branch.Name, []storage.RepositoryBranch{branch}); err != nil {
			t.Fatal(err)
		}
		build, err := writer.PrepareRuntimeGraph(ctx, ref, testOwnerBearer, storage.GraphBuildInput{RepositoryRef: graphRepositoryRef(ref),
			ExpectedCommit: artifact.Commit, Profile: artifact.Profile})
		if err != nil {
			t.Fatal(err)
		}
		return build
	}
	older, latest := observe(0, old), observe(1, next)
	latestArtifact := graphArtifactBody(t, next)
	current, err := writer.PublishRuntimeGraph(ctx, ref, testOwnerBearer, latest, latestArtifact)
	if err != nil || !current.Current {
		t.Fatalf("publish latest CodeGraph output: %v", err)
	}
	oldPublication, err := reader.PublishRuntimeGraph(ctx, ref, testOwnerBearer, older, graphArtifactBody(t, old))
	if err != nil || oldPublication.Current {
		t.Fatalf("late CodeGraph output was not preserved as history: %v", err)
	}
	status, err := reader.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", "")
	if err != nil || status.Snapshot == nil || status.Snapshot.Commit != next.Commit || status.State != "ready" {
		t.Fatalf("default branch did not resolve the latest snapshot: %v", err)
	}
	body, err := reader.RuntimeGraphArtifact(ctx, ref, testAgentBearer, status)
	if err != nil || !bytes.Equal(body, latestArtifact.Body) {
		t.Fatalf("native CQL reader did not return the published graph bytes: %v", err)
	}
	status, err = reader.RuntimeGraphStatus(ctx, ref, testAgentBearer, "", old.Commit)
	if err != nil || status.Snapshot == nil || status.Snapshot.ID != oldPublication.Snapshot.ID {
		t.Fatalf("could not resolve the historical CodeGraph output: %v", err)
	}
	snapshot, err := reader.Read(ctx, ref.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	row, found, err := readRuntimeGraphSnapshot(ctx, snapshot, ref, current.Snapshot.ID)
	if err != nil || !found {
		t.Fatalf("read published graph envelope reference: %v", err)
	}
	file, err := blobs.Open(ctx, graphBlobDirectory(ref), row.Object.Digest)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := io.ReadAll(file)
	closeErr := file.Close()
	id, envelopeErr := storage.ContentEnvelopeKeyID(sealed)
	if err != nil || closeErr != nil || envelopeErr != nil || id != keys.ActiveID() || bytes.Contains(sealed, latestArtifact.Body) ||
		contentRef(sealed) != row.Object.Digest || row.Object.Digest == current.Snapshot.ContentSHA256 {
		t.Fatal("shared blob store did not hold the verified ciphertext envelope")
	}
	t.Logf("Validated graph output for two commits and an encrypted shared object (%d bytes)", len(sealed))
}

func buildCodeGraphFixture(t *testing.T, symbol string) codeindex.Artifact {
	t.Helper()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "fixture.go"), []byte("package fixture\nfunc "+symbol+"() int { return 42 }\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git",
			append([]string{"-c", "user.name=Mantis Fixture", "-c", "user.email=fixture@example.invalid", "-c", "core.hooksPath=" + os.DevNull}, args...)...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "GIT_CONFIG_GLOBAL="+os.DevNull, "GIT_CONFIG_NOSYSTEM=1")
		raw, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("local graph fixture Git command failed: %v", err)
		}
		return strings.TrimSpace(string(raw))
	}
	runGit("init", "-qb", "main")
	runGit("add", "fixture.go")
	runGit("commit", "-qm", symbol)
	commit := runGit("rev-parse", "HEAD")
	indexer := codeindex.CodeGraph{}
	profile, err := indexer.Profile(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := indexer.Build(t.Context(), root, commit, profile)
	if err != nil {
		t.Fatal(err)
	}
	for _, node := range artifact.Nodes {
		if node.Name == symbol {
			return artifact
		}
	}
	t.Fatalf("CodeGraph omitted fixture symbol %s", symbol)
	return codeindex.Artifact{}
}

func graphArtifactBody(t *testing.T, artifact codeindex.Artifact) storage.RuntimeGraphArtifact {
	t.Helper()
	body, err := json.Marshal(artifact)
	if err != nil {
		t.Fatal(err)
	}
	return storage.RuntimeGraphArtifact{Digest: contentRef(body), Body: body, Coverage: artifact.Coverage}
}
