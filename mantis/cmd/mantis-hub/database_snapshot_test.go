package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

func TestSQLiteBackupCLI_RestoresLiveDataAndRefusesDamagedBundles(t *testing.T) {
	ctx := t.Context()
	tmp := t.TempDir()
	db := filepath.Join(tmp, "source.db")
	source, err := hub.Open(db, hub.Options{})
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(err)
	t.Cleanup(func() { check(source.Close()) })
	check(source.Init(ctx))
	const ownerToken = "acceptance-backup-owner-token-12345678"
	owner, err := source.Authenticate(ctx, ownerToken, ownerToken)
	check(err)
	_, err = source.CreateProject(ctx, owner, hub.Project{ID: "demo"})
	check(err)
	worker, err := source.CreateAgent(ctx, owner, hub.AgentInput{Project: "demo", Name: "Worker"})
	check(err)
	actor, err := source.Authenticate(ctx, worker.Token, ownerToken)
	check(err)
	tasks, err := source.Import(ctx, owner, hub.ImportInput{Project: "demo", Change: "restore",
		Entries: []hub.ImportEntry{
			{Key: "lease", Title: "Restored claim", Fingerprint: strings.Repeat("a", 64)},
			{Key: "approved", Title: "Restored review", Fingerprint: strings.Repeat("b", 64)},
			{Key: "run", Title: "Restored Runner binding", Fingerprint: strings.Repeat("d", 64)},
		}})
	check(err)
	claimReq := hub.ClaimTaskInput{Project: "demo", TaskID: tasks[0].ID, RequestID: "keep-lease"}
	claim, err := source.ClaimTask(ctx, actor, claimReq)
	check(err)
	submitted, err := source.ClaimTask(ctx, actor, hub.ClaimTaskInput{Project: "demo", TaskID: tasks[1].ID})
	check(err)
	_, err = source.Handoff(ctx, actor, hub.HandoffInput{LeaseInput: hub.LeaseInput{
		Project: "demo", TaskID: submitted.ID, ClaimToken: submitted.Token, LeaseGeneration: submitted.LeaseGeneration},
		ToStatus: "review", Note: "Review this work.", RequestID: "handoff"})
	check(err)
	review := hub.ReviewInput{Project: "demo", TaskID: submitted.ID, Verdict: "approve", ExpectedRevision: &submitted.Attempt, RequestID: "approve"}
	_, err = source.Review(ctx, owner, review)
	check(err)
	_, err = source.PublishRule(ctx, owner, hub.RuleInput{Slug: "review", Body: "Recheck snapshot evidence."})
	check(err)
	_, err = source.BindRule(ctx, owner, hub.RuleBinding{Project: "demo", Slug: "review"})
	check(err)
	_, err = source.PutMemory(ctx, actor, hub.MemoryInput{MemoryQuery: hub.MemoryQuery{Project: "demo", Key: "notes.md"}, Body: "From the original workspace."})
	check(err)
	binding, err := source.PutDispatchBinding(ctx, owner, hub.DispatchBinding{Project: "demo", BaseURL: "https://fixture.example",
		PlatformProject: "exec", WorkflowID: "workflow", RunnerID: "runner", Enabled: true})
	check(err)

	repository, err := source.LinkRepository(ctx, owner, hub.RepositoryInput{Project: "demo", Remote: "https://fixture.example/a/repo.git"})
	check(err)
	ref := hub.RepositoryRef{Project: "demo", RepositoryID: repository.ID}
	zero := int64(0)
	commit := strings.Repeat("c", 40)
	_, err = source.SyncRepositoryBranches(ctx, owner, hub.BranchObservation{RepositoryRef: ref, ExpectedVersion: &zero,
		DefaultBranch: "trunk", Branches: []hub.RepositoryBranch{{Name: "trunk", Commit: commit}}})
	check(err)
	profile := codeindex.Profile{IndexerVersion: "fixture", IndexConfigSHA256: strings.Repeat("e", 64)}
	build, err := source.PrepareGraphBuild(ctx, owner, hub.GraphBuildInput{RepositoryRef: ref, Profile: profile})
	check(err)
	raw, err := json.Marshal(codeindex.Artifact{Commit: commit, Profile: profile,
		Coverage: codeindex.Coverage{Scope: ".", Files: 1, Languages: []string{"go"}, Exclusions: []string{}},
		Nodes:    []codeindex.Node{{ID: "symbol", Name: "Search", Kind: "function", Path: "source.go", Line: 1}}, Edges: []codeindex.Edge{}})
	check(err)
	publication, err := source.PublishRepositoryGraph(ctx, owner, ref, build.ID, hub.GraphArtifactInput{
		ContentSHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Artifact: raw})
	check(err)
	page, err := source.Events(ctx, owner, "demo", 0)
	check(err)

	backup, restored := filepath.Join(tmp, "backup"), filepath.Join(tmp, "restored")
	check(run(ctx, []string{"db-backup", "-db", db, "-out", backup}))
	image, err := os.ReadFile(filepath.Join(backup, "mantis.db"))
	check(err)
	if bytes.Contains(image, []byte(claim.Token)) {
		t.Fatal("keyed claim lease credential was stored in plaintext")
	}
	_, err = source.PutMemory(ctx, owner, hub.MemoryInput{MemoryQuery: hub.MemoryQuery{Project: "demo", Key: "later.md"}, Body: "After the backup."})
	check(err)
	check(run(ctx, []string{"db-restore", "-backup", backup, "-out", restored}))
	target, err := hub.Open(filepath.Join(restored, "mantis.db"), hub.Options{})
	check(err)
	t.Cleanup(func() { check(target.Close()) })
	check(target.Ready(ctx))
	recovered, err := target.Authenticate(ctx, worker.Token, ownerToken)
	check(err)
	replay, err := target.ClaimTask(ctx, recovered, claimReq)
	check(err)
	if replay.Token != claim.Token || replay.LeaseGeneration != claim.LeaseGeneration {
		t.Fatal("restored database lost the original lease receipt")
	}
	approved, err := target.Review(ctx, owner, review)
	check(err)
	if approved.Status != "done" || approved.ID != tasks[1].ID {
		t.Fatal("restored database lost the review receipt or approved task")
	}
	rules, err := target.Rules(ctx, recovered, hub.RuleQuery{Project: "demo", Target: "codex"})
	check(err)
	ruleJSON, err := json.Marshal(rules)
	check(err)
	if !strings.Contains(string(ruleJSON), "Recheck snapshot evidence.") {
		t.Fatal("restored database omitted the rule binding")
	}
	memory, err := target.SearchMemory(ctx, recovered, hub.MemoryQuery{Project: "demo"})
	check(err)
	if len(memory) != 1 || memory[0].Key != "notes.md" {
		t.Fatal("snapshot missed prior memory or contained post-backup changes")
	}
	dispatch, err := target.ReserveKeyedDispatch(ctx, recovered, hub.DispatchInput{
		ClaimInput: hub.ClaimInput{Project: "demo", Change: "restore"}, RequestID: "verify-binding", BaseURL: binding.BaseURL,
		PlatformProject: binding.PlatformProject, WorkflowID: binding.WorkflowID, TaskID: tasks[2].ID})
	check(err)
	if dispatch == nil || dispatch.Target.ID != binding.ID {
		t.Fatal("restored database lost the authorized Runner binding")
	}
	graph, err := target.QueryRepositoryGraph(ctx, recovered, hub.GraphQueryInput{RepositoryRef: ref, Scope: "default", Symbol: "Search"})
	check(err)
	if len(graph.Nodes) != 1 || graph.Status.Snapshot.ID != publication.Snapshot.ID {
		t.Fatal("restored graph metadata or Blob is missing")
	}
	events, err := target.Events(ctx, recovered, "demo", 0)
	check(err)
	if len(events.Items) < len(page.Items) || events.Items[len(page.Items)-1].Cursor != page.Next {
		t.Fatal("restored event cursor diverged")
	}

	if err := run(ctx, []string{"db-restore", "-backup", backup, "-out", restored}); err == nil {
		t.Fatal("restore overwrote an existing destination")
	}
	manifestBytes, err := os.ReadFile(filepath.Join(backup, "manifest.json"))
	check(err)
	var manifest storage.SnapshotManifest
	check(json.Unmarshal(manifestBytes, &manifest))
	if len(manifest.Files) != 2 || manifest.Files[1].SHA256 == publication.Snapshot.ContentSHA256 {
		t.Fatal("backup did not record the physical graph checksum")
	}
	path := filepath.Join(backup, filepath.FromSlash(manifest.Files[1].Path))
	sealed, err := os.ReadFile(path)
	check(err)
	if bytes.Equal(sealed, raw) || bytes.Contains(sealed, []byte(`"Search"`)) {
		t.Fatal("backup contained a plaintext code graph")
	}
	sealed[0] ^= 0x01
	check(os.WriteFile(path, sealed, 0600))
	failed := filepath.Join(tmp, "failed")
	if err := run(ctx, []string{"db-restore", "-backup", backup, "-out", failed}); err == nil {
		t.Fatal("restore accepted a corrupted graph")
	}
	if _, err := os.Stat(failed); !os.IsNotExist(err) {
		t.Fatal("failed import left a partially restored destination")
	}
}
