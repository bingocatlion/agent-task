package engine

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestRepositoryFallbackIsOwnedByTheFirstAgent(t *testing.T) {
	for _, tc := range []struct {
		name, previous string
		want           bool
	}{
		{"first Agent", "", true}, {"after approval", "approval", true}, {"after script", "script", false}, {"after Agent", "agent", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := domain.WorkflowNode{ID: "first", Type: "agent"}
			wf := domain.WorkflowDefinition{Nodes: []domain.WorkflowNode{n}}
			if tc.previous != "" {
				wf.Nodes = append(wf.Nodes, domain.WorkflowNode{ID: "before", Type: tc.previous})
				wf.Edges = []domain.WorkflowEdge{{Source: "before", Target: "first"}}
			}
			if got := firstRepositoryAgent(wf, n); got != tc.want {
				t.Fatalf("fallback allowed = %v, want %v", got, tc.want)
			}
			n.Type = "script"
			if firstRepositoryAgent(wf, n) {
				t.Fatal("a script cannot receive a fallback prompt")
			}
		})
	}
}

func testRunCredentials(token string) runtime.RunCredentials {
	return runtime.RunCredentials{GitHTTPCredentials: map[string]domain.GitHTTPExecutionCredential{
		"github.com":      {GitHTTPCredential: domain.GitHTTPCredential{Host: "github.com", Username: "x-access-token", Platform: domain.GitPlatformGitHub}, Token: token},
		"git.example.com": {GitHTTPCredential: domain.GitHTTPCredential{Host: "git.example.com", Username: "private", Platform: domain.GitPlatformOther}, Token: token},
	}}
}
func withGitToken(ctx context.Context, token string) context.Context {
	return withRunGitCredentials(ctx, testRunCredentials(token))
}

func TestNativeRepositoryFallbackPreservesFrozenCheckout(t *testing.T) {
	source, _ := selectedBranchTestRemote(t)
	bundlePath := filepath.Join(t.TempDir(), "repository.bundle")
	mustGit(t, source, "bundle", "create", bundlePath, "--all")
	bundle, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	const script = `#!/bin/sh
set -eu
if [ "${1:-}" = --version ]; then
	printf '%s\n' '2.1.0 (Claude Code)'
	exit 0
fi
printf '%s\n' '{"type":"system","subtype":"init","session_id":"repository-fallback-fixture"}'
branch=__BRANCH__
if [ -n "$branch" ]; then
	printf '%s' __BUNDLE__ | base64 --decode > recovery.bundle
	git clone --quiet --branch "$branch" -- recovery.bundle checkout
	git -C checkout remote set-url origin __ORIGIN__
	printf '%s\n' 'draft produced during recovery' > checkout/draft.txt
fi
AGENTFLOW_GATE_RESULT_PATH=.agentflow/gate-results/recover/attempt-1.json \
	.agentflow/config/repository-fallback-agent/gate-mcp >/dev/null <<'MANTIS_GATE'
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18"}}
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"submit_gate_result","arguments":{"decision":"pass","reason":"fixture checkout ready"}}}
MANTIS_GATE
printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"checkout prepared"}'
`
	const workBranch = "feature/continue"
	for _, tc := range []struct {
		name       string
		branch     string
		misbound   bool
		localFirst bool
		localLast  bool
		errorText  string
	}{
		{name: "frozen_branch_and_local_snapshot", branch: workBranch, localFirst: true},
		{name: "wrong_branch", branch: "master", errorText: "不是工作区记录的工作分支"},
		{name: "wrong_origin", branch: workBranch, misbound: true, errorText: "origin differs from the frozen clone URL"},
		{name: "missing_local_source", errorText: "localPath is not a readable directory"},
		{name: "remote_repaired_but_local_missing", branch: workBranch, localLast: true, errorText: "repository notes: checkout is missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			frozenOrigin := filepath.Join(root, "checkout.git")
			observedOrigin := frozenOrigin
			if tc.misbound {
				observedOrigin += ".other"
			}
			localPath := filepath.Join(root, "local-notes")
			if tc.localFirst {
				if err := os.Mkdir(localPath, 0o700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(localPath, "notes.txt"), []byte("original local snapshot\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			local := domain.RepositoryContext{
				RepositoryID: "notes", Name: "notes", LocalPath: localPath, WorkspaceDir: "notes",
			}
			remote := domain.RepositoryContext{
				RepositoryID: "checkout", Name: "checkout", CloneURL: frozenOrigin, WorkspaceDir: "checkout",
				BaseBranch: "master", DefaultBranch: "master", WorkBranch: workBranch, RequireExistingWorkBranch: true,
			}
			repositories := []domain.RepositoryContext{remote}
			switch {
			case tc.localFirst:
				repositories = []domain.RepositoryContext{local, remote}
			case tc.localLast:
				repositories = append(repositories, local)
			case tc.branch == "":
				repositories = []domain.RepositoryContext{local}
			}
			cli := filepath.Join(root, "claude")
			contents := strings.NewReplacer(
				"__BRANCH__", shellSingleQuote(tc.branch),
				"__BUNDLE__", shellSingleQuote(base64.StdEncoding.EncodeToString(bundle)),
				"__ORIGIN__", shellSingleQuote(observedOrigin),
			).Replace(script)
			if err := os.WriteFile(cli, []byte(contents), 0o700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("AGENTFLOW_MANAGED_CLI_ROOT", root)
			t.Setenv("AGENTFLOW_CLAUDE_BIN", cli)
			store, err := repo.OpenTest()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(store.Close)
			const owner = 91
			const agentID = "repository-fallback-agent"
			if err := store.PutUser(domain.User{ID: owner, LoginName: "repository-fallback-owner", ClaudeCodeAPIKey: "fixture-only"}); err != nil {
				t.Fatal(err)
			}
			if err := store.PutAgent(domain.AgentDefinition{ID: agentID, Name: "Recover", ExecutorID: "claude"}); err != nil {
				t.Fatal(err)
			}
			workflow := domain.WorkflowDefinition{ID: "repository-fallback", Name: "Verify restored checkout", SandboxProfileID: repo.TestNativeSandboxID,
				Nodes: []domain.WorkflowNode{
					{ID: "recover", Type: "agent", AgentID: agentID, ExecutorID: "claude", MaxAttempts: 1},
					{ID: "consume", Type: "script", Script: "cat checkout/version.txt checkout/draft.txt notes/notes.txt > handoff.txt",
						ArtifactOutputs: []domain.ArtifactContract{{Name: "handoff", Path: "handoff.txt", MediaType: "text/plain", Required: true}}},
				}, Edges: []domain.WorkflowEdge{{Source: "recover", Target: "consume", When: "success"}}}
			if err := store.PutWorkflow(workflow); err != nil {
				t.Fatal(err)
			}
			engine := New(store, runtime.NewManager(t.TempDir()))
			run, err := engine.StartWithRepositoriesContext(workflow.ID, "recover fixture", repositories,
				domain.TelemetryContext{ResponsibleUserID: owner, ExecutionMode: domain.ExecutionModeCloud})
			if err != nil {
				t.Fatal(err)
			}
			finished := waitRun(t, store, run.ID, 20*time.Second, func(current domain.Run) bool {
				return (domain.TerminalRunStatus(current.Status) || current.Status == "waiting") &&
					current.OwnerInstanceID == "" && !engine.isRunSchedulerActive(current.ID)
			})
			recover, consume := finished.Nodes["recover"], finished.Nodes["consume"]
			if tc.errorText != "" {
				if finished.Status != "failed" || recover.Status != "failed" ||
					!strings.Contains(recover.Error, tc.errorText) || consume.Attempt != 0 {
					t.Fatalf("invalid checkout reached downstream or lost its diagnosis: run=%s recover=%+v consume=%+v", finished.Status, recover, consume)
				}
				if tc.branch == "" && recover.SessionID != "" {
					t.Fatalf("unavailable local source was delegated to a CLI: session=%s", recover.SessionID)
				}
				return
			}
			if finished.Status != "succeeded" || recover.Attempt != 1 || consume.Attempt != 1 ||
				recover.GateResult == nil || recover.GateResult.Decision != "pass" {
				t.Fatalf("valid fallback did not complete in-place: run=%s recover=%+v consume=%+v", finished.Status, recover, consume)
			}
			const handoff = "existing feature work\ndraft produced during recovery\noriginal local snapshot\n"
			for _, artifact := range finished.Artifacts {
				if artifact.NodeID == "consume" && artifact.Name == "handoff" && artifact.Content == handoff {
					return
				}
			}
			t.Fatal("handoff artifact lost the frozen branch, draft or prepared local snapshot")
		})
	}
}
