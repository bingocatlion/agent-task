//go:build darwin || linux

// SPDX-License-Identifier: GPL-3.0-only

package runner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runtime"
)

func agentContinuationTask(identity string) domain.RunnerTask {
	return domain.RunnerTask{
		ID: "agent-stage", RunID: "run-one", NodeID: "agent", RunnerID: "test-runner", Attempt: 1,
		Provider: "codex", Prompt: "Use the preceding stage's workspace.",
		Action: domain.RunnerTaskActionContinueAgent, ExpectedWorkspaceIdentity: identity, Workspace: "runs/run-one/workspace",
		Sandbox: &domain.RunnerSandboxSpec{Profile: domain.SandboxProfile{ID: "native", Driver: domain.SandboxDriverNative}},
		Invocation: &domain.RunnerInvocation{
			RunID: "run-one", NodeID: "agent", InvocationID: "agent-stage",
			Executor: domain.BuiltInCodexExecutor(), CredentialSource: domain.RuntimeAuthLocal, DisableBrowser: true,
			Agent:                    domain.AgentDefinition{ID: "review", Name: "Review", ExecutorID: "codex", Prompt: "Read the earlier stage output."},
			RequireWorkspaceIdentity: true, ReportOutputs: true, ArtifactTransfer: true, OutputFiles: []string{"agent.txt"},
		},
	}
}

func TestBoundAgentContinuationRejectsAdditionalAuthority(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*domain.RunnerTask)
	}{
		{name: "unbound workspace", change: func(task *domain.RunnerTask) { task.ExpectedWorkspaceIdentity = "" }},
		{name: "unexpected task path", change: func(task *domain.RunnerTask) { task.Workspace = "runs/other/workspace" }},
		{name: "shell", change: func(task *domain.RunnerTask) { task.Command = "printf unexpected" }},
		{name: "personal account", change: func(task *domain.RunnerTask) { task.Invocation.CredentialSource = domain.RuntimeAuthPersonal }},
		{name: "wire credential", change: func(task *domain.RunnerTask) { task.Invocation.CodexAPIKey = "personal-fixture" }},
		{name: "project credential", change: func(task *domain.RunnerTask) { task.ProjectCredentialIDs = []string{"other-credential"} }},
		{name: "checkout", change: func(task *domain.RunnerTask) {
			task.Invocation.Repositories = []domain.RunnerRepository{{RepositoryID: "other-repo"}}
		}},
		{name: "previous provider session", change: func(task *domain.RunnerTask) { task.Invocation.ResumeSessionID = "old-session" }},
		{name: "other executable", change: func(task *domain.RunnerTask) { task.Invocation.Executor.Binary = "/bin/sh" }},
		{name: "additional CLI flags", change: func(task *domain.RunnerTask) { task.Invocation.Executor.Args = []string{"exec", "--full-auto"} }},
		{name: "hook", change: func(task *domain.RunnerTask) { task.Invocation.Agent.Hooks = []domain.AgentHook{{ID: "shell"}} }},
		{name: "private control artifact", change: func(task *domain.RunnerTask) {
			task.Invocation.OutputFiles = []string{".agentflow/private-home/auth.json"}
		}},
		{name: "launch environment", change: func(task *domain.RunnerTask) {
			task.Sandbox.Profile.Environment = map[string]string{"LD_PRELOAD": "custom.so"}
		}},
		{name: "provider environment credential", change: func(task *domain.RunnerTask) {
			task.Sandbox.Profile.Environment = map[string]string{"CODEX_API_KEY": "profile-fixture"}
		}},
		{name: "login relay", change: func(task *domain.RunnerTask) {
			task.Sandbox.Requirements = &domain.RunnerSandboxRequirements{RunnerLoginRelay: true}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			task := agentContinuationTask(strings.Repeat("1", 64))
			if !domain.ValidRunnerAgentContinuation(task) {
				t.Fatal("valid fixture continuation rejected")
			}
			test.change(&task)
			if domain.ValidRunnerAgentContinuation(task) {
				t.Fatal("unsupported continuation reached Agent execution")
			}
		})
	}
}

func TestBoundCodexContinuesWithOriginalWorkspaceAndArtifactReceipt(t *testing.T) {
	if !runtime.NativeSandboxAvailable(domain.SandboxDriverNative) {
		t.Skip("native sandbox is unavailable")
	}
	cli := t.TempDir()
	login := t.TempDir()
	const fixtureAuth = `{"fixture":"local-codex"}`
	if err := os.WriteFile(filepath.Join(login, "auth.json"), []byte(fixtureAuth), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODEX_HOME", login)
	t.Setenv("CODEX_API_KEY", "ambient-personal-fixture")
	t.Setenv("AGENTFLOW_GIT_TOKEN", "ambient-git-fixture")
	t.Setenv("PATH", cli+string(os.PathListSeparator)+os.Getenv("PATH"))
	fixture := `#!/bin/sh
set -eu
test "$(cat "$CODEX_HOME/auth.json")" = '` + fixtureAuth + `'
test -z "$(cat ` + strconv.Quote(filepath.Join(login, "auth.json")) + ` 2>/dev/null || true)"
test ! -e "$CODEX_HOME/config.toml"
test -z "${CODEX_API_KEY-}"
test -z "${AGENTFLOW_GIT_TOKEN-}"
test "$(cat previous.txt)" = 'original stage'
printf 'continued original stage\n' > agent.txt
printf '%s\n' '{"type":"item.completed","item":{"type":"agent_message","text":"fixture Codex completed"}}'
`
	if err := os.WriteFile(filepath.Join(cli, "codex"), []byte(fixture), 0o700); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		name                  string
		missingBeforeDispatch bool
		replaceOnStart        bool
		replaceOnUpload       bool
		missingInvocation     bool
	}{
		{name: "original"},
		{name: "missing before dispatch", missingBeforeDispatch: true},
		{name: "replaced after authorization", replaceOnStart: true},
		{name: "replaced during artifact transfer", replaceOnUpload: true},
		{name: "missing invocation", missingInvocation: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			root, runRoot, identity := boundWorkspaceFixture(t)
			task := agentContinuationTask(identity)
			if test.missingInvocation {
				task.Invocation = nil
				task.Command = "printf 'unexpected' > agent.txt"
			}
			workspace := filepath.Join(runRoot, boundWorkspaceChild)
			legacyScope := sha256.Sum256([]byte(task.RunID + "\x00" + task.NodeID))
			legacyHome := filepath.Join(workspace, ".agentflow", "private-home", fmt.Sprintf("codex-login-%x", legacyScope[:12]), ".codex")
			if err := os.MkdirAll(legacyHome, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(legacyHome, "config.toml"), []byte("fixture previous-node config"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(workspace, "previous.txt"), []byte("original stage\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if test.missingBeforeDispatch {
				if err := os.Rename(runRoot, runRoot+"-original"); err != nil {
					t.Fatal(err)
				}
			}
			completed := make(chan CompleteRequest, 1)
			var starts, uploads atomic.Int32
			replace := func() error {
				if err := os.Rename(runRoot, runRoot+"-original"); err != nil {
					return err
				}
				_, err := bindRunnerWorkspace(root, task.RunID)
				return err
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/runners/tasks/agent-stage/start":
					starts.Add(1)
					if test.replaceOnStart {
						if err := replace(); err != nil {
							t.Error(err)
							http.Error(w, "replacement fixture failed", http.StatusInternalServerError)
							return
						}
					}
				case "/runners/tasks/agent-stage/output-file":
					body, err := io.ReadAll(r.Body)
					if err != nil || r.URL.Query().Get("path") != "agent.txt" || string(body) != "continued original stage\n" {
						t.Errorf("unexpected declared artifact %q: %v", body, err)
					}
					uploads.Add(1)
					if test.replaceOnUpload {
						if err := replace(); err != nil {
							t.Error(err)
							http.Error(w, "replacement fixture failed", http.StatusInternalServerError)
							return
						}
					}
					sum := sha256.Sum256(body)
					_ = json.NewEncoder(w).Encode(domain.ArtifactBlob{ID: domain.RunnerOutputBlobID(task.ID, "agent.txt", task.Attempt),
						Size: int64(len(body)), SHA256: hex.EncodeToString(sum[:])})
					return
				case "/runners/tasks/agent-stage/complete":
					var req CompleteRequest
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
						t.Error(err)
					}
					completed <- req
				}
				_, _ = io.WriteString(w, `{"ok":true}`)
			}))
			defer server.Close()
			d := &Daemon{cfg: Config{DefaultWorkspaceRoot: root, DisableRunSandboxReuse: true},
				client: NewClient(server.URL), executor: runtime.NewExecutorRunner(), running: 1,
				controls: map[string]runnerTaskControl{}, pendingControls: map[string]string{}}
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			d.executeTask(ctx, task)
			select {
			case receipt := <-completed:
				if test.missingInvocation {
					if receipt.Status != domain.RunnerTaskFailed || starts.Load() != 0 || uploads.Load() != 0 || receipt.Outputs != nil {
						t.Fatalf("invalid invocation entered another execution path: %+v", receipt)
					}
					if _, err := os.Stat(filepath.Join(workspace, "agent.txt")); !os.IsNotExist(err) {
						t.Fatalf("invalid invocation executed a fallback command: %v", err)
					}
					return
				}
				if test.missingBeforeDispatch {
					if receipt.Status != domain.RunnerTaskFailed || starts.Load() != 0 || uploads.Load() != 0 || receipt.Outputs != nil {
						t.Fatalf("missing workspace acquired a terminal workspace receipt: %+v", receipt)
					}
					if _, err := os.Stat(runRoot); !os.IsNotExist(err) {
						t.Fatalf("Agent recreated the missing workspace: %v", err)
					}
					return
				}
				if test.replaceOnStart {
					if receipt.Status != domain.RunnerTaskFailed || starts.Load() != 1 || uploads.Load() != 0 ||
						receipt.Outputs != nil || !strings.Contains(receipt.Error, errBoundWorkspaceIdentity.Error()) {
						t.Fatalf("replacement acquired a terminal workspace receipt: %+v", receipt)
					}
					if _, err := os.Stat(filepath.Join(workspace, "agent.txt")); !os.IsNotExist(err) {
						t.Fatalf("Agent reached the replacement workspace: %v", err)
					}
					return
				}
				if test.replaceOnUpload {
					if receipt.Status != domain.RunnerTaskFailed || starts.Load() != 1 || uploads.Load() != 1 ||
						receipt.Outputs != nil || !strings.Contains(receipt.Error, errBoundWorkspaceIdentity.Error()) {
						t.Fatalf("replacement acquired a completion receipt with original artifacts: %+v", receipt)
					}
					return
				}
				if receipt.Status != domain.RunnerTaskSuccess || starts.Load() != 1 || uploads.Load() != 1 ||
					receipt.Outputs == nil || receipt.Outputs.WorkspaceIdentity != identity ||
					receipt.Outputs.FileBlobs["agent.txt"].SHA256 == "" || !strings.Contains(receipt.Result, "fixture Codex completed") {
					t.Fatalf("missing original Agent receipt: %+v", receipt)
				}
				if hostLogin, err := os.ReadFile(filepath.Join(login, "auth.json")); err != nil || string(hostLogin) != fixtureAuth {
					t.Fatalf("task changed the Runner's original provider login: %v", err)
				}
				if err := filepath.WalkDir(workspace, func(path string, entry os.DirEntry, err error) error {
					if err == nil && entry.Name() == "auth.json" {
						t.Errorf("local login remained in the run workspace: %s", path)
					}
					return err
				}); err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("Runner did not post the terminal Agent receipt")
			}
		})
	}
}
