// SPDX-License-Identifier: GPL-3.0-only
package runner

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/repo"
)

func TestMantisExecutionUIWithRunner(t *testing.T) {
	browserLibrary := os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT")
	if browserLibrary == "" {
		t.Skip("build the execution bundle and set MANTIS_EXECUTION_PLAYWRIGHT")
	}
	const secret = "isolated-mantis-execution-test-session"
	t.Setenv("AGENTFLOW_SESSION_SECRET", secret)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("MANTIS_EXECUTION_UI", "")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT", "legacy")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT_FILE", "")
	if os.Getenv("MANTIS_TEST_EXECUTION_CUTOVER") != "" {
		path := filepath.Join(t.TempDir(), "rollout")
		if err := os.WriteFile(path, []byte("legacy\n"), 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("MANTIS_EXECUTION_ROLLOUT_FILE", path)
	}
	t.Setenv("MANTIS_HUB_WEB_URL", "http://127.0.0.1:7420/")
	adminUI := os.Getenv("MANTIS_TEST_ADMIN_UI") != ""
	if adminUI {
		t.Setenv("AGENTFLOW_PROJECT_CREDENTIAL_KEY", base64.StdEncoding.EncodeToString(make([]byte, 32)))
	}
	workbench := os.Getenv("MANTIS_TEST_WORKBENCH") != ""
	if workbench {
		t.Setenv("AGENTFLOW_ASSISTANT_SESSION_DIR", t.TempDir())
		fixture := filepath.Join(t.TempDir(), "codex")
		if err := os.WriteFile(fixture, []byte(mantisWorkbenchCodex), 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("AGENTFLOW_CODEX_BIN", fixture)
	}
	platform, store, _ := newDaemonTestServer(t)
	project := domain.Project{ID: "mui-proof", Key: "mui", Name: "MUI rollout project", Description: "Execution workspace"}
	user := func(name string) domain.User {
		t.Helper()
		if err := store.PutUser(domain.User{LoginName: name, ChineseName: name}); err != nil {
			t.Fatal(err)
		}
		saved, ok := store.UserByLoginName(name)
		if !ok {
			t.Fatal("missing user", name)
		}
		return saved
	}
	owner, viewer := user("mui-owner"), user("mui-viewer")
	member, admin := user("mui-member"), user("mui-admin")
	if workbench {
		if _, err := store.UpdateUserCredentials(owner.ID, repo.UserCredentialUpdate{CodexAPIKey: "isolated-protocol-fixture"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.GrantPlatformAdmin(admin.LoginName); err != nil {
		t.Fatal(err)
	}
	project.OwnerID = owner.ID
	project.Members = []domain.ProjectMember{
		{UserID: viewer.ID, Role: domain.ProjectRoleViewer},
		{UserID: member.ID, Role: domain.ProjectRoleMember},
	}
	if err := store.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if err := store.PutIssue(domain.Issue{
		ID: "mui-requirement", ProjectID: project.ID, Title: "MUI fixture requirement", Description: "Trace the work in the execution workspace", Status: "todo", Priority: "high",
	}); err != nil {
		t.Fatal(err)
	}
	for _, workflow := range []domain.WorkflowDefinition{
		{ID: "mui-gated", Name: "MUI gated workflow", ProjectID: project.ID, SandboxProfileID: "test-native", Nodes: []domain.WorkflowNode{
			{ID: "produce", Name: "Produce evidence", Type: "script", ScriptLanguage: "shell", Script: "printf 'mui-runner-evidence\\n'", MaxAttempts: 1},
			{ID: "gate", Name: "Release gate", Type: "approval", MaxAttempts: 1, RejectTo: "produce"},
			{ID: "finish", Name: "Complete execution", Type: "script", ScriptLanguage: "shell", Script: "printf 'mui-runner-approved\\n'", MaxAttempts: 1},
		}, Edges: []domain.WorkflowEdge{{ID: "enter", Source: "produce", Target: "gate", When: "success"}, {ID: "leave", Source: "gate", Target: "finish", When: "success"}}},
		{ID: "mui-failed", Name: "MUI failing workflow", ProjectID: project.ID, SandboxProfileID: "test-native", Nodes: []domain.WorkflowNode{
			{ID: "fail", Name: "Fail intentionally", Type: "script", ScriptLanguage: "shell", Script: "printf 'mui-runner-failure\\n'; exit 4", MaxAttempts: 1},
		}},
		{ID: "mui-controls", Name: "MUI control workflow", ProjectID: project.ID, SandboxProfileID: "test-native", Nodes: []domain.WorkflowNode{
			{ID: "hold", Name: "Hold for controls", Type: "script", ScriptLanguage: "shell", Script: "printf 'mui-runner-control\\n'; exec sleep 30", MaxAttempts: 1},
		}},
	} {
		if err := store.PutWorkflow(workflow); err != nil {
			t.Fatal(err)
		}
		if workbench && workflow.ID == "mui-gated" {
			workflow.ID, workflow.Name = "mui-gated-template", "MUI gated template"
			if err := store.PutGenericTemplate(repo.GenericTemplate{Workflow: workflow}); err != nil {
				t.Fatal(err)
			}
		}
	}
	machine, _ := startPoolRunnerWithConfig(t, store, Config{
		ServerURL: platform.URL, BootstrapToken: "boot-secret", Name: "mui-real-runner", MaxConcurrency: 1,
		StatePath: filepath.Join(t.TempDir(), "runner.json"), DefaultWorkspaceRoot: filepath.Join(t.TempDir(), "workspaces"),
		HeartbeatInterval: time.Second, LongPollTimeout: 2 * time.Second,
	})
	machine.OwnerUserID = owner.ID
	if err := store.PutRunner(machine); err != nil {
		t.Fatal(err)
	}
	if err := store.SetRunnerSharedProjects(machine.ID, owner.ID, []string{project.ID}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetProjectDefaultRunner(owner.ID, project.ID, machine.ID); err != nil {
		t.Fatal(err)
	}
	revoke := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/conversation" && workbench {
			run, ok := store.Run(r.URL.Query().Get("run"))
			if !ok || run.ExecutionContext.ProjectID != project.ID || run.Status != "succeeded" {
				http.Error(w, "expected a finished fixture run", http.StatusBadRequest)
				return
			}
			now := time.Now()
			conversation := domain.AssistantSession{
				ID: "mui-workbench-proof", UserID: owner.ID, Title: "MUI workbench acceptance", TitleEdited: true,
				ProjectID: project.ID, Source: domain.AssistantSourceChat, Executor: "codex", Model: "codex:gpt-5.5",
				ExecutionTarget: &domain.AssistantExecutionTarget{Pool: domain.ExecutionModeCloud},
				CreatedAt:       now, UpdatedAt: now,
				Messages: []domain.AssistantMessage{
					{Role: "user", Content: "Review the workflow evidence.", AuthorID: owner.ID, CreatedAt: now},
					{Role: "assistant", Content: "The approved workflow produced evidence.\n\n```text workbench-note.txt\nworkbench-note-evidence\n```", RunIDs: []string{run.ID}, CreatedAt: now,
						Activity: []domain.AssistantActivityEvent{{Kind: "tool", Tool: "runs_get", Detail: "Read the approved run", ID: "proof-read-run", At: &now}}},
				},
			}
			if err := store.PutAssistantSession(owner.ID, conversation); err != nil {
				t.Error(err)
				http.Error(w, "fixture failed", http.StatusInternalServerError)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if r.Method != http.MethodPost || r.URL.Path != "/viewer" {
			http.NotFound(w, r)
			return
		}
		updated, ok := store.Project(project.ID)
		if !ok {
			http.NotFound(w, r)
			return
		}
		updated.Members = []domain.ProjectMember{{UserID: member.ID, Role: domain.ProjectRoleMember}}
		if err := store.PutProject(updated); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(revoke.Close)
	token := func(u domain.User, at time.Time) string {
		t.Helper()
		signed, err := auth.SignUser(&auth.User{ID: u.ID, LoginName: u.LoginName, ChineseName: u.ChineseName, AuthTime: at}, secret)
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "node", "../../e2e/mantis/execution-ui.mjs")
	cmd.Env = append(os.Environ(),
		"MANTIS_TEST_PLATFORM="+platform.URL,
		"MANTIS_TEST_RUNNER="+machine.ID,
		"MANTIS_TEST_OWNER="+token(owner, time.Now()),
		"MANTIS_TEST_VIEWER="+token(viewer, time.Now()),
		"MANTIS_TEST_MEMBER="+token(member, time.Now()),
		"MANTIS_TEST_ADMIN="+token(admin, time.Now()),
		"MANTIS_TEST_ADMIN_ID="+strconv.FormatInt(admin.ID, 10),
		"MANTIS_TEST_EXPIRED="+token(viewer, time.Now().Add(-30*24*time.Hour)),
		"MANTIS_TEST_REVOKE="+revoke.URL+"/viewer",
		"MANTIS_TEST_CONVERSATION="+revoke.URL+"/conversation",
	)
	output, err := cmd.CombinedOutput()
	t.Logf("%s", output)
	if err != nil {
		t.Fatal(err)
	}
	success, failed, configuredSandbox := false, false, false
	for _, runTask := range store.RunnerTasks() {
		if runTask.RunnerID == machine.ID {
			success = success || runTask.Status == domain.RunnerTaskSuccess
			failed = failed || runTask.Status == domain.RunnerTaskFailed
			if runTask.Status == domain.RunnerTaskSuccess && runTask.Command != "" && runTask.Sandbox != nil &&
				runTask.Sandbox.Profile.Name == "Admin proof native sandbox" {
				configuredSandbox = true
			}
		}
	}
	if adminUI && !configuredSandbox {
		t.Fatal("the Runner did not finish a task using the sandbox configured in MUI")
	}
	if !success || !failed {
		t.Fatalf("real Runner did not record success and failure (success=%v failure=%v)", success, failed)
	}
}

// Exercises the actual app-server transport, generation persistence and event
// stream in a repeatable way without a model account or a network dependency.
const mantisWorkbenchCodex = `#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) echo '{"id":1,"result":{}}' ;;
    *'"method":"thread/start"'*|*'"method":"thread/resume"'*) echo '{"id":2,"result":{"thread":{"id":"workbench-thread"}}}' ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"method":"turn/started","params":{"threadId":"workbench-thread","turn":{"id":"workbench-turn"}}}' '{"id":3,"result":{"turn":{"id":"workbench-turn"}}}'
      printf '%s\n' '{"method":"item/started","params":{"item":{"type":"commandExecution","id":"read-marker","command":"printf workbench-live-proof","status":"inProgress"}}}'
      marker="$(printf workbench-live-proof)"
      sleep 2
      printf '%s\n' '{"method":"item/completed","params":{"item":{"type":"commandExecution","id":"read-marker","command":"printf workbench-live-proof","status":"completed","exitCode":0}}}'
      printf '%s\n' '{"method":"item/agentMessage/delta","params":{"itemId":"answer","delta":"Live tool result received."}}'
      printf '{"method":"item/completed","params":{"item":{"type":"agentMessage","id":"answer","text":"Live tool result received.\\n\\n%s"}}}\n' "$marker"
      printf '%s\n' '{"method":"turn/completed","params":{"threadId":"workbench-thread","turn":{"id":"workbench-turn","status":"completed"}}}'
      exit 0 ;;
  esac
done
`
