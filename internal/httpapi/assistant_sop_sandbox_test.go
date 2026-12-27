package httpapi

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestSOPPreparationUsesSelectedResponsibleAccount(t *testing.T) {
	t.Setenv(assistantSponsorLoginEnv, "")
	h, owner := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	if err := selected.PutUser(domain.User{ID: owner.ID, LoginName: owner.LoginName}); err != nil {
		t.Fatal(err)
	}
	h.accountStore = selected.UsersRepo
	bin := filepath.Join(t.TempDir(), "codebuddy")
	fixture := `#!/bin/sh
test "$CODEBUDDY_API_KEY" = sop-fixture-selected-key || exit 2
printf '%s\n' '{"type":"result","result":"{\"sandboxProfileId\":\"selected-toolchain\",\"branch\":\"task-check-toolchain\"}"}'
`
	if err := os.WriteFile(bin, []byte(fixture), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_CODEBUDDY_BIN", bin)
	execution := domain.TelemetryContext{ProjectID: "workbench", ResponsibleUserID: owner.ID}
	defaults := domain.AssistantDefaults{Executor: "codebuddy", Model: "hy4std"}
	branch := engine.SOPWorkBranchRequest{Execution: execution, Executor: defaults}
	selection := engine.SOPSandboxSelection{Execution: execution, Executor: defaults}
	if got, err := h.generateSOPWorkBranch(t.Context(), branch); got != "" || !errors.Is(err, errSOPHelperCredentials) {
		t.Fatalf("branch preparation with missing selected credentials returned %q (%v)", got, err)
	}
	if got := h.selectSOPSandbox(t.Context(), selection); got != "" {
		t.Fatalf("sandbox preparation used the primary account and selected %q", got)
	}
	if _, err := selected.UpdateUserCredentials(owner.ID, repo.UserCredentialUpdate{CodeBuddyAPIKey: "sop-fixture-selected-key"}); err != nil {
		t.Fatal(err)
	}
	if got, err := h.generateSOPWorkBranch(t.Context(), branch); err != nil || got != "task-check-toolchain" {
		t.Fatalf("branch preparation using the selected account returned %q (%v)", got, err)
	}
	if got := h.selectSOPSandbox(t.Context(), selection); got != "selected-toolchain" {
		t.Fatalf("sandbox preparation selected %q, want selected-toolchain", got)
	}
}

func TestAutomaticSOPSandboxUsesEachProjectsToolchain(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const key = "selector-test-model-key"
	if _, err := store.UpdateUserCredentials(1, repo.UserCredentialUpdate{CodeBuddyAPIKey: key}); err != nil {
		t.Fatal(err)
	}
	projects := []struct{ id, name, toolchain, image string }{
		{"python-app", "Python Project", "Python 3.12 and uv", "python:3.12"},
		{"java-app", "Java Project", "JDK 21 and Maven", "eclipse-temurin:21"},
	}
	for _, project := range projects {
		if err := store.PutProject(domain.Project{ID: project.id, Key: project.id, Name: project.name, OwnerID: 1, Description: project.toolchain}); err != nil {
			t.Fatal(err)
		}
		if err := store.PutSandbox(domain.SandboxProfile{
			ID: project.id + "-box", Name: project.name, ProjectID: project.id, Driver: domain.SandboxDriverDocker,
			Toolchain: project.toolchain, Dockerfile: &domain.SandboxDockerfile{Content: "FROM " + project.image},
			Environment: map[string]string{"TEST_TOKEN": "environment-value-must-stay-private"},
		}); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "codebuddy")
	selector := `#!/bin/sh
for arg in "$@"; do input=$arg; done
if [ "$input" = -- ]; then input=$(cat); fi
case "$input" in
  *environment-value-must-stay-private*|*selector-test-model-key*|*'FROM '*) exit 2 ;;
  *python-app-box*java-app-box*|*java-app-box*python-app-box*) exit 3 ;;
  *python-app-box*'Python 3.12 and uv'*) id=python-app-box ;;
  *java-app-box*'JDK 21 and Maven'*) id=java-app-box ;;
  *) exit 4 ;;
esac
printf '{"type":"result","result":"{\\"sandboxProfileId\\":\\"%s\\"}"}\n' "$id"
`
	if err := os.WriteFile(bin, []byte(selector), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_CODEBUDDY_BIN", bin)
	e := engine.New(store, runtime.NewManager(filepath.Join(dir, "workspace")))
	e.ConfigureExecution("api-only", "test", 30*time.Second, false)
	api := New(store, e, tracker.NewService(), "", "")
	wf := requestJSON[domain.WorkflowDefinition](t, api, http.MethodPut, "/api/workflows", domain.WorkflowDefinition{
		ID: "shared-auto", Name: "共享验证流程", ProjectID: "platform", Shared: true, AutoSelectSandbox: true,
		Nodes: []domain.WorkflowNode{{ID: "check", Name: "Check", Type: "script", ScriptLanguage: "shell", Script: "true"}},
	}, http.StatusOK)
	if !wf.AutoSelectSandbox || wf.SandboxProfileID != "" {
		t.Fatalf("automatic workflow was saved with a fixed profile: %+v", wf)
	}
	for _, project := range projects {
		want := project.id + "-box"
		var run domain.Run
		if project.id == "python-app" {
			run = requestJSON[domain.Run](t, api, http.MethodPost, "/api/runs", map[string]string{
				"workflowId": wf.ID, "projectId": project.id, "input": "Validate toolchain. " + key,
			}, http.StatusCreated)
		} else {
			issue := domain.Issue{ID: "auto-sandbox-issue", ProjectID: project.id, Title: "Validate toolchain", Description: key, WorkflowID: wf.ID, AssigneeUserID: 1}
			if err := store.PutIssue(issue); err != nil {
				t.Fatal(err)
			}
			task := requestJSON[domain.Task](t, api, http.MethodPost, "/api/issues/"+issue.ID+"/dispatch", map[string]string{}, http.StatusCreated)
			run.ID = task.RunID
		}
		run = requestJSON[domain.Run](t, api, http.MethodGet, "/api/runs/"+run.ID, nil, http.StatusOK)
		if run.WorkflowSnapshot.SandboxProfileID != want || run.WorkflowSnapshot.SandboxSnapshot == nil || run.WorkflowSnapshot.SandboxSnapshot.Dockerfile == nil ||
			run.WorkflowSnapshot.SandboxSnapshot.Dockerfile.Content != "FROM "+project.image {
			t.Fatalf("project %s selected %q, want %q", project.id, run.WorkflowSnapshot.SandboxProfileID, want)
		}
		if len(run.Events) != 1 || run.Events[0].Type != domain.RunEventSandboxSelected || run.Events[0].Message != "Agent 选择沙箱 "+want {
			t.Fatalf("run detail events = %+v", run.Events)
		}
		stream, ok := store.RunStreamView(run.ID)
		if !ok {
			t.Fatal("run stream view missing")
		}
		events := publicLiveRun(stream).Events
		if len(events) != 1 || events[0] != run.Events[0] {
			t.Fatalf("run stream lost the sandbox selection: %+v", events)
		}
	}
}
