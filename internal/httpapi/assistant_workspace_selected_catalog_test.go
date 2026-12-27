// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
)

func TestConversationWorkspaceUsesSelectedCatalog(t *testing.T) {
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testConversationWorkspaceSelectedCatalog(t, selected)
}

func TestConversationWorkspaceUsesSelectedMySQL(t *testing.T) {
	testConversationWorkspaceSelectedCatalog(t, openSelectedMySQLFixture(t))
}

func TestConversationWorkspaceUsesSelectedPostgres(t *testing.T) {
	testConversationWorkspaceSelectedCatalog(t, openSelectedPostgresFixture(t))
}

func testConversationWorkspaceSelectedCatalog(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	h, owner := workbenchFixture(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	suffix := randomID()
	projectID, otherProject := "workspace-catalog-"+suffix, "foreign-catalog-"+suffix
	sandboxID, foreignSandboxID, oldSandboxID := "selected-"+suffix, "foreign-"+suffix, "primary-"+suffix
	nativeSandboxID, runnerID := "native-"+suffix, "runner-"+suffix
	legacyRepositoryID, selectedRepositoryID := "primary-repo-"+suffix, "selected-repo-"+suffix
	must(h.repo.PutProject(domain.Project{ID: projectID, Name: "Legacy project", OwnerID: owner.ID, DefaultRepositoryID: legacyRepositoryID}))
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Selected project", OwnerID: owner.ID, DefaultRepositoryID: selectedRepositoryID}))
	must(selected.PutProject(domain.Project{ID: otherProject, Name: "Foreign project", OwnerID: owner.ID}))
	must(h.repo.PutRepository(domain.Repository{ID: legacyRepositoryID, Name: "legacy-repository", ProjectID: projectID, CloneURL: "https://git.example.test/legacy.git"}))
	must(selected.PutRepository(domain.Repository{ID: selectedRepositoryID, Name: "selected-repository", ProjectID: projectID, CloneURL: "https://git.example.test/selected.git"}))
	must(selected.PutRepository(domain.Repository{ID: "foreign-repo-" + suffix, Name: "foreign-repository", ProjectID: otherProject, CloneURL: "https://git.example.test/foreign.git"}))
	profile := func(id, name, project, dockerfile string) domain.SandboxProfile {
		return domain.SandboxProfile{ID: id, Name: name, ProjectID: project, Driver: domain.SandboxDriverDocker,
			Dockerfile: &domain.SandboxDockerfile{Content: dockerfile}}
	}
	const selectedDockerfile = "FROM alpine:3.20\n"
	selectedProfile := profile(sandboxID, "Selected toolchain", projectID, selectedDockerfile)
	must(selected.PutSandbox(selectedProfile))
	must(h.repo.PutSandbox(profile(sandboxID, "Stale toolchain", projectID, "FROM alpine:3.19\n")))
	must(h.repo.PutSandbox(profile(oldSandboxID, "Primary only", projectID, "FROM alpine:3.18\n")))
	must(h.repo.PutSandbox(profile(foreignSandboxID, "Stale scope", projectID, "FROM alpine:3.18\n")))
	must(selected.PutSandbox(profile(foreignSandboxID, "Foreign toolchain", otherProject, "FROM alpine:3.18\n")))
	must(selected.PutSandbox(domain.SandboxProfile{ID: nativeSandboxID, Name: "Native toolchain", ProjectID: projectID, Driver: domain.SandboxDriverNative}))
	must(h.repo.PutRunner(domain.Runner{ID: runnerID, Name: "Legacy machine", OS: "darwin"}))
	must(selected.PutRunner(domain.Runner{ID: runnerID, Name: "Selected machine", OS: "darwin",
		RunnerVersion: domain.RunnerVersionConversationWorkspace, NativeSandboxAvailable: true}))
	stores := ExecutionHTTPStorage{Sandboxes: selected.CatalogRepo, Projects: selected.ProjectsRepo,
		Repositories: selected.CatalogRepo, Runs: selected.RunsRepo, Workspaces: selected.RunsRepo}
	stores.configure(h.deps)
	h.runnerStore = selected.RunnersRepo
	h.engine = engine.NewWithExecutionRuntime(h.repo, runtime.NewManager(t.TempDir()), selected.CatalogRepo, selected.CatalogRepo,
		engine.ExecutionConfiguration{Projects: selected.ProjectsRepo},
		engine.ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Admission: selected.RunsRepo, Workspaces: selected.RunsRepo,
			Artifacts: selected.RunsRepo, Timeline: selected.RunsRepo})
	h.runStateReader = h.engine
	const sessionID = "selected-workspace"
	must(h.repo.PutAssistantSession(owner.ID, domain.AssistantSession{ID: sessionID, ProjectID: projectID}))
	session := &AgentToolSession{Mode: AgentToolAssistant, ChatSessionID: sessionID, ChatOwnerID: owner.ID,
		ProjectID: projectID, UserID: owner.ID, User: owner, ExecutionRunnerID: runnerID}
	gateway := agentToolGateway{deps: h.deps}
	description := gateway.workspaceOpenDescriptorFor(session).Description
	if !strings.Contains(description, "Selected toolchain") || !strings.Contains(description, nativeSandboxID) || strings.Contains(description, "Stale toolchain") ||
		strings.Contains(description, oldSandboxID) || strings.Contains(description, foreignSandboxID) ||
		!strings.Contains(description, "selected-repository") || strings.Contains(description, "legacy-repository") ||
		strings.Contains(description, "foreign-repository") || !strings.Contains(description, `"projectDefault":true`) {
		t.Fatalf("workspace tool used an unexpected catalog: %s", description)
	}
	if label := gateway.executionMachineLabel(runnerID); !strings.Contains(label, "Selected machine") {
		t.Fatalf("workspace machine label used the wrong directory: %s", label)
	}
	session.ExecutionRunnerID = ""
	root := t.TempDir()
	prompt, hash, err := h.workspaceRepositoryPrompt(session, root, "", 0)
	if err != nil || hash == "" || !strings.Contains(prompt, "selected-repository") || strings.Contains(prompt, "legacy-repository") ||
		strings.Contains(prompt, "foreign-repository") || !strings.Contains(prompt, `"projectDefault":true`) {
		t.Fatalf("workspace prompt did not use the selected repository catalog: %q (%v)", prompt, err)
	}
	choose := func(t *testing.T, id string, want int) {
		t.Helper()
		input, err := json.Marshal(map[string]string{"sandboxProfileId": id})
		must(err)
		c, rec := workbenchContext(owner, http.MethodPut, "/api/assistant/sessions/"+sessionID+"/sandbox", bytes.NewBuffer(input))
		c.Params = gin.Params{{Key: "id", Value: sessionID}}
		h.sessionSandbox(c)
		if rec.Code != want {
			t.Fatalf("select %s returned HTTP %d %s, want %d", id, rec.Code, rec.Body, want)
		}
	}
	saveDraft := func(t *testing.T, id string, want int) {
		t.Helper()
		const draftID = "selected-workspace-draft"
		input, err := json.Marshal(map[string]string{"id": draftID, "projectId": projectID, "sandboxProfileId": id})
		must(err)
		c, rec := workbenchContext(owner, http.MethodPut, "/api/assistant/sessions/"+draftID, bytes.NewBuffer(input))
		c.Params = gin.Params{{Key: "id", Value: draftID}}
		h.session(c)
		if rec.Code != want {
			t.Fatalf("new draft with %s returned HTTP %d %s, want %d", id, rec.Code, rec.Body, want)
		}
	}
	for _, id := range []string{foreignSandboxID, oldSandboxID} {
		saveDraft(t, id, http.StatusBadRequest)
		choose(t, id, http.StatusBadRequest)
		bound, err := gateway.bindConversationWorkspace(t.Context(), session, workspaceOpenChoice{SandboxID: id})
		if err == nil || bound.Created || bound.Run.ID != "" {
			t.Fatalf("unauthorized workspace %s was opened: %+v (%v)", id, bound, err)
		}
	}
	saveDraft(t, sandboxID, http.StatusOK)
	choose(t, sandboxID, http.StatusOK)
	bound, err := gateway.bindConversationWorkspace(t.Context(), session, workspaceOpenChoice{SandboxID: sandboxID})
	if err != nil || !bound.Created || !bound.Run.IsWorkspace() {
		t.Fatalf("selected workspace was not created: %+v (%v)", bound, err)
	}
	assertSnapshot := func(run domain.Run) {
		t.Helper()
		snapshot := run.WorkflowSnapshot.SandboxSnapshot
		if snapshot == nil || snapshot.Dockerfile == nil || snapshot.Dockerfile.Content != selectedDockerfile ||
			snapshot.Profile.Name != "Selected toolchain" {
			t.Fatalf("run did not freeze the selected profile: %+v", snapshot)
		}
	}
	assertSnapshot(bound.Run)
	saved, found := selected.Run(bound.Run.ID)
	if !found || saved.ExecutionContext.ProjectID != projectID {
		t.Fatalf("workspace missing from the selected run catalog: %+v", saved)
	}
	assertSnapshot(saved)
	if _, exists := h.repo.Run(bound.Run.ID); exists {
		t.Fatal("workspace was also created in the primary run catalog")
	}
	selectedProfile.Dockerfile = &domain.SandboxDockerfile{Content: "FROM alpine:3.21\n"}
	must(selected.PutSandbox(selectedProfile))
	reopened, err := gateway.bindConversationWorkspace(t.Context(), session, workspaceOpenChoice{})
	if err != nil || !reopened.Reused || reopened.Run.ID != bound.Run.ID {
		t.Fatalf("reopening did not reuse the original workspace: %+v (%v)", reopened, err)
	}
	assertSnapshot(reopened.Run)
	conv, found := h.historyStorage().AssistantSession(owner.ID, sessionID)
	if !found || conv.WorkspaceRunID != bound.Run.ID || conv.SandboxProfileID != sandboxID {
		t.Fatalf("selection or workspace binding was lost: %+v", conv)
	}

	h.sandboxStore = unavailableWorkspaceSandboxCatalog{CatalogRepo: selected.CatalogRepo}
	choose(t, sandboxID, http.StatusServiceUnavailable)
}

type unavailableWorkspaceSandboxCatalog struct {
	*repo.CatalogRepo
}

func (unavailableWorkspaceSandboxCatalog) LookupWorkflowSandbox(context.Context, string) (domain.SandboxProfile, bool, error) {
	return domain.SandboxProfile{}, false, errors.New("test catalog unavailable")
}
