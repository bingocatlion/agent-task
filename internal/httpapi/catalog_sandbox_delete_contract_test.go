// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"net/http"
	"net/url"
	"testing"

	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

type catalogSandboxChangedBeforeDelete struct {
	*repo.CatalogRepo
	beforeDelete func(domain.SandboxProfile) error
}

func (s catalogSandboxChangedBeforeDelete) DeleteSandboxForSnapshot(ctx context.Context, snapshot assetstore.SandboxDeleteSnapshot) error {
	if err := s.beforeDelete(snapshot.Profile); err != nil {
		return err
	}
	return s.CatalogRepo.DeleteSandboxForSnapshot(ctx, snapshot)
}

func TestCatalogSandboxDeleteProtectsSelectedRevision(t *testing.T) {
	testCatalogSandboxDeleteProtectsSelectedRevision(t, cvAStore(t))
}

func testCatalogSandboxDeleteProtectsSelectedRevision(t *testing.T, selected *repo.Store) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-sandbox-delete")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")
	primary := cvAStore(t)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	owner := domain.User{ID: 8301, StaffID: 8301, LoginName: "sandbox-catalog-owner"}
	viewer := domain.User{ID: 8302, StaffID: 8302, LoginName: "sandbox-catalog-viewer"}
	must(selected.PutUser(owner))
	must(selected.PutUser(viewer))
	const projectID = "sandbox-delete-project"
	must(selected.PutProject(domain.Project{ID: projectID, Name: "Sandbox deletion", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}))
	profile := domain.SandboxProfile{
		ID: "sandbox-delete-selected", Name: "Selected profile", ProjectID: projectID, Driver: domain.SandboxDriverNative,
	}
	must(selected.PutSandbox(profile))
	shadow := profile
	shadow.Name = "Primary profile"
	must(primary.PutSandbox(shadow))
	referenced := profile
	referenced.ID = "sandbox-delete-referenced"
	must(selected.PutSandbox(referenced))
	must(selected.PutWorkflow(domain.WorkflowDefinition{
		ID: "sandbox-delete-loop", Name: "Referencing LOOP", ProjectID: projectID, SandboxProfileID: referenced.ID,
	}))
	changeRevision := true
	hookCalls := 0
	catalog := catalogSandboxChangedBeforeDelete{CatalogRepo: selected.CatalogRepo, beforeDelete: func(profile domain.SandboxProfile) error {
		hookCalls++
		if !changeRevision {
			return nil
		}
		profile.Name = "New selected revision"
		return selected.PutSandbox(profile)
	}}
	execution := engine.New(primary, runtime.NewManager(t.TempDir()))
	stores := ExecutionHTTPStorage{Accounts: selected.UsersRepo, Projects: selected.ProjectsRepo, Assets: selected.CatalogRepo,
		Sandboxes: catalog, Workflows: selected.CatalogRepo}
	router, background := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "",
		notification.New(primary), BackgroundOptions{ExecutionStorage: stores})
	t.Cleanup(background.Stop)
	remove := func(user domain.User, id string, want int) {
		t.Helper()
		rec := doJSONAsUser(t, router, user, http.MethodDelete, "/api/sandboxes?id="+url.QueryEscape(id), "")
		if rec.Code != want {
			t.Fatalf("delete %q returned %d, want %d: %s", id, rec.Code, want, rec.Body.String())
		}
	}
	remove(owner, "", http.StatusBadRequest)
	remove(viewer, profile.ID, http.StatusForbidden)
	remove(owner, referenced.ID, http.StatusConflict)
	if hookCalls != 0 {
		t.Fatal("the delete store was called before authorization and reference checks passed")
	}
	remove(owner, profile.ID, http.StatusConflict)
	if saved, ok := selected.Sandbox(profile.ID); !ok || saved.Name != "New selected revision" || hookCalls != 1 {
		t.Fatalf("the changed selected profile was not preserved: %+v", saved)
	}
	changeRevision = false
	remove(owner, profile.ID, http.StatusNoContent)
	remove(owner, profile.ID, http.StatusNotFound)
	if _, ok := selected.Sandbox(profile.ID); ok || hookCalls != 2 {
		t.Fatal("authorized retry did not remove just the unchanged selected revision")
	}
	if saved, ok := primary.Sandbox(profile.ID); !ok || saved.Name != shadow.Name {
		t.Fatalf("selected deletion modified the primary profile: %+v", saved)
	}
}
