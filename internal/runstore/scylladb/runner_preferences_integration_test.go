// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
)

func TestScyllaExecutionRunnerPreferencesSurviveConcurrentAccountUpdates(t *testing.T) {
	_, _, _, writer, reader := testExecutionRunners(t)
	member := runnerAccount(t, writer, "runner-preferences-member")
	owner := runnerAccount(t, writer, "runner-preferences-owner")
	manager := runnerAccount(t, writer, "runner-preferences-manager")
	const projectID, otherProject = "runner-preferences-project", "runner-preferences-other"
	project := domain.Project{ID: projectID, OwnerID: manager, Members: []domain.ProjectMember{
		{UserID: member, Role: domain.ProjectRoleMember}, {UserID: owner, Role: domain.ProjectRoleMaintainer},
	}}
	if err := writer.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if err := writer.projects.PutProject(domain.Project{ID: otherProject, OwnerID: member}); err != nil {
		t.Fatal(err)
	}

	now := time.Now().UTC()
	expires := now.Add(time.Hour)
	personal := domain.Runner{ID: "runner-preferences-personal", OwnerUserID: member, Status: domain.RunnerStatusOnline,
		RunnerVersion: domain.RunnerVersionDefaultSelection, SessionTokenHash: strings.Repeat("a", 64), SessionExpiresAt: &expires,
		Runtimes: []domain.RunnerRuntime{{Provider: "codex", Status: domain.RuntimeStatusOnline}}}
	shared := personal
	shared.ID, shared.OwnerUserID, shared.SessionTokenHash = "runner-preferences-shared", owner, strings.Repeat("b", 64)
	for _, runner := range []domain.Runner{personal, shared} {
		if err := writer.RegisterRunner(runner, false); err != nil {
			t.Fatal(err)
		}
		if err := writer.SetRunnerSharedProjects(runner.ID, runner.OwnerUserID, []string{projectID}); err != nil {
			t.Fatal(err)
		}
	}

	mutations := []func() error{
		func() error { return writer.SelectRunnerPreference(member, "", personal.ID, "", now) },
		func() error { return reader.SelectRunnerPreference(member, projectID, shared.ID, "", now) },
		func() error {
			return writer.SelectRunnerPreference(member, otherProject, "", domain.RunnerSelectionModeAuto, now)
		},
		func() error {
			_, err := reader.accounts.RefreshIdentity(domain.User{ID: member, LoginName: "runner-preferences-member", ChineseName: "Updated name"})
			return err
		},
	}
	start, done := make(chan struct{}), make(chan error, len(mutations))
	for _, mutate := range mutations {
		go func() {
			<-start
			done <- mutate()
		}()
	}
	close(start)
	for range mutations {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	user, found, err := reader.accounts.Identity(member)
	if err != nil || !found || user.ChineseName != "Updated name" {
		t.Fatalf("concurrent Runner preferences changed the user identity: %+v, %v", user, err)
	}
	selection := reader.ResolveRunnerDefaults(member, projectID)
	if selection.Runner.ID != shared.ID || selection.ProjectRunnerID != shared.ID || selection.PersonalRunnerID != personal.ID {
		t.Fatalf("concurrent updates lost default selections: %+v", selection)
	}
	if mode := reader.ResolveRunnerDefaults(member, otherProject); mode.Runner.ID != "" || mode.ProjectRunnerMode != domain.RunnerSelectionModeAuto {
		t.Fatalf("concurrent updates lost automatic assignment: %+v", mode)
	}
	if private := reader.ResolveRunnerDefaults(owner, projectID); private.Runner.ID != "" || private.ProjectRunnerID != "" {
		t.Fatalf("another account received the member's preference: %+v", private)
	}

	project, _ = reader.projects.Project(projectID)
	for i := range project.Members {
		if project.Members[i].UserID == owner {
			project.Members[i].Role = domain.ProjectRoleViewer
		}
	}
	if err := reader.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if fallback := writer.ResolveRunnerDefaults(member, projectID); fallback.Runner.ID != personal.ID || fallback.ProjectRunnerID != "" {
		t.Fatalf("demoted owner still determines the project default: %+v", fallback)
	}
	if err := writer.SelectRunnerPreference(member, projectID, shared.ID, "", now); !errors.Is(err, runnerstore.ErrProjectDenied) {
		t.Fatalf("selected a Runner whose owner lost write access: %v", err)
	}
	if err := reader.SetRunnerSharedProjects(personal.ID, member, nil); err != nil {
		t.Fatal(err)
	}
	if revoked := writer.ResolveRunnerDefaults(member, projectID); revoked.Runner.ID != "" || revoked.PersonalRunnerID != personal.ID {
		t.Fatalf("unshared personal Runner still effective in the project: %+v", revoked)
	}
	if err := writer.SelectRunnerPreference(member, "", "", "", now); err != nil {
		t.Fatal(err)
	}
	if cleared := reader.ResolveRunnerDefaults(member, ""); cleared.Runner.ID != "" || cleared.PersonalRunnerID != "" {
		t.Fatalf("cleared personal preference is still effective: %+v", cleared)
	}
}

func TestScyllaExecutionRunnerPreferencesSurviveIdentityRefresh(t *testing.T) {
	_, _, _, writer, reader := testExecutionRunners(t)
	owner := runnerAccount(t, writer, "runner-preferences-refresh")
	now := time.Now().UTC()
	expires := now.Add(time.Hour)
	const runnerID = "runner-preferences-refresh-machine"
	runner := domain.Runner{ID: runnerID, OwnerUserID: owner, Status: domain.RunnerStatusOnline,
		RunnerVersion: domain.RunnerVersionDefaultSelection, SessionTokenHash: strings.Repeat("c", 64),
		SessionExpiresAt: &expires, Runtimes: []domain.RunnerRuntime{{Provider: "codex", Status: domain.RuntimeStatusOnline}}}
	if err := writer.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	if err := writer.SelectRunnerPreference(owner, "", runnerID, "", now); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.accounts.RefreshIdentity(domain.User{
		ID: owner, LoginName: "runner-preferences-refresh", ChineseName: "刷新后的名称", DeptName: "研发部",
	}); err != nil {
		t.Fatal(err)
	}
	defaults := reader.ResolveRunnerDefaults(owner, "")
	if defaults.Runner.ID != runnerID || defaults.PersonalRunnerID != runnerID {
		t.Fatalf("identity refresh discarded the personal Runner preference: %+v", defaults)
	}
	user, found, err := reader.accounts.Identity(owner)
	if err != nil || !found || user.ChineseName != "刷新后的名称" || user.DeptName != "研发部" {
		t.Fatalf("identity refresh lost profile fields: %+v found=%t err=%v", user, found, err)
	}
}
