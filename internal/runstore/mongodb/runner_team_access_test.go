// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoRunnerTeamSharingAndDefaults(t *testing.T) {
	ctx, runners, db := newMongoRunnerTaskFixture(t, nil)
	projects, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	const first = "runner-share-first"
	const second = "runner-share-second"
	const owner = int64(11)
	const member = int64(22)
	const viewer = int64(33)
	now := time.Now().UTC()
	mustPutMongoProject(t, projects, domain.Project{
		ID: first, Name: "First", OwnerID: 99,
		Members: []domain.ProjectMember{{UserID: owner, Role: domain.ProjectRoleMaintainer},
			{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	})
	mustPutMongoProject(t, projects, domain.Project{ID: second, Name: "Second", OwnerID: owner})
	runner := registerMongoTeamRunner(t, runners, "team-shared-runner", owner, domain.RunnerVersionConversationCLI)
	personal := registerMongoTeamRunner(t, runners, "team-member-personal", member, domain.RunnerVersionConversationCLI)
	if err := runners.SetRunnerSharedProjects(runner.ID, member, []string{first}); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("project member could edit a peer's Runner grants: %v", err)
	}
	if err := runners.SetRunnerSharedProjects(runner.ID, owner, []string{first, "missing-project"}); !errors.Is(err, runnerstore.ErrProjectDenied) {
		t.Fatalf("share accepted an unauthorized target: %v", err)
	}
	if saved, ok := runners.Runner(runner.ID); !ok || len(saved.SharedProjectIDs) != 0 {
		t.Fatal("rejected share partially persisted")
	}
	input := []string{" " + second, first + " ", first}
	if err := runners.SetRunnerSharedProjects(runner.ID, owner, input); err != nil {
		t.Fatal(err)
	}
	stored, ok := runners.Runner(runner.ID)
	if !ok || !slices.Equal(stored.SharedProjectIDs, []string{first, second}) || input[0] == second {
		t.Fatal("Runner grants were not canonicalized without changing the caller's input")
	}
	if !runners.CanUseRunner(stored, first, member) || runners.CanUseRunner(stored, first, viewer) ||
		runners.CanUseRunner(stored, second, member) || runners.CanUseRunner(stored, "", member) ||
		!runners.CanUseConversationRunner(personal, first, member) || runners.CanUseRunner(personal, first, member) {
		t.Fatal("project grants and personal conversation permissions do not match the current memberships")
	}
	if rows := runners.RunnersForUser(member, first); len(rows) != 2 || !slices.ContainsFunc(rows, func(row runnerstore.RunnerProjectView) bool {
		return row.ID == stored.ID && row.CanUseInProject && row.CanUseInConversation
	}) || len(runners.RunnersForUser(viewer, first)) != 0 {
		t.Fatal("project-scoped Runner visibility did not enforce writable membership")
	}
	if err := runners.SelectRunnerPreference(member, "", runner.ID, "", now); !errors.Is(err, runnerstore.ErrPersonalSelection) {
		t.Fatalf("foreign personal selection returned %v", err)
	}
	if err := runners.SelectRunnerPreference(viewer, first, runner.ID, "", now); !errors.Is(err, runnerstore.ErrProjectDenied) {
		t.Fatalf("viewer project selection returned %v", err)
	}
	selectRunner := func(user int64, projectID, runnerID, mode string) {
		t.Helper()
		if err := runners.SelectRunnerPreference(user, projectID, runnerID, mode, now); err != nil {
			t.Fatal(err)
		}
	}
	selectRunner(member, "", personal.ID, "")
	selectRunner(owner, "", runner.ID, "")
	selectRunner(member, first, runner.ID, "")
	selectRunner(owner, second, runner.ID, "")
	if defaults := runners.ResolveRunnerDefaults(member, first); defaults.Runner.ID != runner.ID ||
		defaults.ProjectRunnerID != runner.ID || defaults.PersonalRunnerID != personal.ID {
		t.Fatal("project selection did not take precedence over the saved personal Runner")
	}
	if defaults := runners.ResolveRunnerDefaults(member, second); defaults.Runner.ID != "" || defaults.PersonalRunnerID != personal.ID {
		t.Fatal("project selection or effective personal fallback leaked to another project")
	}
	for _, mode := range []string{domain.RunnerSelectionModeAuto, domain.RunnerSelectionModePlatform} {
		selectRunner(member, first, "", mode)
		for _, defaults := range []runnerstore.RunnerDefaults{runners.ResolveRunnerDefaults(member, first), runners.ResolveConversationRunnerDefaults(member, first)} {
			if defaults.Runner.ID != "" || defaults.PersonalRunnerID != personal.ID || defaults.ProjectRunnerMode != mode {
				t.Fatalf("selection mode %q failed to suppress personal fallback", mode)
			}
		}
	}
	selectRunner(member, first, runner.ID, "")
	project, ok := projects.Project(first)
	if !ok {
		t.Fatal("missing project before owner demotion")
	}
	project.Members[0].Role = domain.ProjectRoleViewer
	mustPutMongoProject(t, projects, project)
	if runners.CanUseRunner(stored, first, member) || runners.ProjectDefaultRunner(member, first).ID != "" ||
		runners.ResolveRunnerDefaults(member, first).Runner.ID != "" {
		t.Fatal("demoted Runner owner left a usable stored project grant")
	}
	if got := runners.ResolveConversationRunnerDefaults(member, first).Runner.ID; got != personal.ID {
		t.Fatalf("conversation fallback from the stale grant = %q, want own Runner %q", got, personal.ID)
	}
	if err := runners.SelectRunnerPreference(member, first, runner.ID, "", now); !errors.Is(err, runnerstore.ErrProjectDenied) {
		t.Fatalf("selection using demoted owner's grant returned %v", err)
	}
	if err := runners.SetRunnerSharedProjects(runner.ID, owner, []string{second}); err != nil {
		t.Fatal(err)
	}
	prefs := db.Collection(runnerPreferences)
	requireCount(t, ctx, prefs, idFilter(runnerPreferenceID{UserID: member, ProjectID: first}), 0)
	requireCount(t, ctx, prefs, bson.D{{Key: "runner_id", Value: runner.ID}}, 2)
	if err := projects.SetProjectArchived(second, &now, owner); err != nil {
		t.Fatal(err)
	}
	if runners.CanUseRunner(stored, second, owner) || runners.ProjectDefaultRunner(owner, second).ID != "" {
		t.Fatal("archived project still accepts its stored Runner grant")
	}
	if err := runners.DeregisterRunner(runner.ID, now); err != nil {
		t.Fatal(err)
	}
	requireCount(t, ctx, prefs, bson.D{{Key: "runner_id", Value: runner.ID}}, 0)
	if _, ok := runners.RunnerSessionByHash(runner.SessionTokenHash); ok || runners.ResolveRunnerDefaults(owner, "").Runner.ID != "" ||
		runners.CanUseRunner(stored, "", owner) || runners.DefaultRunner(member) != personal.ID {
		t.Fatal("deregistration failed to revoke its own defaults or affected an unrelated Runner")
	}
}

func TestMongoRunnerTeamConcurrentUnshareAndSelection(t *testing.T) {
	ctx, runners, db := newMongoRunnerTaskFixture(t, nil)
	projects, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	const projectID = "runner-share-race"
	const owner = int64(11)
	const member = int64(22)
	mustPutMongoProject(t, projects, domain.Project{
		ID: projectID, OwnerID: owner, Members: []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}},
	})
	runner := registerMongoTeamRunner(t, runners, "runner-share-race-target", owner, domain.RunnerVersionDefaultSelection)
	for range 6 {
		if err := runners.SetRunnerSharedProjects(runner.ID, owner, []string{projectID}); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		selected, revoked := make(chan error, 1), make(chan error, 1)
		go func() {
			<-start
			selected <- runners.SelectRunnerPreference(member, projectID, runner.ID, "", time.Now())
		}()
		go func() {
			<-start
			revoked <- runners.SetRunnerSharedProjects(runner.ID, owner, nil)
		}()
		close(start)
		if err := <-selected; err != nil && !errors.Is(err, runnerstore.ErrProjectDenied) {
			t.Fatalf("selection race returned %v", err)
		}
		if err := <-revoked; err != nil {
			t.Fatal(err)
		}
		requireCount(t, ctx, db.Collection(runnerPreferences), idFilter(runnerPreferenceID{UserID: member, ProjectID: projectID}), 0)
		if runners.CanUseRunner(runner, projectID, member) || runners.ProjectDefaultRunner(member, projectID).ID != "" {
			t.Fatal("selection survived a committed grant revocation")
		}
	}
}

func TestMongoRunnerTeamDesktopGrantAndLegacyPreference(t *testing.T) {
	ctx, runners, db := newMongoRunnerTaskFixture(t, nil)
	projects, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	const projectID = "desktop-runner-project"
	const owner = int64(55)
	const service = int64(56)
	mustPutMongoProject(t, projects, domain.Project{
		ID: projectID, OwnerID: owner, Members: []domain.ProjectMember{{UserID: service, Role: domain.ProjectRoleViewer}},
	})
	serviceRunner := registerMongoTeamRunner(t, runners, "desktop-runner-service", service, domain.RunnerVersionDefaultSelection)
	wrong := registerMongoTeamRunner(t, runners, "desktop-runner-other", owner, domain.RunnerVersionDefaultSelection)
	if err := runners.GrantDesktopRunner(projectID, wrong.ID, owner, service); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("desktop grant to another account returned %v", err)
	}
	if runners.ProjectWritableBy(projectID, service) {
		t.Fatal("rejected desktop grant changed the service identity's member role")
	}
	if err := runners.GrantDesktopRunner(projectID, serviceRunner.ID, owner, service); err != nil {
		t.Fatal(err)
	}
	if !runners.ProjectWritableBy(projectID, service) || !runners.CanUseRunner(serviceRunner, projectID, service) ||
		!runners.CanUseRunner(serviceRunner, projectID, owner) {
		t.Fatal("desktop binding did not grant membership and sharing together")
	}
	if err := runners.GrantDesktopRunner(projectID, serviceRunner.ID, owner, service); err != nil {
		t.Fatal("repeat desktop grant:", err)
	}
	legacy := registerMongoTeamRunner(t, runners, "legacy-ownerless-pool", 0, domain.RunnerVersionDefaultSelection)
	if err := runners.SetDefaultRunner(owner, legacy.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	if runners.DefaultRunner(owner) != legacy.ID || runners.ResolveRunnerDefaults(owner, "").Runner.ID != legacy.ID ||
		runners.ResolveConversationRunnerDefaults(owner, "").Runner.ID != "" {
		t.Fatal("legacy personal LOOP fallback changed its ownerless pool semantics")
	}
	if err := runners.MarkRunnerOffline(wrong.ID, time.Now()); err != nil {
		t.Fatal(err)
	}
	mustMongoProjectError(t, runners.SelectRunnerPreference(owner, "", wrong.ID, "", time.Now()), apperr.Conflict)
	if runners.DefaultRunner(owner) != legacy.ID {
		t.Fatal("failed interactive selection overwrote a previously saved preference")
	}
}

func registerMongoTeamRunner(t *testing.T, store *RunnersRepo, id string, owner int64, version string) domain.Runner {
	t.Helper()
	runner := domain.Runner{
		ID: id, Status: domain.RunnerStatusOnline, OwnerUserID: owner, RunnerVersion: version,
		SessionTokenHash: mongoRunnerSessionHash("fixture-team-session-" + id),
	}
	if err := store.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	return runner
}
