// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"
)

func TestMongoProjectMembershipProjectionAndArchive(t *testing.T) {
	store := newMongoProjectFixture(t)
	const projectID = "execution-private-project"
	const openID = "execution-legacy-open-project"
	const otherID = "execution-other-project"
	members := []domain.ProjectMember{
		{UserID: 22, Role: domain.ProjectRoleMaintainer},
		{UserID: 23, Role: domain.ProjectRoleMember},
		{UserID: 24, Role: domain.ProjectRoleViewer},
	}
	mustPutMongoProject(t, store, domain.Project{
		ID: projectID, Key: "PRIVATE", Name: "Execution project", Description: "private fixture settings", Color: "#00843b",
		OwnerID: 21, Members: members, WorkflowID: "workflow-fixture",
		TAPDWorkspaceID: "tracker-fixture", GitToken: "fixture-project-git-secret", CodeBuddyAPIKey: "fixture-project-provider-secret",
	})
	mustPutMongoProject(t, store, domain.Project{ID: openID, Name: "Legacy open project"})
	mustPutMongoProject(t, store, domain.Project{ID: otherID, Name: "Other project", OwnerID: 90})
	repositories := &RepositoriesRepo{db: store.(*ProjectsRepo).db}
	const repoID = "repo-fixture"
	if _, err := repositories.SaveRepository(t.Context(), domain.Repository{ID: repoID, Name: "Fixture repository",
		ProjectID: projectID, CloneURL: "https://git.example.invalid/fixture.git"}, domain.Repository{}, repositorystore.Actor{UserID: 21}); err != nil {
		t.Fatal(err)
	}
	project, _ := store.Project(projectID)
	project.DefaultRepositoryID = repoID
	mustPutMongoProject(t, store, project)
	base, ok := store.Project(projectID)
	if !ok || base.Key != "PRIVATE" || base.Name != "Execution project" || base.WorkflowID != "workflow-fixture" ||
		base.DefaultRepositoryID != "repo-fixture" || base.TAPDWorkspaceID != "tracker-fixture" || base.CreatedAt.IsZero() ||
		base.MembersVersion != projectstore.MembersVersion(21, members) || base.GitToken != "" || base.CodeBuddyAPIKey != "" {
		t.Fatal("project settings, computed roster version, or legacy credential removal did not persist")
	}
	boarding, ok := store.Project(openID)
	if !ok || boarding.Members == nil || len(boarding.Members) != 0 {
		t.Fatal("full lookup must distinguish an explicit empty roster")
	}
	projected, found, err := store.ProjectMembership(projectID)
	expected := domain.Project{ID: projectID, OwnerID: 21, Members: members}
	if err != nil || !found || !reflect.DeepEqual(projected, expected) {
		t.Fatalf("membership lookup did not return exactly ID, owner and roles: found=%v error=%v", found, err)
	}
	batch, err := store.ProjectMemberships([]string{projectID, projectID, openID, missingMongoProjectID})
	if err != nil || len(batch) != 2 || !reflect.DeepEqual(batch[projectID], expected) ||
		batch[openID].ID != openID || batch[openID].OwnerID != 0 || len(batch[openID].Members) != 0 {
		t.Fatalf("membership batch failed to deduplicate IDs, skip missing records, or include the open project: %v", err)
	}
	if _, found, err := store.ProjectMembership(missingMongoProjectID); err != nil || found {
		t.Fatalf("missing membership lookup: found=%v error=%v", found, err)
	}
	for _, tc := range []struct {
		userID int64
		read   bool
		write  bool
	}{{21, true, true}, {22, true, true}, {23, true, true}, {24, true, false}, {25, false, false}, {0, false, false}} {
		if projected.HasMember(tc.userID) != tc.read || projected.HasWritableMember(tc.userID) != tc.write {
			t.Errorf("project permissions for user %d did not match their membership role", tc.userID)
		}
		want := map[string]bool{openID: true}
		if tc.read {
			want[projectID] = true
		}
		if set, err := store.ReadableProjectIDs(tc.userID); err != nil || !maps.Equal(set, want) {
			t.Errorf("readable projects for user %d = %v, want %v: %v", tc.userID, set, want, err)
		}
	}

	unchanged := base
	unchanged.Members = slices.Clone(base.Members)
	slices.Reverse(unchanged.Members)
	mustPutMongoProject(t, store, unchanged)
	if reordered, ok := store.Project(projectID); !ok || reordered.MembersVersion != base.MembersVersion {
		t.Fatal("member ordering changed a logically identical roster version")
	}
	mustPutMongoProject(t, store, domain.Project{ID: projectID, Name: "Edited settings"})
	edited, ok := store.Project(projectID)
	if !ok || edited.Name != "Edited settings" || edited.OwnerID != base.OwnerID || !edited.CreatedAt.Equal(base.CreatedAt) ||
		edited.MembersVersion != base.MembersVersion || !slices.Equal(edited.Members, base.Members) {
		t.Fatal("metadata update with an omitted roster changed the owner, creation time, or members")
	}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := store.SetProjectArchived(projectID, &now, 21); err != nil {
		t.Fatal(err)
	}
	mustPutMongoProject(t, store, domain.Project{ID: projectID, Name: "Settings changed after archive"})
	archived, ok := store.Project(projectID)
	if !ok || archived.ArchivedAt == nil || !archived.ArchivedAt.Equal(now) || archived.ArchivedBy != 21 ||
		archived.MembersVersion != base.MembersVersion || archived.Name != "Settings changed after archive" {
		t.Fatal("archive did not preserve the project history and roster version")
	}
	if listed := store.Projects(); len(listed) != 2 || slices.ContainsFunc(listed, func(project domain.Project) bool {
		return project.ID == projectID
	}) {
		t.Fatal("archived project appeared in the active project list")
	}
	if ids, err := store.ReadableProjectIDs(24); err != nil || !maps.Equal(ids, map[string]bool{openID: true}) {
		t.Fatalf("archived project appeared in readable projects: %v error=%v", ids, err)
	}
	if archiveScope, found, err := store.ProjectMembership(projectID); err != nil || !found || !reflect.DeepEqual(archiveScope, expected) {
		t.Fatal("archive discarded the authorization boundary on retained project data")
	}
	if err := store.SetProjectArchived(projectID, nil, 0); err != nil {
		t.Fatal(err)
	}
	restored, ok := store.Project(projectID)
	if !ok || restored.ArchivedAt != nil || restored.ArchivedBy != 0 || restored.MembersVersion != base.MembersVersion {
		t.Fatal("restore changed the roster or failed to restore the project")
	}
	if ids, err := store.ReadableProjectIDs(24); err != nil || !maps.Equal(ids, map[string]bool{openID: true, projectID: true}) {
		t.Fatalf("restore did not return the project to the viewer's list: %v error=%v", ids, err)
	}
	restored.Members = []domain.ProjectMember{}
	mustPutMongoProject(t, store, restored)
	if cleared, ok := store.Project(projectID); !ok || cleared.Members == nil || len(cleared.Members) != 0 ||
		cleared.OwnerID != 21 || cleared.MembersVersion == base.MembersVersion {
		t.Fatal("versioned empty roster failed to remove members while retaining the owner")
	}
}

func TestMongoProjectConcurrentRosterReplacement(t *testing.T) {
	store := newMongoProjectFixture(t)
	for i := range 8 {
		id := fmt.Sprintf("execution-roster-race-%d", i)
		mustPutMongoProject(t, store, domain.Project{
			ID: id, Name: "Project", OwnerID: 10, Members: []domain.ProjectMember{{UserID: 20, Role: domain.ProjectRoleMaintainer}},
		})
		base, ok := store.Project(id)
		if !ok || base.MembersVersion == "" {
			t.Fatalf("missing initial roster for %s", id)
		}
		type outcome struct {
			write domain.Project
			err   error
		}
		start := make(chan struct{})
		results := make(chan outcome, 2)
		for _, userID := range []int64{30, 40} {
			draft := base
			draft.OwnerID = userID
			draft.Description = fmt.Sprintf("owner %d", userID)
			draft.Members = []domain.ProjectMember{{UserID: userID + 1, Role: domain.ProjectRoleViewer}}
			go func() {
				<-start
				results <- outcome{write: draft, err: store.PutProject(draft)}
			}()
		}
		close(start)
		var winner domain.Project
		var successes, conflicts int
		for range 2 {
			reply := <-results
			if reply.err == nil {
				winner = reply.write
				successes++
				continue
			}
			mustMongoProjectError(t, reply.err, apperr.Conflict)
			conflicts++
		}
		stored, ok := store.Project(id)
		if successes != 1 || conflicts != 1 || !ok || stored.OwnerID != winner.OwnerID || stored.Description != winner.Description ||
			!slices.Equal(stored.Members, winner.Members) || stored.MembersVersion == base.MembersVersion ||
			stored.MembersVersion != projectstore.MembersVersion(winner.OwnerID, winner.Members) {
			t.Fatalf("%s did not retain exactly one complete write: successes=%d conflicts=%d", id, successes, conflicts)
		}
	}
}

func TestMongoProjectJoinRequestApprovalAndWithdrawal(t *testing.T) {
	store := newMongoProjectFixture(t)
	const projectID = "execution-join-project"
	const otherID = "execution-other-join-project"
	const owner = int64(10)
	const maintainer = int64(20)
	const viewer = int64(30)
	const applicant = int64(40)
	mustPutMongoProject(t, store, domain.Project{
		ID: projectID, Name: "Join project", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: maintainer, Role: domain.ProjectRoleMaintainer}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	})
	mustPutMongoProject(t, store, domain.Project{ID: otherID, Name: "Other join project", OwnerID: owner})
	stale, ok := store.Project(projectID)
	if !ok {
		t.Fatal("join project was not created")
	}
	create := func(id string, user int64) domain.ProjectJoinRequest {
		t.Helper()
		request, err := store.CreateProjectJoinRequest(id, user, domain.ProjectRoleViewer, "fixture reason")
		if err != nil || request.ID <= 0 || request.ProjectID != id || request.UserID != user ||
			request.Role != domain.ProjectRoleViewer || request.Status != domain.JoinRequestPending || request.Reason != "fixture reason" {
			t.Fatalf("create pending join request: %v", err)
		}
		return request
	}
	request := create(projectID, applicant)
	other := create(otherID, applicant)
	if request.ID == other.ID {
		t.Fatal("join request IDs collide across project scopes")
	}
	_, err := store.CreateProjectJoinRequest(projectID, applicant, domain.ProjectRoleMember, "duplicate")
	mustMongoProjectError(t, err, apperr.Conflict)
	conflict, _ := apperr.As(err)
	if conflict.Fields["requestId"] != request.ID {
		t.Fatal("duplicate application did not identify the existing pending request")
	}
	filtered, err := store.ProjectJoinRequests([]string{projectID}, applicant, domain.JoinRequestPending)
	if err != nil || len(filtered) != 1 || filtered[0].ID != request.ID {
		t.Fatalf("filtered requests did not stay within project/applicant/status scope: rows=%d error=%v", len(filtered), err)
	}
	_, err = store.ReviewProjectJoinRequest(request.ID, viewer, false, true, domain.ProjectRoleMember)
	mustMongoProjectError(t, err, apperr.Forbidden)
	_, err = store.ReviewProjectJoinRequest(request.ID, maintainer, false, true, domain.ProjectRoleMaintainer)
	mustMongoProjectError(t, err, apperr.Forbidden)
	_, err = store.WithdrawProjectJoinRequest(request.ID, maintainer)
	mustMongoProjectError(t, err, apperr.NotFound)
	if pending, ok := store.ProjectJoinRequest(request.ID); !ok || pending.Status != domain.JoinRequestPending || pending.ReviewerID != 0 {
		t.Fatal("an unauthorized request changed the pending application")
	}
	if current, ok := store.Project(projectID); !ok || current.MembersVersion != stale.MembersVersion || current.HasMember(applicant) {
		t.Fatal("an unauthorized request changed the project roster")
	}
	approved, err := store.ReviewProjectJoinRequest(request.ID, maintainer, false, true, domain.ProjectRoleMember)
	if err != nil || approved.Status != domain.JoinRequestApproved || approved.ReviewerID != maintainer || approved.ReviewedAt == nil ||
		approved.Role != domain.ProjectRoleMember {
		t.Fatalf("maintainer approval did not produce the intended receipt: %v", err)
	}
	if saved, ok := store.ProjectJoinRequest(request.ID); !ok || saved.Status != approved.Status || saved.ReviewerID != approved.ReviewerID ||
		saved.ReviewedAt == nil || !saved.ReviewedAt.Equal(*approved.ReviewedAt) {
		t.Fatal("approval receipt was not persisted")
	}
	if current, ok := store.Project(projectID); !ok || current.MembersVersion == stale.MembersVersion ||
		domain.ProjectMemberRole(current, applicant) != domain.ProjectRoleMember {
		t.Fatal("approval did not add the granted role and advance the roster version")
	}
	mustMongoProjectError(t, store.PutProject(stale), apperr.Conflict)
	_, err = store.WithdrawProjectJoinRequest(request.ID, applicant)
	mustMongoProjectError(t, err, apperr.Conflict)
	if receipt, ok := store.ProjectJoinRequest(other.ID); !ok || receipt.Status != domain.JoinRequestPending {
		t.Fatal("review modified a different project's pending request")
	}

	const racingApplicant = int64(50)
	racing := create(projectID, racingApplicant)
	before, ok := store.Project(projectID)
	if !ok {
		t.Fatal("missing project before approval/withdrawal race")
	}
	type settlement struct {
		request domain.ProjectJoinRequest
		err     error
	}
	start := make(chan struct{})
	results := make(chan settlement, 2)
	go func() {
		<-start
		request, err := store.ReviewProjectJoinRequest(racing.ID, owner, false, true, domain.ProjectRoleViewer)
		results <- settlement{request, err}
	}()
	go func() {
		<-start
		request, err := store.WithdrawProjectJoinRequest(racing.ID, racingApplicant)
		results <- settlement{request, err}
	}()
	close(start)
	var winner domain.ProjectJoinRequest
	var commits int
	for range 2 {
		result := <-results
		if result.err == nil {
			winner = result.request
			commits++
		} else {
			mustMongoProjectError(t, result.err, apperr.Conflict)
		}
	}
	settled, receiptFound := store.ProjectJoinRequest(racing.ID)
	current, projectFound := store.Project(projectID)
	if commits != 1 || !receiptFound || !projectFound || winner.ID != racing.ID || settled.Status != winner.Status {
		t.Fatalf("concurrent approval and withdrawal produced inconsistent commits: commits=%d status=%q", commits, settled.Status)
	}
	switch settled.Status {
	case domain.JoinRequestApproved:
		if domain.ProjectMemberRole(current, racingApplicant) != domain.ProjectRoleViewer || current.MembersVersion == before.MembersVersion {
			t.Fatal("winning approval detached from the project membership change")
		}
	case domain.JoinRequestWithdrawn:
		if current.HasMember(racingApplicant) || current.MembersVersion != before.MembersVersion {
			t.Fatal("winning withdrawal left an unauthorized roster change")
		}
	default:
		t.Fatalf("unexpected final join request status %q", settled.Status)
	}

	const archivedApplicant = int64(60)
	archivedRequest := create(projectID, archivedApplicant)
	archivedAt := time.Now().UTC()
	if err := store.SetProjectArchived(projectID, &archivedAt, owner); err != nil {
		t.Fatal(err)
	}
	_, err = store.CreateProjectJoinRequest(projectID, 70, domain.ProjectRoleViewer, "archived")
	mustMongoProjectError(t, err, apperr.NotFound)
	_, err = store.ReviewProjectJoinRequest(archivedRequest.ID, owner, false, true, domain.ProjectRoleViewer)
	mustMongoProjectError(t, err, apperr.NotFound)
	withdrawn, err := store.WithdrawProjectJoinRequest(archivedRequest.ID, archivedApplicant)
	if err != nil || withdrawn.Status != domain.JoinRequestWithdrawn {
		t.Fatalf("applicant could not withdraw the pending archived-project request: %v", err)
	}
}

func TestMongoProjectV6CatalogPreservesV5RunnerRegistry(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	migrations, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const priorVersion = 5
	if err := installMigrations(ctx, db, migrations[:priorVersion]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, migrations[:priorVersion])
	if err != nil || len(before) != priorVersion {
		t.Fatalf("read v5 migration history: versions=%d error=%v", len(before), err)
	}
	const id = "runner-before-project-migration"
	hash := mongoRunnerSessionHash("fixture-v5-runner-session")
	legacy := &RunnersRepo{db: db}
	if err := legacy.RegisterRunner(domain.Runner{ID: id, OwnerUserID: 39, SessionTokenHash: hash}, false); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenProjectsRepo(ctx, db); err == nil {
		t.Fatal("project store opened a catalog before its v6 migration")
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	after, err := readHistory(ctx, db, migrations)
	if err != nil || len(after) != schemaVersion || !slices.Equal(before, after[:priorVersion]) || after[priorVersion].Version != 6 {
		t.Fatalf("v6 migration did not preserve prior audit records: versions=%d error=%v", len(after), err)
	}
	runners, err := OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if retained, ok := runners.RunnerSessionByHash(hash); !ok || retained.ID != id || retained.OwnerUserID != 39 {
		t.Fatal("v6 upgrade did not retain the existing Runner registration")
	}
	projects, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	mustPutMongoProject(t, projects, domain.Project{ID: "v6-project", Name: "Project after upgrade", OwnerID: 39})
	if project, ok := projects.Project("v6-project"); !ok || project.OwnerID != 39 {
		t.Fatal("upgraded catalog did not persist a project")
	}
}

const missingMongoProjectID = "missing-execution-project"

func newMongoProjectFixture(t *testing.T) projectstore.Store {
	t.Helper()
	ctx, db := testDatabase(t, nil)
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	store, err := OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

func mustPutMongoProject(t *testing.T, store projectstore.Store, p domain.Project) {
	t.Helper()
	if err := store.PutProject(p); err != nil {
		t.Fatalf("put project %s: %v", p.ID, err)
	}
}

func mustMongoProjectError(t *testing.T, err error, kind apperr.Kind) {
	t.Helper()
	if actual, ok := apperr.As(err); !ok || actual.Kind != kind {
		t.Fatalf("expected application error kind %d, got %v", kind, err)
	}
}
