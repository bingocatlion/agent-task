// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionProjectMembershipProjectionArchiveAndABA(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := OpenProjectsRepo(ctx, session, keyspace); err == nil {
		t.Fatal("project authority opened before explicit catalog installation")
	}
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	store, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const projectID, owner, member, viewer = "project-v2", int64(19), int64(31), int64(43)
	if err := store.PutProject(domain.Project{ID: "unowned-project"}); !projectErrorKind(err, apperr.Invalid) {
		t.Fatalf("ownerless execution project could be created: %v", err)
	}
	draft := domain.Project{ID: projectID, Name: "Project authority", OwnerID: owner, Description: "private project setting",
		GitToken: "fixture-project-git-secret", CodeBuddyAPIKey: "fixture-project-key-secret",
		Members: []domain.ProjectMember{{UserID: viewer, Role: " VIEWER "}, {UserID: member}}}
	if err := store.PutProject(draft); err != nil {
		t.Fatal(err)
	}
	original, found, err := store.ReadProject(ctx, projectID)
	if err != nil || !found || original.Description != draft.Description || original.MembersVersion == "" ||
		original.GitToken != "" || original.CodeBuddyAPIKey != "" || original.OwnerID != owner {
		t.Fatalf("stored project did not preserve public settings or strip credentials: %t %v", found, err)
	}
	var raw []byte
	if err := session.QueryWithContext(ctx, "SELECT settings FROM "+store.projects+" WHERE project_id = ?", projectID).Consistency(gocql.LocalSerial).Scan(&raw); err != nil ||
		bytes.Contains(raw, []byte(draft.GitToken)) || bytes.Contains(raw, []byte(draft.CodeBuddyAPIKey)) {
		t.Fatalf("ScyllaDB settings retained legacy credentials: %v", err)
	}
	membership, found, err := store.ProjectMembership(projectID)
	if err != nil || !found || membership.OwnerID != owner || !membership.HasWritableMember(member) || !membership.HasMember(viewer) ||
		membership.HasWritableMember(viewer) || membership.Name != "" || membership.Description != "" || membership.MembersVersion != original.MembersVersion {
		t.Fatalf("project access projection lost roles or included private settings: %t %v", found, err)
	}
	byID, err := store.ProjectMemberships([]string{projectID, projectID, "not-found"})
	if err != nil || len(byID) != 1 || byID[projectID].OwnerID != owner {
		t.Fatalf("exact multi-project authority read did not distinguish absent rows: %v", err)
	}
	if _, found, err := store.ProjectMembership("not-found"); found || err != nil {
		t.Fatalf("missing project reported as backend failure or membership: %t %v", found, err)
	}
	for _, user := range []int64{owner, member, viewer} {
		assertScyllaProjectReadable(t, store, user, projectID, true)
	}
	assertScyllaProjectReadable(t, store, 0, projectID, false)

	normal := original
	normal.Members = nil
	normal.Description = "ordinary settings edit"
	if err := store.PutProject(normal); err != nil {
		t.Fatal(err)
	}
	unchanged, _ := store.Project(projectID)
	if !slices.Equal(unchanged.Members, original.Members) || unchanged.MembersVersion != original.MembersVersion {
		t.Fatal("omitted roster altered the authoritative members or CAS token")
	}
	cut := unchanged
	cut.Members = []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}}
	if err := store.PutProject(cut); err != nil {
		t.Fatal(err)
	}
	var candidateID string
	q := "SELECT project_id FROM " + store.candidates + " WHERE user_id = ? AND project_id = ?"
	if err := session.QueryWithContext(ctx, q, viewer, projectID).Consistency(gocql.LocalQuorum).Scan(&candidateID); err != nil || candidateID != projectID {
		t.Fatalf("test did not exercise a still-existing revoked candidate: %v", err)
	}
	assertScyllaProjectReadable(t, store, viewer, projectID, false)
	if err := session.QueryWithContext(ctx, "INSERT INTO "+store.candidates+" (user_id, project_id) VALUES (?, ?)", viewer, "prepared-never-published").Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	assertScyllaProjectReadable(t, store, viewer, "prepared-never-published", false)

	restore, _ := store.Project(projectID)
	restore.Members = original.Members
	if err := store.PutProject(restore); err != nil {
		t.Fatal(err)
	}
	if err := store.PutProject(original); !projectErrorKind(err, apperr.Conflict) {
		t.Fatalf("a roster replay survived revoke and regrant ABA: %v", err)
	}
	assertScyllaProjectReadable(t, store, viewer, projectID, true)

	at := time.Now().UTC().Truncate(time.Millisecond)
	if err := store.SetProjectArchived(projectID, &at, owner); err != nil {
		t.Fatal(err)
	}
	if err := store.PutProject(normal); err != nil {
		t.Fatal(err)
	}
	archived, found, err := store.ReadProject(ctx, projectID)
	if err != nil || !found || archived.ArchivedAt == nil || !archived.ArchivedAt.Equal(at) || archived.ArchivedBy != owner ||
		!slices.Equal(archived.Members, original.Members) {
		t.Fatalf("ordinary stale settings overwrote archive or current roster: %t %v", found, err)
	}
	assertScyllaProjectReadable(t, store, owner, projectID, false)
	assertScyllaProjectReadable(t, store, viewer, projectID, false)
	if err := store.SetProjectArchived(projectID, nil, owner); err != nil {
		t.Fatal(err)
	}
	assertScyllaProjectReadable(t, store, viewer, projectID, true)

	if ok, err := (catalogDB{session: session, keyspace: keyspace}).catalogLWT(ctx, "UPDATE "+store.projects+" SET settings = ? WHERE project_id = ? IF EXISTS",
		[]byte("invalid JSON"), projectID); err != nil || !ok {
		t.Fatalf("could not mark the corruption fixture: %t %v", ok, err)
	}
	if _, found, err := store.ReadProject(ctx, projectID); err == nil || found {
		t.Fatal("corrupt settings were exposed as a valid full project")
	}
	assertScyllaProjectReadable(t, store, viewer, projectID, true)
	if ok, err := (catalogDB{session: session, keyspace: keyspace}).catalogLWT(ctx, "UPDATE "+store.projects+" SET members = ? WHERE project_id = ? IF EXISTS",
		[]byte("invalid JSON"), projectID); err != nil || !ok {
		t.Fatalf("could not mark the corruption fixture: %t %v", ok, err)
	}
	if _, found, err := store.ProjectMembership(projectID); found || err == nil {
		t.Fatal("corrupt membership was mistaken for an absent project")
	}
	if ids, err := store.ReadableProjectIDs(viewer); ids[projectID] || err == nil {
		t.Fatal("candidate survived an operational membership read failure")
	}
}

func TestScyllaExecutionProjectPointReadsObserveRevocationAndArchive(t *testing.T) {
	_, reader, writer := testScyllaProjectJoinStores(t)
	const id, owner, revoked, retained = "point-read-project", int64(19), int64(31), int64(43)
	draft := domain.Project{ID: id, OwnerID: owner, Description: "project settings",
		Members: []domain.ProjectMember{{UserID: revoked, Role: domain.ProjectRoleMember}, {UserID: retained, Role: domain.ProjectRoleViewer}},
		SOPPlaybooks: []domain.SOPPlaybook{{ID: "playbook", Name: "Playbook", Bindings: []domain.IssueSOPBinding{
			{WorkflowID: "workflow", Handoff: []string{"original handoff"}},
		}}},
	}
	if err := writer.PutProject(draft); err != nil {
		t.Fatal(err)
	}
	type observed struct {
		settings, membership domain.Project
		settingsFound, found bool
		err                  error
	}
	observe := func(wantGrant bool, wantArchive *time.Time) [4]observed {
		t.Helper()
		var results [4]observed
		start := make(chan struct{})
		var readers sync.WaitGroup
		for index := range results {
			readers.Go(func() {
				<-start
				res := &results[index]
				res.membership, res.found, res.err = reader.ProjectMembership(id)
				res.settings, res.settingsFound = reader.Project(id)
			})
		}
		close(start)
		readers.Wait()
		for _, res := range results {
			if res.err != nil || !res.found || !res.settingsFound || res.membership.Description != "" ||
				res.settings.Description != draft.Description || res.membership.MembersVersion != res.settings.MembersVersion {
				t.Fatalf("point-read projection mismatch: %+v", res)
			}
			for _, project := range []domain.Project{res.membership, res.settings} {
				if project.HasMember(revoked) != wantGrant || !project.HasMember(retained) ||
					(project.ArchivedAt == nil) != (wantArchive == nil) || wantArchive != nil && !project.ArchivedAt.Equal(*wantArchive) {
					t.Fatalf("point read observed the wrong roster or archive state: %+v", project)
				}
			}
			if wantGrant && !res.membership.HasWritableMember(revoked) {
				t.Fatal("live membership lost the writer grant")
			}
		}
		return results
	}
	prior := observe(true, nil)[0].settings
	update := prior
	update.Members = []domain.ProjectMember{{UserID: retained, Role: domain.ProjectRoleViewer}}
	if err := writer.PutProject(update); err != nil {
		t.Fatal(err)
	}
	if next := observe(false, nil)[0].membership; next.MembersVersion == prior.MembersVersion {
		t.Fatal("membership read kept a roster revision after revocation")
	}
	archivedAt := time.Now().UTC().Truncate(time.Millisecond)
	if err := writer.SetProjectArchived(id, &archivedAt, owner); err != nil {
		t.Fatal(err)
	}
	results := observe(false, &archivedAt)
	results[0].settings.Members[0].Role = domain.ProjectRoleMaintainer
	results[0].settings.SOPPlaybooks[0].Bindings[0].Handoff[0] = "caller change"
	*results[0].settings.ArchivedAt = time.Unix(1, 0)
	if results[0].membership.Members[0].Role != domain.ProjectRoleViewer || !results[0].membership.ArchivedAt.Equal(archivedAt) {
		t.Fatal("membership and settings shared mutable state")
	}
	results[0].membership.Members[0].Role = domain.ProjectRoleMaintainer
	*results[0].membership.ArchivedAt = time.Unix(2, 0)
	for _, res := range results[1:] {
		if res.settings.Members[0].Role != domain.ProjectRoleViewer || res.membership.Members[0].Role != domain.ProjectRoleViewer ||
			!res.settings.ArchivedAt.Equal(archivedAt) || !res.membership.ArchivedAt.Equal(archivedAt) ||
			res.settings.SOPPlaybooks[0].Bindings[0].Handoff[0] != "original handoff" {
			t.Fatal("one point-read caller altered another caller's project")
		}
	}
}

func TestScyllaExecutionProjectConcurrentRosterAndOwnerAuthority(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	alternate, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(alternate.Close)
	first, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	second, err := OpenProjectsRepo(ctx, alternate, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const id, owner = "concurrent-v2-project", int64(18)
	if err := first.PutProject(domain.Project{ID: id, OwnerID: owner}); err != nil {
		t.Fatal(err)
	}
	original, ok := first.Project(id)
	if !ok {
		t.Fatal("initial project does not exist")
	}
	type result struct {
		user int64
		err  error
	}
	outcomes := make(chan result, 2)
	start := make(chan struct{})
	var racing sync.WaitGroup
	for index, store := range []*ProjectsRepo{first, second} {
		racing.Go(func() {
			<-start
			user := int64(index + 40)
			proposed := original
			proposed.Members = []domain.ProjectMember{{UserID: user, Role: domain.ProjectRoleMember}}
			outcomes <- result{user, store.PutProject(proposed)}
		})
	}
	close(start)
	racing.Wait()
	close(outcomes)
	var winner, loser int64
	for result := range outcomes {
		switch {
		case result.err == nil && winner == 0:
			winner = result.user
		case projectErrorKind(result.err, apperr.Conflict) && loser == 0:
			loser = result.user
		default:
			t.Fatalf("competing roster CAS did not establish one winner: %+v", result)
		}
	}
	if winner == 0 || loser == 0 {
		t.Fatal("two exact-version roster replacements both committed or both failed")
	}
	assertScyllaProjectReadable(t, second, winner, id, true)
	assertScyllaProjectReadable(t, first, loser, id, false)

	current, _ := second.Project(id)
	transfer := current
	transfer.OwnerID, transfer.Members = 72, nil
	if err := first.PutProject(transfer); err != nil {
		t.Fatal(err)
	}
	assertScyllaProjectReadable(t, second, owner, id, false)
	assertScyllaProjectReadable(t, second, transfer.OwnerID, id, true)
	assertScyllaProjectReadable(t, first, winner, id, true)
	current.Members = nil
	if err := second.PutProject(current); !projectErrorKind(err, apperr.Conflict) {
		t.Fatalf("stale owner restored previous authority through a settings update: %v", err)
	}
}

func assertScyllaProjectReadable(t *testing.T, store *ProjectsRepo, user int64, project string, want bool) {
	t.Helper()
	projects, err := store.ReadableProjectIDs(user)
	if err != nil || projects[project] != want {
		t.Fatalf("project %q readable for identity %d: %t want %t, error %v", project, user, projects[project], want, err)
	}
}

func projectErrorKind(err error, want apperr.Kind) bool {
	item, ok := apperr.As(err)
	return ok && item.Kind == want
}
