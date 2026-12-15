// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

func TestScyllaExecutionProjectJoinScopedRolesAndStaleRoster(t *testing.T) {
	ctx, first, second := testScyllaProjectJoinStores(t)
	const project, foreign = "team-join", "other-team-join"
	const owner, maintainer, viewer, applicant, outsider = 10, 20, 30, 40, 50
	putScyllaJoinProject(t, first, domain.Project{ID: project, Name: "Alpha", Description: "kept settings",
		OwnerID: owner, Members: []domain.ProjectMember{
			{UserID: maintainer, Role: domain.ProjectRoleMaintainer},
			{UserID: viewer, Role: domain.ProjectRoleViewer},
		},
	})
	putScyllaJoinProject(t, first, domain.Project{ID: foreign, Name: "Zulu", OwnerID: owner})
	stale, found := first.Project(project)
	if !found || stale.MembersVersion == "" {
		t.Fatal("initial roster was not readable")
	}

	_, err := second.CreateProjectJoinRequest(project, owner, domain.ProjectRoleMember, "")
	requireScyllaJoinError(t, err, apperr.Conflict)
	_, err = second.CreateProjectJoinRequest(project, viewer, domain.ProjectRoleMember, "")
	requireScyllaJoinError(t, err, apperr.Conflict)
	_, err = second.CreateProjectJoinRequest(project, outsider, "owner", "")
	requireScyllaJoinError(t, err, apperr.Invalid)
	_, err = second.CreateProjectJoinRequest(project, outsider, domain.ProjectRoleViewer, strings.Repeat("项", 501))
	requireScyllaJoinError(t, err, apperr.Invalid)

	pending := mustScyllaJoinRequest(t, first, project, applicant)
	other := mustScyllaJoinRequest(t, second, foreign, applicant)
	if pending.ID == other.ID || pending.ID > (1<<53)-1 || other.ID > (1<<53)-1 {
		t.Fatal("join IDs collided or exceeded the JS-safe range")
	}
	_, err = second.CreateProjectJoinRequest(project, applicant, domain.ProjectRoleMember, "different reason")
	requireScyllaJoinError(t, err, apperr.Conflict)
	conflict, _ := apperr.As(err)
	if conflict.Fields["requestId"] != pending.ID {
		t.Fatal("pending duplicate did not point to the canonical request")
	}
	mine, err := second.ProjectJoinRequests([]string{project, project, "missing"}, applicant, domain.JoinRequestPending)
	if err != nil || len(mine) != 1 || mine[0].ID != pending.ID {
		t.Fatalf("scoped pending query selected another project or duplicate: %v, %v", mine, err)
	}
	global, err := second.ProjectJoinRequests(nil, applicant, domain.JoinRequestPending)
	if err != nil || len(global) != 2 || global[0].CreatedAt.Before(global[1].CreatedAt) {
		t.Fatalf("join discovery did not return the applicant's pending requests newest first: %v, %v", global, err)
	}
	_, err = second.ReviewProjectJoinRequest(pending.ID, viewer, false, true, domain.ProjectRoleViewer)
	requireScyllaJoinError(t, err, apperr.Forbidden)
	_, err = first.ReviewProjectJoinRequest(pending.ID, maintainer, false, true, domain.ProjectRoleMaintainer)
	requireScyllaJoinError(t, err, apperr.Forbidden)
	_, err = second.WithdrawProjectJoinRequest(pending.ID, outsider)
	requireScyllaJoinError(t, err, apperr.NotFound)

	// A settings edit must preserve both independent authorities.
	settingsOnly := stale
	settingsOnly.Members = nil
	settingsOnly.Description = "updated separately"
	putScyllaJoinProject(t, second, settingsOnly)
	if current, found := first.ProjectJoinRequest(pending.ID); !found || current.Status != domain.JoinRequestPending {
		t.Fatal("a settings edit or denied operation changed the pending request")
	}
	if scope, found, err := second.ProjectMembership(project); err != nil || !found ||
		scope.MembersVersion != stale.MembersVersion || scope.HasMember(applicant) {
		t.Fatalf("denied operation or request creation changed roster authority: %v", err)
	}

	decision, err := second.ReviewProjectJoinRequest(pending.ID, maintainer, false, true, domain.ProjectRoleMember)
	if err != nil || decision.Status != domain.JoinRequestApproved || decision.Role != domain.ProjectRoleMember ||
		decision.ReviewerID != maintainer || decision.ReviewedAt == nil {
		t.Fatalf("maintainer could not commit a member grant: %v, %v", decision, err)
	}
	current, found := first.Project(project)
	if !found || current.Description != settingsOnly.Description || current.MembersVersion == stale.MembersVersion ||
		domain.ProjectMemberRole(current, applicant) != domain.ProjectRoleMember {
		t.Fatal("approval changed settings or did not advance membership with the receipt")
	}
	raw, found, err := first.readRecordWith(ctx, project, projectJoinRequestsColumn)
	if err != nil || !found {
		t.Fatalf("cannot read atomic project and approval snapshot: %v", err)
	}
	state, err := decodeProjectJoinState(raw)
	if err != nil || len(state) != 1 || state[0].Status != domain.JoinRequestApproved ||
		!raw.membership().HasWritableMember(applicant) {
		t.Fatalf("decision and granted roster were not committed in the same row: %v", err)
	}
	assertScyllaProjectReadable(t, first, applicant, project, true)
	requireScyllaJoinError(t, first.PutProject(stale), apperr.Conflict)
	if saved, found := first.ProjectJoinRequest(other.ID); !found || saved.Status != domain.JoinRequestPending {
		t.Fatal("grant affected a pending request in another project")
	}
	approvedOther, err := first.ReviewProjectJoinRequest(other.ID, outsider, true, true, domain.ProjectRoleMaintainer)
	if err != nil || approvedOther.Status != domain.JoinRequestApproved || approvedOther.Role != domain.ProjectRoleMaintainer {
		t.Fatalf("admin could not grant maintainer: %v, %v", approvedOther, err)
	}
}

func TestScyllaExecutionProjectJoinConcurrentCreateAndSettle(t *testing.T) {
	_, first, second := testScyllaProjectJoinStores(t)
	const id, owner, applicant = "concurrent-team-join", 100, 101
	putScyllaJoinProject(t, first, domain.Project{ID: id, OwnerID: owner})
	type outcome struct {
		request domain.ProjectJoinRequest
		err     error
	}
	race := func(one, two func() (domain.ProjectJoinRequest, error)) domain.ProjectJoinRequest {
		t.Helper()
		begin := make(chan struct{})
		out := make(chan outcome, 2)
		for _, operation := range []func() (domain.ProjectJoinRequest, error){one, two} {
			go func() {
				<-begin
				request, err := operation()
				out <- outcome{request, err}
			}()
		}
		close(begin)
		results := []outcome{<-out, <-out}
		var winner domain.ProjectJoinRequest
		success := 0
		for _, result := range results {
			if result.err != nil {
				requireScyllaJoinError(t, result.err, apperr.Conflict)
				continue
			}
			winner = result.request
			success++
		}
		if success != 1 {
			t.Fatalf("expected one project LWT winner, got %d", success)
		}
		return winner
	}
	pending := race(func() (domain.ProjectJoinRequest, error) {
		return first.CreateProjectJoinRequest(id, applicant, domain.ProjectRoleMember, "request one")
	}, func() (domain.ProjectJoinRequest, error) {
		return second.CreateProjectJoinRequest(id, applicant, domain.ProjectRoleViewer, "request two")
	})
	requests, err := second.ProjectJoinRequests([]string{id}, applicant, "")
	if err != nil || len(requests) != 1 || requests[0].ID != pending.ID {
		t.Fatalf("competing create exposed a speculative request: %v, %v", requests, err)
	}
	decided := race(func() (domain.ProjectJoinRequest, error) {
		return first.ReviewProjectJoinRequest(pending.ID, owner, false, true, domain.ProjectRoleMember)
	}, func() (domain.ProjectJoinRequest, error) {
		return second.ReviewProjectJoinRequest(pending.ID, owner, false, true, domain.ProjectRoleViewer)
	})
	stored, found := second.ProjectJoinRequest(pending.ID)
	project, projectFound, err := first.ProjectMembership(id)
	if err != nil || !found || !projectFound || stored.Status != domain.JoinRequestApproved ||
		stored.Role != decided.Role || domain.ProjectMemberRole(project, applicant) != decided.Role ||
		len(project.Members) != 1 {
		t.Fatalf("concurrent review changed either the decision or its sole matching grant: %v", err)
	}

	const newApplicant = 102
	withdrawRace := mustScyllaJoinRequest(t, first, id, newApplicant)
	settled := race(func() (domain.ProjectJoinRequest, error) {
		return first.ReviewProjectJoinRequest(withdrawRace.ID, owner, false, true, domain.ProjectRoleMember)
	}, func() (domain.ProjectJoinRequest, error) {
		return second.WithdrawProjectJoinRequest(withdrawRace.ID, newApplicant)
	})
	receipt, found := second.ProjectJoinRequest(withdrawRace.ID)
	membership, projectFound, err := second.ProjectMembership(id)
	if err != nil || !found || !projectFound || receipt.Status != settled.Status ||
		membership.HasMember(newApplicant) != (settled.Status == domain.JoinRequestApproved) {
		t.Fatalf("withdrawal/review race left a partial role or receipt: %v", err)
	}
}

func TestScyllaExecutionProjectJoinArchiveDemotionAndLocator(t *testing.T) {
	ctx, first, second := testScyllaProjectJoinStores(t)
	const project, foreign, missing = "archived-team", "foreign-team", "missing-project"
	const owner, maintainer, applicant, rejectedApplicant = 1000, 2000, 3000, 4000
	putScyllaJoinProject(t, first, domain.Project{ID: foreign, Name: "Alpha", OwnerID: owner})
	putScyllaJoinProject(t, first, domain.Project{ID: project, Name: "Zulu", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: maintainer, Role: domain.ProjectRoleMaintainer}},
	})
	target := mustScyllaJoinRequest(t, second, project, applicant)
	reject := mustScyllaJoinRequest(t, first, project, rejectedApplicant)
	edited, found := first.Project(project)
	if !found {
		t.Fatal("missing initial project")
	}
	edited.Members[0].Role = domain.ProjectRoleViewer
	putScyllaJoinProject(t, first, edited)
	_, err := second.ReviewProjectJoinRequest(target.ID, maintainer, false, true, domain.ProjectRoleMember)
	requireScyllaJoinError(t, err, apperr.Forbidden)

	rejected, err := second.ReviewProjectJoinRequest(reject.ID, owner, false, false, "unused")
	if err != nil || rejected.Status != domain.JoinRequestRejected || rejected.ReviewerID != owner || rejected.ReviewedAt == nil {
		t.Fatalf("owner rejection did not commit its receipt: %v, %v", rejected, err)
	}
	if membership, found, err := first.ProjectMembership(project); err != nil || !found || membership.HasMember(rejectedApplicant) {
		t.Fatalf("rejection granted a roster role: %v", err)
	}
	for i, id := range []string{missing, foreign} {
		resourceID := int64(20 + i)
		inserted, err := first.reserveProjectResource(ctx, projectJoinResourceID(resourceID), id)
		if err != nil || !inserted {
			t.Fatalf("write a speculative locator: %v", err)
		}
		if _, found := second.ProjectJoinRequest(resourceID); found {
			t.Fatal("an unpublished or stale locator became visible")
		}
		_, err = second.ReviewProjectJoinRequest(resourceID, owner, true, true, domain.ProjectRoleMember)
		requireScyllaJoinError(t, err, apperr.NotFound)
		_, err = second.WithdrawProjectJoinRequest(resourceID, applicant)
		requireScyllaJoinError(t, err, apperr.NotFound)
	}
	if listed := first.Projects(); len(listed) != 2 || listed[0].ID != foreign || listed[1].ID != project {
		t.Fatalf("project catalog was not ordered by name or contains speculative rows: %v", listed)
	}
	archive := time.Now().UTC()
	if err := second.SetProjectArchived(project, &archive, owner); err != nil {
		t.Fatal(err)
	}
	if listed := first.Projects(); len(listed) != 1 || listed[0].ID != foreign {
		t.Fatalf("live project catalog included archived projects: %v", listed)
	}
	_, err = first.CreateProjectJoinRequest(project, rejectedApplicant, domain.ProjectRoleMember, "")
	requireScyllaJoinError(t, err, apperr.NotFound)
	_, err = second.ReviewProjectJoinRequest(target.ID, owner, true, true, domain.ProjectRoleMember)
	requireScyllaJoinError(t, err, apperr.NotFound)
	withdrawn, err := first.WithdrawProjectJoinRequest(target.ID, applicant)
	if err != nil || withdrawn.Status != domain.JoinRequestWithdrawn || withdrawn.ReviewerID != 0 || withdrawn.ReviewedAt != nil {
		t.Fatalf("archive prevented the applicant's own pending withdrawal: %v, %v", withdrawn, err)
	}
	all, err := second.ProjectJoinRequests(nil, 0, "")
	if err != nil || len(all) != 2 || !slices.ContainsFunc(all, func(request domain.ProjectJoinRequest) bool {
		return request.ID == target.ID && request.Status == domain.JoinRequestWithdrawn
	}) {
		t.Fatalf("admin discovery omitted archived request history: %v, %v", all, err)
	}
}

func testScyllaProjectJoinStores(t *testing.T) (context.Context, *ProjectsRepo, *ProjectsRepo) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	secondSession, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(secondSession.Close)
	first, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	second, err := OpenProjectsRepo(ctx, secondSession, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, first, second
}

func putScyllaJoinProject(t *testing.T, store *ProjectsRepo, project domain.Project) {
	t.Helper()
	if err := store.PutProject(project); err != nil {
		t.Fatal(err)
	}
}

func requireScyllaJoinError(t *testing.T, err error, kind apperr.Kind) {
	t.Helper()
	if !projectErrorKind(err, kind) {
		t.Fatalf("wanted project error %v, got %v", kind, err)
	}
}

func mustScyllaJoinRequest(t *testing.T, repo *ProjectsRepo, projectID string, applicant int64) domain.ProjectJoinRequest {
	t.Helper()
	request, err := repo.CreateProjectJoinRequest(projectID, applicant, domain.ProjectRoleViewer, "fixture reason")
	if err != nil || request.ID <= 0 || request.Status != domain.JoinRequestPending ||
		request.ProjectID != projectID || request.UserID != applicant {
		t.Fatalf("could not create applicant's pending join request: %v, %v", request, err)
	}
	return request
}
