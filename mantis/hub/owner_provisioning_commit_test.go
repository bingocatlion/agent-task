// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"slices"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestSQLiteOwnerProvisioningReconcilesCommittedCommands(t *testing.T) {
	t.Run("create project", func(t *testing.T) {
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		input := Project{ID: "demo", UnblockOn: "done", RequestID: "create-project"}
		got, err := fail(func() {}).CreateProject(t.Context(), owner, input)
		if err != nil || got != (Project{ID: "demo", UnblockOn: "done"}) {
			t.Fatalf("expected the committed project's original policy: %v", err)
		}
		projects, err := peer.Projects(t.Context(), owner)
		if err != nil || len(projects) != 1 || projects[0] != got {
			t.Fatalf("expected exactly one committed project: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "project_created", 1)
	})

	t.Run("create Agent and Reviewer", func(t *testing.T) {
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		ctx := t.Context()
		if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
			t.Fatal(err)
		}
		draft := AgentInput{Project: "demo", Name: "Builder", RequestID: "create-agent"}
		agent, err := fail(func() {}).CreateAgent(ctx, owner, draft)
		if err != nil || agent.Token == "" || agent.Reviewer {
			t.Fatalf("expected the original Agent identity and credential: %v", err)
		}
		replayed, err := peer.CreateAgent(ctx, owner, draft)
		if err != nil || replayed.Token != agent.Token || replayed.ID != agent.ID {
			t.Fatalf("Agent retry changed the original response: %v", err)
		}
		reviewerDraft := ReviewerInput{Project: "demo", Name: "Reviewer", RequestID: "create-reviewer"}
		reviewer, err := fail(func() {}).CreateReviewer(ctx, owner, reviewerDraft)
		if err != nil || reviewer.Token == "" || !reviewer.Reviewer || reviewer.Scope != "read" {
			t.Fatalf("expected the original Reviewer identity and credential: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "agent_created", 2)
	})

	t.Run("issue enrollment invitations", func(t *testing.T) {
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		ctx := t.Context()
		if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
			t.Fatal(err)
		}
		for _, approval := range []bool{false, true} {
			input := AgentInput{Project: "demo", RequestID: "direct-invite"}
			if approval {
				input.RequestID = "approval-invite"
			}
			got, err := fail(func() {}).createEnrollment(ctx, owner, input, approval)
			if err != nil || got.Code == "" {
				t.Fatalf("expected the first unused invitation (approval=%t): %v", approval, err)
			}
			replay, err := peer.createEnrollment(ctx, owner, input, approval)
			if err != nil || replay.Code != got.Code || !replay.Expires.Equal(got.Expires) {
				t.Fatalf("invitation retry changed the first result (approval=%t): %v", approval, err)
			}
			if _, err := peer.createEnrollment(ctx, owner, input, !approval); PublicFault(err).Code != "CONFLICT" {
				t.Fatalf("the same request ID accepted another approval mode: %v", err)
			}
		}
		countOwnerProvisioningEvents(t, writer, "enrollment_issued", 2)
	})

	t.Run("invitation consumed after commit", func(t *testing.T) {
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		ctx := t.Context()
		if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
			t.Fatal(err)
		}
		input := AgentInput{Project: "demo", RequestID: "consumed-invite"}
		broken := fail(func() {
			invite, err := peer.CreateEnrollment(ctx, owner, input)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := peer.Enroll(ctx, EnrollInput{Code: invite.Code, Name: "Worker"}); err != nil {
				t.Fatal(err)
			}
		})
		got, err := broken.CreateEnrollment(ctx, owner, input)
		if PublicFault(err).Code != "CONFLICT" || got.Code != "" {
			t.Fatalf("recovery should withhold the already consumed invitation: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "enrollment_issued", 1)
	})

	t.Run("project grant superseded after commit", func(t *testing.T) {
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		ctx := t.Context()
		for _, id := range []string{"demo", "shared"} {
			if _, err := writer.CreateProject(ctx, owner, Project{ID: id}); err != nil {
				t.Fatal(err)
			}
		}
		agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker"})
		if err != nil {
			t.Fatal(err)
		}
		command := storage.ProjectGrantCommand{AgentID: agent.ID, RequestID: "grant-agent",
			Grant: storage.AgentProjectGrant{Project: "shared", Scope: "write", Enabled: true}}
		broken := fail(func() {
			next := command
			next.ExpectedVersion, next.RequestID, next.Grant.Enabled = 1, "revoke-grant", false
			if _, err := peer.putProjectGrant(ctx, owner, next); err != nil {
				t.Fatalf("peer could not revoke the committed grant: %v", err)
			}
		})
		got, err := broken.putProjectGrant(ctx, owner, command)
		if err != nil || !got.Enabled || got.Version != 1 {
			t.Fatalf("expected the original grant revision after peer revocation: %v", err)
		}
		grants, err := peer.listProjectGrants(ctx, owner, agent.ID)
		if err != nil || !slices.ContainsFunc(grants, func(grant storage.AgentProjectGrant) bool {
			return grant.Project == "shared" && !grant.Enabled && grant.Version == 2
		}) {
			t.Fatalf("receipt recovery did not preserve the peer's newer grant revision: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "agent_project_grant_updated", 1)
		countOwnerProvisioningEvents(t, writer, "agent_project_grant_revoked", 1)
	})

	t.Run("deactivation", func(t *testing.T) {
		writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
		ctx := t.Context()
		if _, err := writer.CreateProject(ctx, owner, Project{ID: "demo"}); err != nil {
			t.Fatal(err)
		}
		agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: "demo", Name: "Worker"})
		if err != nil {
			t.Fatal(err)
		}
		var replacement AgentCredentialStatus
		broken := fail(func() {
			var rotateErr error
			replacement, rotateErr = peer.RotateCredentials(ctx, owner, agent.ID, RotateCredentialInput{})
			if rotateErr != nil {
				t.Fatalf("peer could not reactivate the Agent with a fresh credential: %v", rotateErr)
			}
		})
		if err := broken.revokeAgent(ctx, owner, agent.ID, "deactivate-agent"); err != nil {
			t.Fatalf("expected the original deactivation acknowledgment: %v", err)
		}
		key := ownerCommandReceiptFixtureKey
		if _, err := peer.Authenticate(ctx, replacement.Token, key); err != nil {
			t.Fatalf("historical result disabled the replacement credential: %v", err)
		}
		if _, err := peer.Authenticate(ctx, agent.Token, key); PublicFault(err).Code != "UNAUTHORIZED" {
			t.Fatalf("deactivation failed to revoke the original credential: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "agent_revoked", 1)
	})
}

func countOwnerProvisioningEvents(t *testing.T, live *Store, kind string, expected int) {
	t.Helper()
	var actual int
	err := live.db.QueryRowContext(t.Context(), "SELECT count(*) FROM events WHERE kind=?", kind).Scan(&actual)
	if err != nil || actual != expected {
		t.Fatalf("event %s: expected %d, got %d (%v)", kind, expected, actual, err)
	}
}
