//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaTenantReconcilesAuthorityCommandsAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	neighbour, target := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	home := storage.ProjectKey{Tenant: target.Tenant, Project: "provisioned"}
	command := storage.ProjectCreationCommand{Project: storage.RuntimeProject{ID: home.Project, UnblockOn: "done"},
		RequestID: "provision-project"}
	createProject := func(s *TenantStore) (storage.RuntimeProject, error) {
		return s.CreateRuntimeProjectWithReceipt(ctx, home, testOwnerBearer, command)
	}
	faults.failBefore = context.DeadlineExceeded
	_, err := createProject(writer)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	_, err = peer.SnapshotRuntimeProject(ctx, home, testOwnerBearer)
	assertRuntimeFault(t, err, "NOT_FOUND")
	advance := func(label string) func() error {
		return func() error {
			if _, err := peer.CreateRuntimeTasks(ctx, taskBatch(neighbour, testOwnerBearer, label)); err != nil {
				t.Fatal(err)
			}
			return context.DeadlineExceeded
		}
	}
	faults.interruptResult = advance("after-project")
	if got := requireRuntimeCommandReceipt(t, writer, peer, "project creation", createProject); got != command.Project {
		t.Fatalf("project receipt lost the original policy: %+v", got)
	}
	changed := command
	changed.Project.UnblockOn = "review"
	_, err = peer.CreateRuntimeProjectWithReceipt(ctx, home, testOwnerBearer, changed)
	assertRuntimeFault(t, err, "CONFLICT")
	_, err = peer.CreateRuntimeProjectWithReceipt(ctx, home, testAgentBearer, command)
	assertRuntimeFault(t, err, "FORBIDDEN")

	creation := storage.RuntimeAgentCreation{RuntimeAgentDraft: storage.RuntimeAgentDraft{ProjectKey: home, OwnerCredential: testOwnerBearer,
		ID: "created-agent", Name: "Created Agent", Scope: "write", Credential: "initial-primary-fixture"}, RequestID: "create-agent"}
	createAgent := func(s *TenantStore) (storage.RuntimeIssuedCredential, error) {
		return s.CreateRuntimeAgentWithReceipt(ctx, creation)
	}
	faults.interruptResult = advance("after-agent")
	original := requireRuntimeCommandReceipt(t, writer, peer, "Agent creation", createAgent)
	if original.Token != creation.Credential || original.Actor.ID != creation.ID || original.Generation != 1 {
		t.Fatal("Agent creation did not return the original credential identity")
	}
	regenerated := creation
	regenerated.ID, regenerated.Credential = "regenerated-agent", "regenerated-primary-fixture"
	replayed, err := peer.CreateRuntimeAgentWithReceipt(ctx, regenerated)
	if err != nil || replayed != original {
		t.Fatalf("retry with newly generated coordinates did not return the original credential: %v", err)
	}

	grantRequest := storage.RuntimeCredentialChange{Tenant: target.Tenant, Project: target.Project, AgentID: creation.ID,
		OwnerCredential: testOwnerBearer, RequestID: "authorize-agent"}
	grant := func(s *TenantStore) (storage.AgentProjectGrant, error) {
		return s.PutRuntimeProjectGrant(ctx, grantRequest, storage.AgentProjectGrant{Enabled: true, Scope: "read"}, 0)
	}
	var scoped storage.RuntimeIssuedCredential
	var revoked storage.AgentProjectGrant
	faults.interruptResult = func() error {
		scope := grantRequest
		scope.RequestID, scope.NewCredential, scope.Lifetime, scope.Channel = "", "scoped-credential-fixture", time.Hour, storage.CredentialChannelBoth
		var err error
		scoped, err = peer.IssueRuntimeCredential(ctx, scope)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := peer.AuthenticateRuntime(ctx, target.Tenant, scoped.Token); err != nil {
			t.Fatalf("could not authenticate the scoped credential before revocation: %v", err)
		}
		scope.RequestID = "revoke-project-grant"
		revoked, err = peer.PutRuntimeProjectGrant(ctx, scope, storage.AgentProjectGrant{}, 1)
		if err != nil || revoked.Enabled || revoked.Version != 2 {
			t.Fatalf("could not revoke the original project grant: %v", err)
		}
		return context.DeadlineExceeded
	}
	granted := requireRuntimeCommandReceipt(t, writer, peer, "project grant", grant)
	if !granted.Enabled || granted.Scope != "read" || granted.Version != 1 {
		t.Fatalf("grant receipt lost its original scope: %+v", granted)
	}
	grants, err := peer.ListRuntimeProjectGrants(ctx, grantRequest)
	if err != nil || len(grants) != 2 || grants[1] != revoked {
		t.Fatalf("replay restored the revoked project grant: %+v (%v)", grants, err)
	}
	_, err = peer.AuthenticateRuntime(ctx, target.Tenant, scoped.Token)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if _, err := peer.AuthenticateRuntime(ctx, home.Tenant, original.Token); err != nil {
		t.Fatalf("revocation altered the unrelated primary credential: %v", err)
	}

	deactivation := storage.RuntimeAgentDeactivation{Tenant: home.Tenant, AgentID: creation.ID, OwnerCredential: testOwnerBearer,
		RequestID: "deactivate-agent"}
	var replacement storage.RuntimeCredentialRotation
	faults.interruptResult = func() error {
		_, err := peer.AuthenticateRuntime(ctx, home.Tenant, original.Token)
		assertRuntimeFault(t, err, "UNAUTHORIZED")
		replacement, err = peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: home.Tenant, Project: home.Project,
			AgentID: creation.ID, OwnerCredential: testOwnerBearer, Lifetime: time.Hour, NewCredential: "replacement-primary-fixture"})
		if err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	if err := writer.DeactivateRuntimeAgent(ctx, deactivation); err != nil {
		t.Fatalf("deactivation did not recover the committed acknowledgment: %v", err)
	}
	if err := peer.DeactivateRuntimeAgent(ctx, deactivation); err != nil {
		t.Fatal(err)
	}
	if got, err := peer.AuthenticateRuntime(ctx, home.Tenant, replacement.Token); err != nil || got.ID != creation.ID {
		t.Fatalf("old deactivation disabled the replacement credential: %v", err)
	}
	stale, err := createAgent(peer)
	assertRuntimeFault(t, err, "CONFLICT")
	if stale.Token != "" {
		t.Fatal("Agent creation replay returned a retired credential")
	}

	invitation := storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: storage.RuntimeEnrollmentDraft{ProjectKey: home,
		OwnerCredential: testOwnerBearer, Code: "fixture-active-enrollment-invitation", Scope: "write"}, RequestID: "issue-invitation"}
	issue := func(s *TenantStore) (storage.RuntimeIssuedEnrollment, error) {
		return s.CreateRuntimeEnrollmentWithReceipt(ctx, invitation)
	}
	faults.interruptResult = advance("after-invitation")
	issued := requireRuntimeCommandReceipt(t, writer, peer, "invitation issuance", issue)
	if issued.Code != invitation.Code || issued.Expires.IsZero() {
		t.Fatal("invitation issuance did not return the original code and expiry")
	}
	invitation.Code, invitation.RequestID = "fixture-consumed-enrollment-invitation", "issue-consumed"
	faults.interruptResult = func() error {
		redemption := storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: storage.RuntimeEnrollmentUse{
			Tenant: home.Tenant, ID: "enrolled", Name: "Enrolled", Code: invitation.Code,
			Proof: strings.Repeat("ac", 32), Credential: "direct-enrollment-credential-fixture",
		}, RequestID: "consume-invitation"}
		if _, err := peer.EnrollRuntimeAgentWithReceipt(ctx, redemption); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	consumed, err := issue(writer)
	assertRuntimeFault(t, err, "CONFLICT")
	if consumed.Code != "" {
		t.Fatal("reconciliation returned an invitation consumed before the response")
	}
	consumed, err = issue(peer)
	assertRuntimeFault(t, err, "CONFLICT")
	if consumed.Code != "" {
		t.Fatal("replay returned an already consumed invitation")
	}

	for _, check := range []struct {
		project storage.ProjectKey
		want    []string
	}{
		{home, []string{"project_created", "agent_created", "agent_revoked", "agent_credential_rotated", "enrollment_issued", "enrollment_issued", "agent_enrolled"}},
		{target, []string{"agent_project_grant_updated", "agent_credential_issued", "agent_project_grant_revoked"}},
	} {
		page, err := peer.ReadRuntimeProjectEvents(ctx, check.project, testOwnerBearer, 0, true)
		if err != nil {
			t.Fatal(err)
		}
		var kinds []string
		for _, event := range page.Items {
			kinds = append(kinds, event.Kind)
		}
		if !reflect.DeepEqual(kinds, check.want) {
			t.Fatalf("receipt replay changed project %s events: %v, want %v", check.project.Project, kinds, check.want)
		}
	}
	t.Log("Five authority replies recovered; revoked credentials and consumed invitations refused, ten expected project events")
}
