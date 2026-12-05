// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"path/filepath"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
)

func TestSQLiteProjectRevocationRollsBackCredentialRefAndRunnerFences(t *testing.T) {
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(t.TempDir(), "project-grants.sqlite")
	open := func() *Store {
		t.Helper()
		store, err := Open(path, Options{})
		check(err)
		t.Cleanup(func() { check(store.Close()) })
		return store
	}
	writer := open()
	check(writer.Init(ctx))
	peer := open()
	owner := Actor{ID: "owner", Owner: true}
	const home, secondary = "home", "secondary"
	for _, project := range []string{home, secondary} {
		_, err := writer.CreateProject(ctx, owner, Project{ID: project})
		check(err)
	}
	agent, err := writer.CreateAgent(ctx, owner, AgentInput{Project: home, Name: "Cross-project worker", Scope: "write"})
	check(err)
	putGrant := func(input storage.AgentProjectGrant, expected int64) (storage.AgentProjectGrant, error) {
		return writer.putProjectGrant(ctx, owner, storage.ProjectGrantCommand{
			AgentID: agent.ID, Grant: input, ExpectedVersion: expected,
		})
	}
	grant, err := putGrant(storage.AgentProjectGrant{Project: secondary, Scope: "write", Enabled: true}, 0)
	check(err)
	token, err := writer.IssueCredential(ctx, owner, agent.ID, IssueCredentialInput{Project: secondary, Label: "Secondary work"})
	check(err)
	repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: secondary, Remote: "https://fixture.invalid/team/secondary.git"})
	check(err)
	ref := RepositoryRef{Project: secondary, RepositoryID: repo.ID}
	initial := int64(0)
	policy, err := writer.ReplaceRepositoryRefAccess(ctx, owner, RefAccessInput{
		RepositoryRef: ref, ExpectedVersion: &initial, Mode: "restricted", Grants: map[string][]string{agent.ID: {"feature/scoped"}},
	})
	check(err)
	binding, err := writer.PutDispatchBinding(ctx, owner, DispatchBinding{
		Project: secondary, BaseURL: "http://127.0.0.1:7412", PlatformProject: "test", WorkflowID: "workflow", RunnerID: "runner", Enabled: true,
	})
	check(err)
	_, err = writer.PutAutoDispatchPolicy(ctx, owner, AutoDispatchPolicy{
		Project: secondary, BindingID: binding.ID, AgentID: agent.ID, Enabled: true,
	})
	check(err)

	_, err = writer.db.ExecContext(ctx, `CREATE TRIGGER fail_project_revocation_audit BEFORE INSERT ON events
		WHEN NEW.kind='agent_project_grant_revoked'
		BEGIN SELECT RAISE(ABORT, 'injected grant audit failure'); END`)
	check(err)
	revocation := storage.AgentProjectGrant{Project: secondary}
	if _, err := putGrant(revocation, grant.Version); err == nil ||
		!strings.Contains(err.Error(), "injected grant audit failure") {
		t.Fatalf("revocation did not abort at the audit event: %v", err)
	}
	read := func(enabled bool, version, refVersion int64) {
		t.Helper()
		grants, err := peer.listProjectGrants(ctx, owner, agent.ID)
		check(err)
		if len(grants) != 2 || grants[1].Project != secondary || grants[1].Enabled != enabled || grants[1].Version != version {
			t.Fatalf("unexpected grant snapshot: %+v", grants)
		}
		refs, err := peer.RepositoryRefAccess(ctx, owner, ref)
		check(err)
		if refs.Version != refVersion || (len(refs.Grants[agent.ID]) == 1) != enabled {
			t.Fatalf("unexpected repository ref snapshot: %+v", refs)
		}
		auto, err := peer.AutoDispatchPolicy(ctx, owner, secondary)
		check(err)
		if auto.Enabled != enabled {
			t.Fatalf("unexpected automatic dispatch snapshot: %+v", auto)
		}
		_, err = peer.Authenticate(ctx, token.Token, "")
		if enabled {
			check(err)
		} else if PublicFault(err).Code != "UNAUTHORIZED" {
			t.Fatalf("revoked project credential still authenticates: %v", err)
		}
		_, err = peer.Authenticate(ctx, agent.Token, "")
		check(err)
	}
	read(true, grant.Version, policy.Version)
	_, err = writer.db.ExecContext(ctx, "DROP TRIGGER fail_project_revocation_audit")
	check(err)
	_, err = putGrant(revocation, grant.Version)
	check(err)
	read(false, grant.Version+1, policy.Version+1)
	_, err = putGrant(grant, grant.Version+1)
	check(err)
	if _, err := peer.Authenticate(ctx, token.Token, ""); PublicFault(err).Code != "UNAUTHORIZED" {
		t.Fatalf("reinstating the grant revived an old credential: %v", err)
	}
	events, err := peer.Events(ctx, owner, secondary, 0)
	check(err)
	revocations := 0
	for _, item := range events.Items {
		if item.Kind == "agent_project_grant_revoked" && item.Actor == agent.ID {
			revocations++
		}
	}
	if revocations != 1 {
		t.Fatalf("expected one committed revocation event, got %d", revocations)
	}
}
