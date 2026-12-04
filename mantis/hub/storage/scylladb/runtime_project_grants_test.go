// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaProjectGrantRevocationDropsRepoAccess(t *testing.T) {
	db, source, home, target := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	ref := linkTestRepository(t, source, target)
	if _, _, err := source.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: target, ID: "observer",
		OwnerCredential: testOwnerBearer, Credential: "fixture-protected-observer", Name: "Observer", Scope: "read"}); err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimeCredentialChange{Tenant: target.Tenant, Project: target.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
		Channel: storage.CredentialChannelBoth, Lifetime: time.Hour, NewCredential: secondaryBearer}
	grant := storage.AgentProjectGrant{Enabled: true, Scope: "read"}
	if _, err := source.PutRuntimeProjectGrant(ctx, in, grant, 0); err != nil {
		t.Fatal(err)
	}
	branch := storage.RepositoryBranch{Name: "feature/secret", Commit: strings.Repeat("f", 40)}
	if _, err := source.PublishRuntimeBranchInventory(ctx, ref, testOwnerBearer, 0, "", []storage.RepositoryBranch{branch}); err != nil {
		t.Fatal(err)
	}
	policy := storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"agent": {branch.Name}, "observer": {branch.Name}}}
	if _, err := source.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy); err != nil {
		t.Fatal(err)
	}
	issued, err := source.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	before, err := peer.ReadRuntimeBranchInventory(ctx, ref, issued.Token)
	if err != nil || len(before.Branches) != 1 {
		t.Fatalf("the scoped token could not read its authorized branch: %v", err)
	}
	revoked, err := source.PutRuntimeProjectGrant(ctx, in, storage.AgentProjectGrant{}, 1)
	if err != nil || revoked.Version != 2 || revoked.Enabled {
		t.Fatalf("revocation returned %+v, %v", revoked, err)
	}
	items, err := peer.ListRuntimeProjectGrants(ctx, in)
	if err != nil || len(items) != 2 || !items[0].Primary || items[0].Project != home.Project || items[1] != revoked {
		t.Fatalf("grant inventory lost the home or historical grant: %+v, %v", items, err)
	}
	retired, err := peer.ListRuntimeCredentials(ctx, in, 0)
	if err != nil || len(retired) != 2 || retired[0].Revoked == nil || retired[1].State != "active" {
		t.Fatalf("revocation affected the wrong credential scope: %+v, %v", retired, err)
	}
	_, err = peer.AuthenticateRuntime(ctx, target.Tenant, issued.Token)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	after, err := peer.ReadRuntimeRefPolicy(ctx, ref, testOwnerBearer)
	if err != nil || after.Version != 2 || len(after.Grants) != 1 || len(after.Grants["observer"]) != 1 {
		t.Fatalf("revoke did not fence exactly the target branch grant: %+v, %v", after, err)
	}
	policy.Version = 1
	_, err = peer.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer, policy)
	assertRuntimeFault(t, err, "VERSION_CONFLICT")
	if _, err := peer.PutRuntimeProjectGrant(ctx, in, grant, 2); err != nil {
		t.Fatal(err)
	}
	in.NewCredential = "fixture-secondary-after-new-grant"
	fresh, err := peer.IssueRuntimeCredential(ctx, in)
	if err != nil {
		t.Fatal(err)
	}
	branches, err := source.ReadRuntimeBranchInventory(ctx, ref, fresh.Token)
	if err != nil || len(branches.Branches) != 0 {
		t.Fatalf("enabling a project grant silently restored the former branch authorization: %+v, %v", branches, err)
	}
	if _, err := source.AuthenticateRuntime(ctx, home.Tenant, testAgentBearer); err != nil {
		t.Fatalf("secondary project revocation affected the home credential: %v", err)
	}
}

func TestScyllaProjectGrantReactivationRemovesDormantLegacyRefGrant(t *testing.T) {
	_, source, _, key := runtimeFixture(t)
	ctx := t.Context()
	ref := linkTestRepository(t, source, key)
	in := storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "agent", OwnerCredential: testOwnerBearer}
	grant := storage.AgentProjectGrant{Enabled: true, Scope: "read"}
	if _, err := source.PutRuntimeProjectGrant(ctx, in, grant, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := source.ReplaceRuntimeRefPolicy(ctx, ref, testOwnerBearer,
		storage.RuntimeRefPolicy{Mode: "restricted", Grants: map[string][]string{"agent": {"feature/legacy"}}}); err != nil {
		t.Fatal(err)
	}
	stageLegacyProjectRevocation(t, source, in)
	if _, err := source.PutRuntimeProjectGrant(ctx, in, grant, 2); err != nil {
		t.Fatal(err)
	}
	policy, err := source.ReadRuntimeRefPolicy(ctx, ref, testOwnerBearer)
	if err != nil || policy.Version != 2 || len(policy.Grants) != 0 {
		t.Fatalf("legacy inactive branch permission revived: %+v, %v", policy, err)
	}
}

// stageLegacyProjectRevocation models an older Hub that only advanced the grant epoch.
func stageLegacyProjectRevocation(t *testing.T, source *TenantStore, in storage.RuntimeCredentialChange) {
	t.Helper()
	ctx := t.Context()
	_, err := runRuntimeMutation(ctx, source, in.Tenant, func(tx *runtimeMutation) (bool, error) {
		k := grantKey(in.Project, in.AgentID)
		prior, found, err := record[runtimeGrant](ctx, tx.snapshot, k)
		if err != nil {
			return false, err
		}
		if !found {
			return false, ErrNodeIntegrity
		}
		prior.Enabled, prior.Version, prior.CredentialEpoch = false, 2, 2
		return true, tx.put(k, prior)
	})
	if err != nil {
		t.Fatal(err)
	}
}
