// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestScyllaArchiveAuthorityPreservesRevocationAcrossGrantReactivation(t *testing.T) {
	// given
	_, source, project, other := runtimeFixture(t)
	ctx := storage.WithCredentialRequestChannel(t.Context(), storage.CredentialChannelMCP)
	change := storage.RuntimeCredentialChange{
		Tenant: other.Tenant, Project: other.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
		Lifetime: time.Hour, Channel: storage.CredentialChannelMCP, NewCredential: secondaryBearer,
	}
	active := storage.AgentProjectGrant{Scope: "write", Reviewer: true, Enabled: true}
	grant, err := source.PutRuntimeProjectGrant(ctx, change, active, 0)
	if err != nil {
		t.Fatal(err)
	}
	old, err := source.IssueRuntimeCredential(ctx, change)
	if err != nil {
		t.Fatal(err)
	}
	grant, err = source.PutRuntimeProjectGrant(ctx, change, storage.AgentProjectGrant{}, grant.Version)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := source.PutRuntimeProjectGrant(ctx, change, active, grant.Version); err != nil {
		t.Fatal(err)
	}
	change.NewCredential = "fixture-rotated-secondary-credential"
	current, err := source.IssueRuntimeCredential(ctx, change)
	if err != nil {
		t.Fatal(err)
	}
	_, err = source.ReadRuntimeProjectEvents(ctx, other, secondaryBearer, 0, false)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if _, err := source.ReadRuntimeProjectEvents(ctx, other, change.NewCredential, 0, false); err != nil {
		t.Fatalf("fresh scoped credential is not usable at the source: %v", err)
	}
	view, err := source.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// when
	projection, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || len(projection.Authority.Agents) != 2 || len(projection.Authority.Grants) != 2 ||
		len(projection.Authority.Credentials) != 4 {
		t.Fatalf("authority mapping incomplete: agents=%d grants=%d credentials=%d: %v",
			len(projection.Authority.Agents), len(projection.Authority.Grants), len(projection.Authority.Credentials), err)
	}
	byID := make(map[string]storage.RuntimeArchiveCredential)
	for _, credential := range projection.Authority.Credentials {
		byID[credential.ID] = credential
	}
	stale, fresh := byID[old.TokenID], byID[current.TokenID]
	if !stale.Revoked || fresh.Revoked || fresh.Project != other.Project || fresh.Channel != storage.CredentialChannelMCP ||
		fresh.AgentID != "agent" || fresh.GrantEpoch <= stale.GrantEpoch ||
		fresh.Digest != contentRef([]byte(change.NewCredential)) || !fresh.Expires.Equal(current.Expires) {
		t.Fatalf("credential authority changed in projection: stale %t, fresh %t, project %q", stale.Revoked, fresh.Revoked, fresh.Project)
	}
	wire, err := json.Marshal(projection)
	if err != nil || strings.Contains(string(wire), fresh.Digest) || strings.Contains(string(wire), change.NewCredential) {
		t.Fatalf("archive report serialized credential material: %v", err)
	}
}

func TestScyllaArchiveAuthorityKeepsDisabledAgentCredentialsRevoked(t *testing.T) {
	// given
	_, source, key, _ := runtimeFixture(t)
	ctx := t.Context()
	if err := source.RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, "agent"); err != nil {
		t.Fatal(err)
	}
	view, err := source.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}

	// when
	projection, err := ProjectRuntimeArchive(ctx, archive)

	// then
	if err != nil || len(projection.Authority.Agents) != 2 || !projection.Authority.Agents[0].Disabled ||
		len(projection.Authority.Grants) != 1 || !projection.Authority.Grants[0].Enabled {
		t.Fatalf("archive flattened Agent and grant status: %v", err)
	}
	var ownerSeen, agentSeen bool
	for _, credential := range projection.Authority.Credentials {
		switch credential.AgentID {
		case "agent":
			agentSeen = credential.Revoked && credential.Generation == 1 && credential.Project == key.Project
		case runtimeOwner:
			ownerSeen = !credential.Revoked && credential.Expires.IsZero() && credential.Generation == 0
		}
	}
	if !ownerSeen || !agentSeen {
		t.Fatal("Agent disablement or original Owner authority was not preserved")
	}
}

func TestScyllaArchiveAuthorityRejectsOrphanOrEscalatedRecords(t *testing.T) {
	// given
	_, source, key, other := runtimeFixture(t)
	ctx := t.Context()
	view, err := source.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	archive, err := view.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	token, found, err := record[runtimeCredential](ctx, view, credentialKey(testAgentBearer))
	if err != nil || !found {
		t.Fatalf("credential fixture missing: %t %v", found, err)
	}
	encoded := func(row any) []byte {
		body, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	owner, ownerPresent, err := record[runtimeCredential](ctx, view, credentialKey(testOwnerBearer))
	if err != nil || !ownerPresent {
		t.Fatalf("Owner fixture missing: %t %v", ownerPresent, err)
	}
	ownerWithExpiry := owner
	ownerWithExpiry.Expires = time.Now()
	ownerWithActivity := owner
	activityTime := view.head.committedAt
	ownerWithActivity.LastUsedAt = &activityTime
	futureActivity := token
	futureTime := activityTime.Add(time.Hour)
	futureActivity.LastUsedAt = &futureTime
	renamedOwner := runtimeAgent{Name: " "}
	invalidHome := runtimeAgent{Name: "Builder", Home: "absent", Generation: 1}
	futureAgent := runtimeAgent{Name: "Builder", Home: key.Project, Generation: 2}
	missingAgent := runtimeGrant{AgentProjectGrant: storage.AgentProjectGrant{
		Project: key.Project, Scope: "write", Enabled: true, Version: 1,
	}, CredentialEpoch: 1}
	invalidGrant := runtimeGrant{AgentProjectGrant: storage.AgentProjectGrant{
		Project: key.Project, Scope: "write", Enabled: true, Primary: true, Version: 1,
	}, CredentialEpoch: 2}
	futureEpoch, wrongProject, badChannel, badPolicy := token, token, token, token
	futureEpoch.GrantEpoch++
	wrongProject.Project = other.Project
	badChannel.Channel = "other"
	badPolicy.Policy = "invalid"
	for _, test := range []struct {
		name   string
		change Mutation
	}{
		{"orphan credential index", Mutation{Key: credentialGenerationKey("agent", 2), Value: encoded(credentialKey(testAgentBearer))}},
		{"missing credential index", Mutation{Key: credentialGenerationKey("agent", 1), Delete: true}},
		{"future grant epoch", Mutation{Key: credentialKey(testAgentBearer), Value: encoded(futureEpoch)}},
		{"foreign project grant", Mutation{Key: credentialKey(testAgentBearer), Value: encoded(wrongProject)}},
		{"invalid credential channel", Mutation{Key: credentialKey(testAgentBearer), Value: encoded(badChannel)}},
		{"invalid permission policy", Mutation{Key: credentialKey(testAgentBearer), Value: encoded(badPolicy)}},
		{"credential activity after the archived commit", Mutation{Key: credentialKey(testAgentBearer), Value: encoded(futureActivity)}},
		{"missing Owner credential", Mutation{Key: credentialKey(testOwnerBearer), Delete: true}},
		{"Owner credential assigned expiration", Mutation{Key: credentialKey(testOwnerBearer), Value: encoded(ownerWithExpiry)}},
		{"Owner credential assigned activity", Mutation{Key: credentialKey(testOwnerBearer), Value: encoded(ownerWithActivity)}},
		{"invalid Owner identity", Mutation{Key: "agent/owner", Value: encoded(renamedOwner)}},
		{"Owner credential without identity", Mutation{Key: "agent/owner", Delete: true}},
		{"Agent references absent home", Mutation{Key: "agent/agent", Value: encoded(invalidHome)}},
		{"Agent generation missing newest credential", Mutation{Key: "agent/agent", Value: encoded(futureAgent)}},
		{"grant references missing Agent", Mutation{Key: grantKey(key.Project, "missing-agent"), Value: encoded(missingAgent)}},
		{"grant epoch outpaces grant version", Mutation{Key: grantKey(key.Project, "agent"), Value: encoded(invalidGrant)}},
		{"duplicate token ID", Mutation{Key: credentialKey("fixture-duplicate-token"), Value: encoded(token)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			target := &TenantStore{db: newMemoryTenantBackend()}
			base, err := target.RestoreTenantArchive(t.Context(), archive)
			if err != nil {
				t.Fatal(err)
			}
			changed, err := base.Apply(t.Context(), []Mutation{test.change})
			if err != nil {
				t.Fatal(err)
			}
			corrupt, err := changed.ExportTenantArchive(t.Context())
			if err != nil {
				t.Fatal(err)
			}

			// when
			projection, err := ProjectRuntimeArchive(t.Context(), corrupt)

			// then
			if !errors.Is(err, ErrNodeIntegrity) || len(projection.Authority.Credentials) != 0 {
				t.Fatalf("invalid authority escaped archive validation: %v", err)
			}
		})
	}
}
