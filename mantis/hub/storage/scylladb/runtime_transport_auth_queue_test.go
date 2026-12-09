// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

type transportAuthMovingHeadFixture struct {
	*quorumBatchFixture
	afterRead func()
}

func (db *transportAuthMovingHeadFixture) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	rows, err := db.quorumBatchFixture.readNodes(ctx, tenant, refs)
	if fn := db.afterRead; fn != nil && err == nil {
		db.afterRead = nil
		fn()
	}
	return rows, err
}

func TestScyllaTransportAuthCohortUsesCurrentHeadAndEachChannel(t *testing.T) {
	store, memory, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	peer := &TenantStore{db: store.db}
	scoped := storage.RuntimeCredentialChange{
		Tenant: key.Tenant, Project: key.Project, AgentID: "agent", OwnerCredential: testOwnerBearer,
		NewCredential: "cohort-test-mcp-credential", Channel: storage.CredentialChannelMCP, Lifetime: time.Hour,
	}
	if _, err := peer.IssueRuntimeCredential(ctx, scoped); err != nil {
		t.Fatal(err)
	}
	db := &transportAuthMovingHeadFixture{quorumBatchFixture: &quorumBatchFixture{
		nativeMutationProtectionFixture: nativeMutationProtectionFixture{protectionTestBackend: memory, group: t.Name()},
	}}
	store.db = db
	rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	calls := []transportAuthRequest{
		{ctx: rest, key: credentialKey(testOwnerBearer)},
		{ctx: mcp, key: credentialKey(scoped.NewCredential)},
		{ctx: rest, key: credentialKey(scoped.NewCredential)},
		{ctx: rest, key: credentialKey("unknown-credential")},
	}

	first := store.readTransportAuthCohort(key.Tenant, calls)
	if !first[0].checked || first[0].err != nil || !first[0].actor.Owner ||
		!first[1].checked || first[1].err != nil || first[1].actor.ID != "agent" || first[1].actor.Project != key.Project {
		t.Fatalf("transport read lost valid authorities: %+v", first)
	}
	if !first[2].checked || !first[3].checked || first[2].actor.ID != "" || first[3].actor.ID != "" {
		t.Fatalf("transport read did not isolate rejected credentials: %+v", first)
	}
	assertRuntimeFault(t, first[2].err, "FORBIDDEN")
	assertRuntimeFault(t, first[3].err, "UNAUTHORIZED")

	db.afterRead = func() {
		if err := peer.RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, "agent"); err != nil {
			t.Fatal(err)
		}
	}
	for _, result := range store.readTransportAuthCohort(key.Tenant, calls) {
		if result.checked || result.actor.ID != "" {
			t.Fatalf("changed head exposed a result from the obsolete view: %+v", result)
		}
	}
	_, err := store.AuthenticateRuntime(WithTaskCreationTransportAuthentication(mcp), key.Tenant, scoped.NewCredential)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
}
