//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"
)

type interruptedTransportRead struct {
	*cqlCatalog
	afterRead func()
}

func (db *interruptedTransportRead) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	body, err := db.cqlCatalog.readNode(ctx, tenant, ref)
	if hook := db.afterRead; err == nil && hook != nil {
		db.afterRead = nil
		hook()
	}
	return body, err
}

func TestLiveScyllaTenantTransportAuthenticationValidatesFreshAuthority(t *testing.T) {
	catalog, hub, peer := liveRuntimeRaceStores(t)
	key, _ := setupRuntimeFixture(t, hub)
	ctx := t.Context()
	db := &interruptedTransportRead{cqlCatalog: catalog.cqlCatalog}
	hub.db = db

	before, err := hub.tenantProtection(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if actor, err := hub.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer); err != nil ||
		actor.ID != "agent" || actor.Project != key.Project || actor.Scope != "write" {
		t.Fatalf("could not authenticate the active Agent: %+v (%v)", actor, err)
	}
	after, err := hub.tenantProtection(ctx, key.Tenant)
	if err != nil || after.Revision != before.Revision || len(after.Pins) != 0 {
		t.Fatalf("stable transport authentication changed protection state: %+v (%v)", after, err)
	}

	sweep, err := peer.BeginTenantCollection(ctx, key.Tenant, "transport-maintenance", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := peer.EndTenantCollection(context.Background(), sweep); err != nil && !errors.Is(err, ErrCollectionFenceLost) {
			t.Error(err)
		}
	})
	if _, err := hub.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("authentication bypassed the active collection fence: %v", err)
	}
	if err := peer.EndTenantCollection(ctx, sweep); err != nil {
		t.Fatal(err)
	}

	db.afterRead = func() {
		if err := peer.RevokeRuntimeAgent(ctx, key.Tenant, testOwnerBearer, "agent"); err != nil {
			t.Fatal(err)
		}
	}
	actor, err := hub.AuthenticateRuntime(ctx, key.Tenant, testAgentBearer)
	assertRuntimeFault(t, err, "UNAUTHORIZED")
	if db.afterRead != nil || actor.ID != "" {
		t.Fatalf("authentication returned authority from the superseded root: %+v", actor)
	}
}
