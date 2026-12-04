//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveMigrationOwnershipFencesExpiredWriter(t *testing.T) {
	if os.Getenv("MANTIS_SCYLLADB_TEST_LOOPBACK") != "1" {
		t.Fatal("ScyllaDB integration requires an explicit loopback development fixture")
	}
	ctx := t.Context()
	cfg := Config{Hosts: []string{"127.0.0.1"}, Port: 9042, DataCenter: "datacenter1",
		Keyspace: "mantis_lease_" + strings.ToLower(rand.Text()), Development: true}
	first, err := connectCatalog(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.session.Close)
	if err := first.createKeyspace(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := first.execDDL(cleanup, "DROP KEYSPACE "+first.keyspace()); err != nil {
			t.Errorf("drop isolated keyspace: %v", err)
		}
	})
	if err := first.applyCatalogDDL(ctx, ownershipDDL); err != nil {
		t.Fatal(err)
	}
	peer, err := connectCatalog(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.session.Close)
	firstLease, peerLease := migrationLeaseCoordinator{db: first}, migrationLeaseCoordinator{db: peer}
	one := migrationOwner{instance: "fixture-a", batch: "batch-a"}
	two := migrationOwner{instance: "fixture-b", batch: "batch-b"}
	version, digest := 1, catalogMigrations[0].digest()
	ddl, err := catalogMigrations[0].statements()
	if err != nil {
		t.Fatal(err)
	}
	if err := first.applyCatalogDDL(ctx, ddl[0]); err != nil {
		t.Fatal(err)
	}
	if got, err := firstLease.claimMigration(ctx, version, digest, one); err != nil || got != migrationAcquired {
		t.Fatalf("first attempt: %v, %v", got, err)
	}
	if err := first.prepare(ctx, version, digest); err != nil {
		t.Fatal(err)
	}
	if got, err := firstLease.claimMigration(ctx, version, digest, one); err != nil || got != migrationAcquired {
		t.Fatalf("owner could not reconcile its original attempt: %v, %v", got, err)
	}
	if got, err := peerLease.claimMigration(ctx, version, digest, two); err != nil || got != migrationBusy {
		t.Fatalf("live owner allowed another migrator: %v, %v", got, err)
	}
	if err := peerLease.renewMigration(ctx, version, digest, two); !errors.Is(err, errMigrationOwnership) {
		t.Fatalf("peer could renew another owner's lease: %v", err)
	}
	if err := firstLease.finishMigration(ctx, version, digest, one, preparedState); !errors.Is(err, errMigrationOwnership) {
		t.Fatalf("invalid terminal state accepted: %v", err)
	}
	serverNow, err := first.leaseTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := first.session.QueryWithContext(ctx, "UPDATE "+first.keyspace()+`.schema_migration_ownership SET lease_until = ? WHERE version = ?`,
		serverNow.Add(150*time.Millisecond), version).Exec(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	if err := firstLease.renewMigration(ctx, version, digest, one); err == nil {
		t.Fatal("expired owner renewed its lease before takeover")
	}
	if err := firstLease.finishMigration(ctx, version, digest, one, appliedState); err == nil {
		t.Fatal("expired owner published a terminal migration result before takeover")
	}
	if got, err := peerLease.claimMigration(ctx, version, digest, two); err != nil || got != migrationAcquired {
		t.Fatalf("expired lease could not be acquired: %v, %v", got, err)
	}
	if err := firstLease.finishMigration(ctx, version, digest, one, appliedState); err == nil {
		t.Fatal("expired owner published a terminal migration result")
	}
	for _, command := range ddl[1:] {
		if err := peer.applyCatalogDDL(ctx, command); err != nil {
			t.Fatal(err)
		}
	}
	if err := peerLease.finishMigration(ctx, version, digest, two, appliedState); err != nil {
		t.Fatal(err)
	}
	if err := peerLease.finishMigration(ctx, version, digest, two, appliedState); err != nil {
		t.Fatalf("terminal replay was not idempotent: %v", err)
	}
	if got, err := firstLease.claimMigration(ctx, version, digest, one); err != nil || got != migrationComplete {
		t.Fatalf("completed migration was reopened: %v, %v", got, err)
	}
	if _, err := firstLease.claimMigration(ctx, version, "altered", one); err == nil {
		t.Fatal("migration ownership accepted a different digest")
	}
	result, err := first.readMigrationOwnership(ctx, version, digest)
	if err != nil || len(result.attempts) != 2 || result.attempts[0].State != "interrupted" || result.attempts[1].State != appliedState {
		t.Fatalf("persisted ownership audit: %+v, %v", result, err)
	}
	otherVersion, otherDigest := 2, catalogMigrations[1].digest()
	if got, err := firstLease.claimMigration(ctx, otherVersion, otherDigest, one); err != nil || got != migrationAcquired {
		t.Fatalf("could not start next version: %v, %v", got, err)
	}
	failedDDL := errors.New("fixture DDL failure")
	record := storage.MigrationRecord{Version: otherVersion, SHA256: otherDigest}
	if err := (&Schema{ownership: &firstLease}).failMigration(ctx, record, one, failedDDL); !errors.Is(err, failedDDL) {
		t.Fatalf("migration error lost its original cause: %v", err)
	}
	if _, err := firstLease.claimMigration(ctx, otherVersion, otherDigest, one); !errors.Is(err, errMigrationOwnership) {
		t.Fatalf("failed attempt ID was reused: %v", err)
	}
	// A third initializer can reconcile completed DDL before its legacy ledger seal and retry a failed next stage.
	third, err := OpenSchema(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := third.Close(); err != nil {
			t.Error(err)
		}
	})
	status, err := third.Migrate(ctx)
	if err != nil || status.Version != catalogVersion || status.History[0].BatchID != two.batch || len(status.Attempts) != catalogVersion+2 {
		t.Fatalf("reconciled legacy history: %+v, %v", status, err)
	}
	if status.Attempts[2].State != migrationFailed || status.Attempts[3].State != appliedState {
		t.Fatalf("failed attempt was lost during retry: %+v", status.Attempts)
	}
}
