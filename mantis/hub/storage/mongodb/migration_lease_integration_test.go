//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoMigrationLeaseRecordsInstanceAndAttempt(t *testing.T) {
	uri := os.Getenv("MANTIS_MONGODB_TEST_URI")
	if uri == "" {
		t.Fatal("set MANTIS_MONGODB_TEST_URI to an isolated MongoDB replica set")
	}
	store := newMongoRestoreFixture(t, uri)
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}

	status, err := store.migrateCatalogs(t.Context(), plans[:1])

	if err != nil || status.Version != 1 || len(status.Attempts) != 1 || len(status.Recorded) != 1 {
		t.Fatalf("migration did not persist its attempt: %+v (%v)", status, err)
	}
	attempt := status.Attempts[0]
	seal := status.Recorded[0]
	if attempt.Version != 1 || attempt.InstanceID == "" || attempt.BatchID == "" || attempt.State != "applied" ||
		attempt.StartedAt == "" || attempt.FinishedAt == "" || seal.InstanceID != attempt.InstanceID || seal.BatchID != attempt.BatchID {
		t.Fatalf("migration seal was not bound to the attempt: %+v, %+v", attempt, seal)
	}
	repeated, err := store.migrateCatalogs(t.Context(), plans[:1])
	if err != nil || !slices.Equal(repeated.Attempts, status.Attempts) || len(repeated.Recorded) != 0 {
		t.Fatalf("idempotent upgrade wrote another audit attempt: %+v (%v)", repeated, err)
	}
}

func TestMongoMigrationLeaseTakesOverAndFencesFormerOwner(t *testing.T) {
	uri := os.Getenv("MANTIS_MONGODB_TEST_URI")
	if uri == "" {
		t.Fatal("set MANTIS_MONGODB_TEST_URI to an isolated MongoDB replica set")
	}
	ctx := t.Context()
	first := newMongoRestoreFixture(t, uri)
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	plan := plans[0]
	if err := first.ensureCollection(ctx, plan.Ledger, true); err != nil {
		t.Fatal(err)
	}
	if _, err := first.db.Collection(ledgerCollection).InsertOne(ctx, ledgerRecord{
		Version: 1, SHA256: plan.Digest, State: preparedState, PreparedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatal(err)
	}
	abandoned := newCatalogLease(plan, "interrupted-host")
	if claimed, err := first.claimCatalogLease(ctx, abandoned, 3*time.Second); !claimed || err != nil {
		t.Fatalf("failed to acquire the initial migration reservation: %t (%v)", claimed, err)
	}
	if err := first.ensureCollection(ctx, plan.Collections[0], true); err != nil {
		t.Fatal(err)
	}
	retrying, err := OpenWithOptions(ctx, uri, first.db.Name(), Options{InstanceID: "recovery-host"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = retrying.Close(ctx) }()
	if claimed, err := retrying.claimCatalogLease(ctx, newCatalogLease(plan, "recovery-host"), catalogLeaseDuration); claimed || err != nil {
		t.Fatalf("a second worker displaced a valid owner: %t (%v)", claimed, err)
	}
	pending, err := retrying.auditCatalog(ctx, plans[:1])
	if err != nil || len(pending.Attempts) != 1 || pending.Attempts[0].InstanceID != abandoned.owner ||
		pending.Attempts[0].State != migrationRunning || pending.Attempts[0].LeaseUntil == "" {
		t.Fatalf("a read-only audit did not show the active owner and deadline: %+v (%v)", pending, err)
	}

	// The original writer leaves after one piece of additive DDL and stops renewing.
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	final, err := retrying.migrateCatalogs(wait, plans[:1])

	if err != nil || final.Version != 1 || len(final.Attempts) != 2 {
		t.Fatalf("the second writer did not recover the interrupted catalog: %+v (%v)", final, err)
	}
	if final.Attempts[0].BatchID != abandoned.batch || final.Attempts[0].State != migrationInterrupted ||
		final.Attempts[1].InstanceID != "recovery-host" || final.Attempts[1].State != appliedState {
		t.Fatalf("takeover lost or replaced the earlier attempt: %+v", final.Attempts)
	}
	if sealed, err := first.closeCatalogLease(ctx, abandoned, appliedState); sealed || err != nil {
		t.Fatalf("the abandoned writer was able to seal: %t (%v)", sealed, err)
	}
}

func TestMongoMigrationLeaseHeartbeatRenewsAndStopsAfterLoss(t *testing.T) {
	uri := os.Getenv("MANTIS_MONGODB_TEST_URI")
	if uri == "" {
		t.Fatal("set MANTIS_MONGODB_TEST_URI to an isolated MongoDB replica set")
	}
	store := newMongoRestoreFixture(t, uri)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	plan := plans[0]
	if err := store.ensureCollection(ctx, plan.Ledger, true); err != nil {
		t.Fatal(err)
	}
	ledger := store.db.Collection(ledgerCollection)
	if _, err := ledger.InsertOne(ctx, ledgerRecord{Version: 1, SHA256: plan.Digest, State: preparedState, PreparedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	lease := newCatalogLease(plan, "heartbeat-owner")
	const duration = 2 * time.Second
	if claimed, err := store.claimCatalogLease(ctx, lease, duration); !claimed || err != nil {
		t.Fatalf("initial lease was not acquired: %t (%v)", claimed, err)
	}
	pending, err := store.auditCatalog(ctx, plans[:1])
	if err != nil || len(pending.Attempts) != 1 {
		t.Fatalf("initial ownership was not visible: %+v (%v)", pending, err)
	}
	renewed := false
	err = store.withCatalogLease(ctx, lease, duration, 50*time.Millisecond, func(active context.Context) error {
		for !renewed {
			stage, err := store.auditCatalog(active, plans[:1])
			if err != nil {
				return err
			}
			renewed = stage.Attempts[0].LeaseUntil != pending.Attempts[0].LeaseUntil
			if !renewed {
				time.Sleep(20 * time.Millisecond)
			}
		}
		// Simulate loss of ownership while the individual DDL is still running.
		if _, err := ledger.UpdateOne(active, lease.prepared(), bson.D{
			{Key: "$set", Value: bson.D{{Key: "migration_lock.until", Value: time.Unix(0, 0).UTC()}}},
		}); err != nil {
			return err
		}
		<-active.Done()
		return active.Err()
	})
	if !renewed || err == nil || !strings.Contains(err.Error(), "no longer owned") {
		t.Fatalf("heartbeat did not extend the lease and cancel work after ownership changed: %t (%v)", renewed, err)
	}
}

func TestMongoMigrationLeaseRetainsFailedAttemptBeforeCorrectedRetry(t *testing.T) {
	uri := os.Getenv("MANTIS_MONGODB_TEST_URI")
	if uri == "" {
		t.Fatal("set MANTIS_MONGODB_TEST_URI to an isolated MongoDB replica set")
	}
	store := newMongoRestoreFixture(t, uri)
	ctx := t.Context()
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	projects := store.db.Collection(projectCollection)
	if _, err := projects.InsertOne(ctx, bson.M{"_id": "bad prototype record"}); err != nil {
		t.Fatal(err)
	}
	if _, err := store.migrateCatalogs(ctx, plans[:1]); err == nil {
		t.Fatal("migration accepted a prototype record that fails validation")
	}
	failed, err := store.auditCatalog(ctx, plans[:1])
	if err != nil || failed.Version != 0 || len(failed.Attempts) != 1 || failed.Attempts[0].State != migrationFailed ||
		failed.Attempts[0].FinishedAt == "" || failed.Attempts[0].LeaseUntil != "" {
		t.Fatalf("unsuccessful DDL did not release ownership and leave a receipt: %+v (%v)", failed, err)
	}
	if _, err := projects.DeleteOne(ctx, bson.M{"_id": "bad prototype record"}); err != nil {
		t.Fatal(err)
	}
	retried, err := store.migrateCatalogs(ctx, plans[:1])
	if err != nil || len(retried.Attempts) != 2 || retried.Attempts[0] != failed.Attempts[0] || retried.Attempts[1].State != appliedState {
		t.Fatalf("retry did not keep the failed attempt unchanged: %+v (%v)", retried, err)
	}
}

func TestMongoMigrationLeaseCLISerializesConcurrentInitialization(t *testing.T) {
	uri, binary := os.Getenv("MANTIS_MONGODB_TEST_URI"), os.Getenv("MANTIS_MONGODB_TEST_HUB_BINARY")
	if uri == "" || binary == "" {
		t.Fatal("set MANTIS_MONGODB_TEST_URI and MANTIS_MONGODB_TEST_HUB_BINARY")
	}
	store := newMongoRestoreFixture(t, uri)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	start := func(instance string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, binary, "init", "-driver", "mongodb")
		cmd.Env = append(os.Environ(), "MANTIS_MONGODB_URI="+uri, "MANTIS_MONGODB_DATABASE="+store.db.Name(), "MANTIS_INSTANCE_ID="+instance)
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd
	}
	first, second := start("concurrent-first"), start("concurrent-second")
	err1, err2 := first.Wait(), second.Wait()
	if err1 != nil || err2 != nil {
		t.Fatalf("concurrent initializations did not both finish: %v, %v", err1, err2)
	}
	status, err := store.Audit(ctx)
	if err != nil || status.Version != status.TargetVersion || len(status.Attempts) != status.Version {
		t.Fatalf("concurrent processes created duplicate or missing attempts: %+v (%v)", status, err)
	}
	for i, attempt := range status.Attempts {
		if !strings.HasPrefix(attempt.InstanceID, "concurrent-") || attempt.Version != i+1 || attempt.State != appliedState ||
			status.History[i].BatchID != attempt.BatchID {
			t.Fatalf("unexpected persisted CLI ownership: %+v, %+v", attempt, status.History[i])
		}
	}
}
