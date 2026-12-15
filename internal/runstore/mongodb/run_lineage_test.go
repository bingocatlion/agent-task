// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoRunLineageExplicitUpgradeAndDetachedChildren(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const priorVersion = 10
	if err := installMigrations(ctx, db, plans[:priorVersion]); err != nil {
		t.Fatal(err)
	}
	prior, err := readHistory(ctx, db, plans)
	if err != nil || len(prior) != priorVersion {
		t.Fatalf("pre-upgrade ledger: rows=%d error=%v", len(prior), err)
	}
	store := &RunsRepo{db: db}
	const project = "lineage-fixture-project"
	parent := domain.Run{ID: "parent", Kind: "workflow", Status: "succeeded", CreatedAt: time.Now(),
		ExecutionContext: domain.TelemetryContext{ProjectID: project},
		Nodes:            map[string]*domain.NodeRun{"review": {NodeID: "review", Status: "succeeded"}}}
	child := domain.Run{ID: "detached-child", Kind: "workflow", Status: "failed", CreatedAt: time.Now(),
		ExecutionContext: domain.TelemetryContext{ProjectID: project, ParentRunID: parent.ID}}
	grandchild := domain.Run{ID: "grandchild", Kind: "workflow", Status: "failed", CreatedAt: time.Now(),
		ExecutionContext: domain.TelemetryContext{ProjectID: project, ParentRunID: child.ID}}
	for _, run := range []domain.Run{parent, child, grandchild} {
		if err := store.insertRun(ctx, run, ""); err != nil {
			t.Fatal(err)
		}
	}
	snapshots := db.Collection(runSnapshots)
	unset := bson.D{{Key: "$unset", Value: bson.D{{Key: "parent_run_id", Value: ""}}}}
	if _, err := snapshots.UpdateMany(ctx, bson.D{}, unset); err != nil {
		t.Fatal(err)
	}
	broken := setFields(bson.D{{Key: "payload", Value: []byte("invalid fixture payload")}})
	if _, err := snapshots.UpdateOne(ctx, idFilter(grandchild.ID), broken); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err == nil {
		t.Fatal("invalid lineage source did not block migration")
	}
	if audit, err := readHistory(ctx, db, plans); err != nil || !slices.Equal(audit, prior) {
		t.Fatalf("failed migration rewrote audited history: count=%d error=%v", len(audit), err)
	}
	hdr, err := encodeRunHeader(grandchild)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := snapshots.UpdateOne(ctx, idFilter(grandchild.ID), setFields(bson.D{{Key: "payload", Value: hdr}})); err != nil {
		t.Fatal(err)
	}
	if err := InstallDispatchCatalog(ctx, db); err != nil {
		t.Fatal(err)
	}
	store, err = OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	latest, err := readHistory(ctx, db, plans)
	if err != nil || len(latest) != len(plans) || !slices.Equal(prior, latest[:priorVersion]) || latest[priorVersion].Version != 11 {
		t.Fatalf("upgraded history did not preserve v10 receipts: count=%d error=%v", len(latest), err)
	}
	if got, err := store.DispatchChildRunIDs(parent.ID); err != nil || !slices.Equal(got, []string{child.ID}) {
		t.Fatalf("detached child projection: ids=%v error=%v", got, err)
	}
	if got, err := store.DispatchChildRunIDs(child.ID); err != nil || !slices.Equal(got, []string{grandchild.ID}) {
		t.Fatalf("descendant projection: ids=%v error=%v", got, err)
	}
	if got, err := store.DispatchChildRunIDs(""); err != nil || len(got) != 0 {
		t.Fatalf("empty parent matched root runs: ids=%v error=%v", got, err)
	}
	entry := dispatchCommand{ID: dispatchID{ProjectID: project, Key: "lineage-dispatch"}, RunID: parent.ID, Fingerprint: "fixture"}
	if _, err := db.Collection(dispatchCommands).InsertOne(ctx, entry); err != nil {
		t.Fatal(err)
	}
	if err := store.RequireRunRestartable(grandchild.ID); !errors.Is(err, runstore.ErrRunDispatchClosed) {
		t.Fatalf("detached descendant bypassed original dispatch closure: %v", err)
	}
}
