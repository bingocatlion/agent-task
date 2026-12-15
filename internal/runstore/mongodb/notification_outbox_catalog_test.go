// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoNotificationOutboxRequiresExplicitV14Upgrade(t *testing.T) {
	ctx, db := testDatabase(t, nil)
	plans, err := readMigrations()
	if err != nil {
		t.Fatal(err)
	}
	const prior = 13
	if err := installMigrations(ctx, db, plans[:prior]); err != nil {
		t.Fatal(err)
	}
	before, err := readHistory(ctx, db, plans)
	if err != nil || len(before) != prior {
		t.Fatalf("read v13 history: versions=%d error=%v", len(before), err)
	}
	manifest := plans[prior]
	if stores, audit, err := OpenExecutionStores(ctx, db, nil); err == nil || stores != nil || audit.Version != prior || audit.TargetVersion != len(plans) ||
		len(audit.Pending) != len(plans)-prior || audit.Pending[0].Version != 14 || audit.Pending[0].Filename != manifest.record.Filename ||
		audit.Pending[0].SHA256 != manifest.record.SHA256 || audit.Pending[0].Applied != "" {
		t.Fatalf("runtime failed to require the audited v14 upgrade: %+v %v", audit, err)
	}
	filter := bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: bson.A{notificationDeliveries, notificationActions}}}}}
	if names, err := db.ListCollectionNames(ctx, filter); err != nil || len(names) != 0 {
		t.Fatalf("runtime open provisioned notification collections: %v %v", names, err)
	}

	// Record an existing fixed run as a v13 writer would have done, without
	// evaluating its historic approval event against today's outbox planner.
	legacy := &RunsRepo{db: db}
	run := createExecutionNotificationRun(t, ctx, legacy, domain.NotificationBot{ID: "historic-notification-bot"}, "pre-outbox-run")
	waiting := waitingNotificationRun(run)
	if _, err := transaction(ctx, db.Client(), func(ctx context.Context) (struct{}, error) {
		var snapshot runSnapshot
		if err := legacy.lockRun(ctx, run.ID, nil, &snapshot); err != nil {
			return struct{}{}, err
		}
		entries := db.Collection(runEntries)
		if _, err := upsertNodes(ctx, entries, run.ID, snapshot.NodeCount, waiting.Nodes); err != nil {
			return struct{}{}, err
		}
		count, err := appendEvents(ctx, entries, run.ID, snapshot.EventCount, waiting.Events)
		if err != nil {
			return struct{}{}, err
		}
		return struct{}{}, legacy.writeSnapshot(ctx, waiting, bson.D{{Key: "event_count", Value: count}})
	}); err != nil {
		t.Fatal(err)
	}

	upgraded, err := ApplyExecutionCatalog(ctx, db, false)
	if err != nil || upgraded.Version != len(plans) || len(upgraded.Pending) != 0 {
		t.Fatalf("explicit v14 catalog upgrade: %+v %v", upgraded, err)
	}
	after, err := readHistory(ctx, db, plans)
	if err != nil || len(after) != len(plans) || !slices.Equal(before, after[:prior]) || after[prior].Version != 14 ||
		after[prior].Filename != manifest.record.Filename || after[prior].SHA256 != manifest.record.SHA256 || after[prior].AppliedAt.IsZero() {
		t.Fatalf("v14 audit did not preserve prior records and append its checksum: %v", err)
	}
	if err := auditCatalog(ctx, db, manifest.catalog, 14); err != nil {
		t.Fatalf("outbox, action receipts or recipient/index catalog missing: %v", err)
	}
	stores, _, err := OpenExecutionStores(ctx, db, nil)
	if err != nil || stores.Notifications == nil {
		t.Fatalf("open execution stores after explicit upgrade: %v", err)
	}
	stored, found := stores.Runs.RunState(run.ID)
	if !found || stored.Status != waiting.Status || !slices.Equal(stored.Events, waiting.Events) || stored.Nodes["build"].Status != "waiting_approval" {
		t.Fatal("notification migration rewrote the historical workflow")
	}
	for _, collection := range []string{notificationDeliveries, notificationActions} {
		requireCount(t, ctx, db.Collection(collection), bson.D{}, 0)
	}
	if _, err := ApplyExecutionCatalog(ctx, db, false); err != nil {
		t.Fatal(err)
	}
	replayed, err := readHistory(ctx, db, plans)
	if err != nil || !slices.Equal(after, replayed) {
		t.Fatalf("repeating upgrade changed the initially applied audit: %v", err)
	}
	if err := db.Collection(notificationDeliveries).Indexes().DropOne(ctx, "notification_delivery_due"); err != nil {
		t.Fatal(err)
	}
	if _, _, err := OpenExecutionStores(ctx, db, nil); err == nil || !strings.Contains(err.Error(), "notification_delivery_due") {
		t.Fatalf("runtime accepted drift in the audited delivery index: %v", err)
	}
}
