// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_return_integration

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
)

// The paired PostgreSQL TLS fixture verifies and seals this target before the
// test adds a driver failpoint. A peer verifies actual committed authority.
func TestMongoReturnActivationRecoversMajorityCommit(t *testing.T) {
	ctx, done := context.WithTimeout(t.Context(), 45*time.Second)
	defer done()
	database, uri := os.Getenv("MANTIS_MONGODB_DATABASE"), os.Getenv("MANTIS_MONGODB_URI")
	if database != "mantis_return_seal_a" && database != "mantis_return_seal_b" {
		t.Fatal("MongoDB activation requires the dedicated return fixture")
	}
	config, err := mongoClientOptions(uri)
	if err != nil || config.TLSConfig == nil || len(config.Hosts) != 3 {
		t.Fatal("MongoDB activation requires the three-member TLS fixture")
	}
	for _, host := range config.Hosts {
		if !loopbackEndpoint(host) {
			t.Fatal("MongoDB activation fixture requires loopback members")
		}
	}

	var ready storage.MongoReturnReady
	var seal storage.ReturnSeal
	if json.Unmarshal([]byte(os.Getenv("MANTIS_TEST_MONGO_RETURN_READY")), &ready) != nil ||
		json.Unmarshal([]byte(os.Getenv("MANTIS_TEST_MONGO_RETURN_SEAL")), &seal) != nil ||
		ready.Format != storage.MongoReturnReadyFormat || ready.Reservation.Tenant != "postgres-return-seal" {
		t.Fatal("load the staged destination and sealed PostgreSQL coordinates first")
	}
	r := ready.Reservation
	expected := storage.CutoverReturn{Tenant: r.Tenant, TargetID: r.PostgresTargetID, CutoverID: r.ReturnID, Epoch: r.ReturnEpoch}

	peer, err := OpenWithOptions(ctx, uri, database, Options{
		ContentKeyFile: os.Getenv("MANTIS_CONTENT_KEY_FILE"),
		GraphBlobDir:   os.Getenv("MANTIS_GRAPH_BLOB_DIR"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(ctx, peer.db.Client())

	const testApp = "mantis-mongo-return-commit-fixture"
	var advanced bool
	var advanceErr error
	later := storage.ProjectKey{Tenant: r.Tenant, Project: "after-activation-commit"}
	config.SetAppName(testApp).SetMonitor(&event.CommandMonitor{Succeeded: func(_ context.Context, cmd *event.CommandSucceededEvent) {
		if cmd.CommandName == "commitTransaction" && cmd.Reply.Lookup("writeConcernError").Type != 0 {
			advanced = true
			_, advanceErr = peer.CreateRuntimeProject(ctx, later, os.Getenv("MANTIS_OWNER_TOKEN"), "done")
		}
	}})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(ctx, client)
	writer := *peer
	writer.db = client.Database(database, options.Database().
		SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
	admin := peer.db.Client().Database("admin")
	failCommit := func(reply bson.E) func() {
		t.Helper()
		rule := bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "appName", Value: testApp},
			{Key: "errorLabels", Value: bson.A{"UnknownTransactionCommitResult"}}, reply}
		var start struct{ Count int64 }
		err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"},
			{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: rule}}).Decode(&start)
		if err != nil {
			t.Fatal(err)
		}
		return func() {
			t.Helper()
			var end struct{ Count int64 }
			err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"},
				{Key: "mode", Value: "off"}}).Decode(&end)
			if err != nil || end.Count != start.Count+1 {
				t.Fatalf("expected exactly one activation commit failure, got %d (%v)", end.Count-start.Count, err)
			}
		}
	}
	activate := func() (storage.MongoReturnActivation, error) {
		return writer.ActivatePostgresReturnTarget(ctx, expected, r.TargetID, seal,
			func(context.Context) (storage.MongoReturnReady, error) { return ready, nil })
	}

	stop := failCommit(bson.E{Key: "errorCode", Value: 50})
	unconfirmed, err := activate()
	stop()
	var fault *storage.TaskClaimError
	if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" || unconfirmed.WriteEpoch != 0 {
		t.Fatalf("interrupted activation confirmed a write without a receipt: epoch %d (%v)", unconfirmed.WriteEpoch, err)
	}
	if active, err := peer.readMongoReturnActivation(ctx); err != nil || active != nil {
		t.Fatalf("interrupted activation left a receipt: %v", err)
	}
	admitted, err := peer.db.Collection(tenantWriteCollection).CountDocuments(ctx,
		bson.D{{Key: "_id.tenant", Value: r.Tenant}, {Key: "phase", Value: tenantWriteOpen}})
	if err != nil || admitted != 0 {
		t.Fatalf("interrupted activation opened %d write lanes (%v)", admitted, err)
	}

	stop = failCommit(bson.E{Key: "writeConcernError", Value: bson.D{
		{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the committed activation reply"},
	}})
	confirmed, err := activate()
	stop()
	if !advanced || advanceErr != nil {
		t.Fatalf("the peer did not commit fresh work after activation: %v", advanceErr)
	}
	persisted, readErr := peer.readMongoReturnActivation(ctx)
	if readErr != nil || persisted == nil || persisted.WriteEpoch != r.ReturnEpoch+1 {
		t.Fatalf("the peer did not find the original committed activation: %v", readErr)
	}
	if err != nil || confirmed != *persisted {
		t.Fatalf("activation did not recover the majority receipt: epoch %d (%v)", confirmed.WriteEpoch, err)
	}
	t.Log("MongoDB recovered the committed activation after reply loss and preserved the peer's new write")
}
