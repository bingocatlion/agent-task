// SPDX-License-Identifier: GPL-3.0-only
//go:build mongodb_return_integration

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/postgres"
)

// The paired PostgreSQL TLS fixture verifies and seals this target before the
// test adds a driver failpoint. A peer verifies actual committed authority.
func TestMongoReturnActivationRecoversMajorityCommit(t *testing.T) {
	ctx, done := context.WithTimeout(t.Context(), 45*time.Second)
	defer done()
	database, uri, config := mongoReturnCommitFixture(t)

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
	activate := func() (storage.MongoReturnActivation, error) {
		return writer.ActivatePostgresReturnTarget(ctx, expected, r.TargetID, seal,
			func(context.Context) (storage.MongoReturnReady, error) { return ready, nil })
	}

	stop := failMongoReturnCommit(t, ctx, peer.db.Client().Database("admin"), testApp, bson.E{Key: "errorCode", Value: 50})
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

	stop = failMongoReturnCommit(t, ctx, peer.db.Client().Database("admin"), testApp, bson.E{Key: "writeConcernError", Value: bson.D{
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

func mongoReturnCommitFixture(t *testing.T) (string, string, *options.ClientOptions) {
	t.Helper()
	database, uri := os.Getenv("MANTIS_MONGODB_DATABASE"), os.Getenv("MANTIS_MONGODB_URI")
	if database != "mantis_return_seal_a" && database != "mantis_return_seal_b" {
		t.Fatal("MongoDB return requires the dedicated return fixture")
	}
	config, err := mongoClientOptions(uri)
	if err != nil || config.TLSConfig == nil || len(config.Hosts) != 3 {
		t.Fatal("MongoDB return requires the three-member TLS fixture")
	}
	for _, host := range config.Hosts {
		if !loopbackEndpoint(host) {
			t.Fatal("MongoDB return fixture requires loopback members")
		}
	}

	return database, uri, config
}

func failMongoReturnCommit(t *testing.T, ctx context.Context, admin *mongo.Database, app string, reply bson.E) func() {
	t.Helper()
	rule := bson.D{{Key: "failCommands", Value: bson.A{"commitTransaction"}}, {Key: "appName", Value: app},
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
			t.Fatalf("expected exactly one return commit failure, got %d (%v)", end.Count-start.Count, err)
		}
	}
}

func TestMongoReturnStagingRecoversMajorityCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	database, uri, config := mongoReturnCommitFixture(t)
	var source storage.MongoReturnSource
	if json.Unmarshal([]byte(os.Getenv("MANTIS_TEST_MONGO_RETURN_SOURCE")), &source) != nil ||
		source.Format != storage.MongoReturnSourceFormat || source.PostgresReturn.Tenant != "postgres-return-seal" {
		t.Fatal("load the frozen PostgreSQL fixture first")
	}
	peer, err := OpenWithOptions(ctx, uri, database, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer disconnectMongo(ctx, peer.db.Client())
	const testApp = "mantis-mongo-return-stage-fixture"
	var priorRevision int64
	var witnessErr error
	config.SetAppName(testApp).SetMonitor(&event.CommandMonitor{Succeeded: func(_ context.Context, cmd *event.CommandSucceededEvent) {
		if cmd.CommandName == "commitTransaction" && cmd.Reply.Lookup("writeConcernError").Type != 0 {
			witnessErr = waitForMongoCommitWitness(ctx, func(ctx context.Context) (bool, error) {
				gate, err := peer.readMongoReturnGate(ctx)
				return gate.Revision > priorRevision, err
			})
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
	schema, err := postgres.Open(ctx, os.Getenv("MANTIS_POSTGRES_DSN"), postgres.Options{
		ContentKeyFile: os.Getenv("MANTIS_CONTENT_KEY_FILE"),
		GraphBlobDir:   os.Getenv("MANTIS_TEST_POSTGRES_GRAPH_BLOB_DIR"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = schema.Close() }()

	err = schema.WithVerifiedMongoReturnCore(ctx, source.PostgresReturn, os.Getenv("MANTIS_OWNER_TOKEN"), source.SourceSHA256,
		func(ctx context.Context, core storage.MongoReturnCore) error {
			admin := peer.db.Client().Database("admin")
			withoutCommit := bson.E{Key: "errorCode", Value: 50}
			lostReply := bson.E{Key: "writeConcernError", Value: bson.D{
				{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the committed stage reply"},
			}}
			readGate := func(t *testing.T) mongoReturnGate {
				t.Helper()
				gate, err := peer.readMongoReturnGate(ctx)
				if err != nil {
					t.Fatal(err)
				}
				return gate
			}
			assertUnknown := func(t *testing.T, err error) {
				t.Helper()
				var fault *storage.TaskClaimError
				if !errors.As(err, &fault) || fault.Code != "COMMIT_UNKNOWN" {
					t.Fatalf("expected COMMIT_UNKNOWN, got %v", err)
				}
			}
			t.Run("reservation", func(t *testing.T) {
				stop := failMongoReturnCommit(t, ctx, admin, testApp, withoutCommit)
				unconfirmed, err := writer.ReservePostgresReturnTarget(ctx, core.Source)
				stop()
				assertUnknown(t, err)
				if unconfirmed.TargetID != "" || readGate(t).Reservation != nil {
					t.Fatal("interrupted reservation left a receipt")
				}
				count, err := peer.db.Collection(tenantWriteCollection).CountDocuments(ctx, bson.D{})
				if err != nil || count != 0 {
					t.Fatalf("uncommitted reservation left %d write lanes (%v)", count, err)
				}
				stop = failMongoReturnCommit(t, ctx, admin, testApp, lostReply)
				confirmed, err := writer.ReservePostgresReturnTarget(ctx, core.Source)
				stop()
				gate := readGate(t)
				if witnessErr != nil || gate.Reservation == nil {
					t.Fatalf("the peer did not witness the committed reservation: %v", witnessErr)
				}
				if err != nil || confirmed != *gate.Reservation {
					t.Fatalf("reservation did not recover the majority receipt: %v", err)
				}
				state, err := peer.tenantWriteState(ctx, confirmed.Tenant)
				if err != nil || state.Phase != tenantWriteFrozen || state.Epoch != confirmed.ReturnEpoch ||
					state.Operation != confirmed.ReturnID {
					t.Fatalf("the committed reservation has invalid write lanes: %v", err)
				}
			})
			gate := readGate(t)
			if gate.Reservation == nil {
				t.Fatal("the destination reservation did not commit")
			}
			r := *gate.Reservation
			priorRevision = gate.Revision
			t.Run("core", func(t *testing.T) {
				stop := failMongoReturnCommit(t, ctx, admin, testApp, withoutCommit)
				unconfirmed, err := writer.StagePostgresReturnCore(ctx, r.TargetID, core)
				stop()
				assertUnknown(t, err)
				if unconfirmed.Reservation.TargetID != "" || readGate(t).Core != nil {
					t.Fatal("interrupted staging left a receipt")
				}
				count, err := peer.db.Collection(projectCollection).CountDocuments(ctx, bson.D{})
				if err != nil || count != 0 {
					t.Fatalf("uncommitted staging left %d projects (%v)", count, err)
				}
				stop = failMongoReturnCommit(t, ctx, admin, testApp, lostReply)
				confirmed, err := writer.StagePostgresReturnCore(ctx, r.TargetID, core)
				stop()
				persisted := readGate(t)
				if witnessErr != nil || persisted.Core == nil || persisted.Revision != gate.Revision+1 {
					t.Fatalf("the peer did not witness exactly one committed core stage: %v", witnessErr)
				}
				if err != nil {
					t.Fatalf("core staging did not recover the majority receipt: %v", err)
				}
				replayed, err := peer.StagePostgresReturnCore(ctx, r.TargetID, core)
				if err != nil || confirmed.Reservation != r || confirmed.Copied[projectCollection] == 0 ||
					!reflect.DeepEqual(confirmed, replayed) || readGate(t).Revision != persisted.Revision {
					t.Fatalf("staging did not return and replay the exact committed receipt: %v", err)
				}
			})
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
}

// Injected write-concern errors can skip the server's normal majority wait.
// The peer independently witnesses replication before the writer gets that reply.
func waitForMongoCommitWitness(ctx context.Context, confirmed func(context.Context) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	poll := time.NewTicker(10 * time.Millisecond)
	defer poll.Stop()
	for {
		visible, err := confirmed(ctx)
		if err != nil || visible {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-poll.C:
		}
	}
}
