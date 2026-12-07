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

// The PostgreSQL fixture stages and verifies the real destination before this
// test commits the source seal. Freeze and cancel use a separate MongoDB database.
func TestMongoSourceCutoverRecoversMajorityCommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	database, uri := os.Getenv("MANTIS_MONGODB_DATABASE"), os.Getenv("MANTIS_MONGODB_URI")
	transitionDatabase := os.Getenv("MANTIS_TEST_SOURCE_TRANSITION_DATABASE")
	if database != "mantis_contract" || transitionDatabase != "mantis_source_transition_fixture" {
		t.Fatal("MongoDB source recovery requires dedicated fixture databases")
	}
	var target storage.MongoCutoverTarget
	if json.Unmarshal([]byte(os.Getenv("MANTIS_TEST_MONGO_CUTOVER_TARGET")), &target) != nil ||
		!target.Valid() || target.Tenant != "postgres-return-seal" {
		t.Fatal("load the original frozen source and verified PostgreSQL coordinates first")
	}
	owner := os.Getenv("MANTIS_OWNER_TOKEN")
	scratch := openMongoCutoverCommitFixture(t, ctx, uri, transitionDatabase, "source-commit-fixture", owner)
	if err := scratch.peer.BootstrapRuntimeOwner(ctx, scratch.tenant, owner); err != nil {
		t.Fatal(err)
	}
	source := openMongoCutoverCommitFixture(t, ctx, uri, database, target.Tenant, owner)
	physicalID, err := scratch.peer.freezeSourceID(ctx)
	if err != nil {
		t.Fatal(err)
	}
	const operation = "source-cutover-commit"
	open := TenantWriteFreeze{Tenant: scratch.tenant, Phase: tenantWriteOpen, Epoch: 1}
	frozen := TenantWriteFreeze{Tenant: scratch.tenant, Phase: tenantWriteFrozen, Epoch: 2, Operation: operation, SourceID: physicalID}
	reopened := TenantWriteFreeze{Tenant: scratch.tenant, Phase: tenantWriteOpen, Epoch: 3}
	t.Run("freeze", func(t *testing.T) {
		commit := func() (TenantWriteFreeze, error) {
			return scratch.writer.BeginTenantWriteFreeze(ctx, scratch.tenant, owner, operation, open.Epoch)
		}
		receipt := func() (TenantWriteFreeze, error) { return frozen, nil }
		assertMongoSourceCommit(t, scratch, open, frozen, commit, receipt)
	})
	t.Run("cancel", func(t *testing.T) {
		var peerWriteErr error
		scratch.afterCommit = func() {
			_, peerWriteErr = scratch.peer.CreateRuntimeProject(ctx, storage.ProjectKey{
				Tenant: scratch.tenant, Project: "after-cancellation-commit",
			}, owner, "done")
		}
		commit := func() (TenantWriteFreeze, error) {
			return scratch.writer.CancelTenantWriteFreeze(ctx, scratch.tenant, owner, operation, frozen.Epoch)
		}
		receipt := func() (TenantWriteFreeze, error) { return reopened, nil }
		assertMongoSourceCommit(t, scratch, frozen, reopened, commit, receipt)
		if peerWriteErr != nil {
			t.Fatalf("the peer could not write after cancellation: %v", peerWriteErr)
		}
	})
	t.Run("seal", func(t *testing.T) {
		before := TenantWriteFreeze{Tenant: source.tenant, Phase: tenantWriteFrozen, Epoch: target.Source.Epoch,
			Operation: target.Operation, SourceID: target.Source.SourceID}
		after := before
		after.Phase, after.Epoch = tenantWriteSealed, before.Epoch+1
		commit := func() (storage.MongoCutoverSeal, error) { return source.writer.SealTenantCutover(ctx, owner, target) }
		readReceipt := func() (storage.MongoCutoverSeal, error) {
			saved, err := source.peer.ReadTenantCutoverSeal(ctx, source.tenant, owner)
			if err != nil || saved == nil {
				return storage.MongoCutoverSeal{}, err
			}
			if saved.MongoCutoverTarget != target || saved.SealedEpoch != after.Epoch {
				t.Fatal("the durable seal has different source or destination coordinates")
			}
			return *saved, nil
		}
		assertMongoSourceCommit(t, source, before, after, commit, readReceipt)
	})
}

type mongoCutoverCommitFixture struct {
	ctx           context.Context
	writer, peer  *Store
	tenant, owner string
	expectedEpoch int64
	afterCommit   func()
	witnessed     bool
	witnessErr    error
}

const mongoCutoverCommitApp = "mantis-mongo-source-commit-fixture"

func openMongoCutoverCommitFixture(t *testing.T, ctx context.Context, uri, database, tenant, owner string) *mongoCutoverCommitFixture {
	t.Helper()
	config, err := mongoClientOptions(uri)
	if err != nil || config.TLSConfig == nil || len(config.Hosts) != 3 {
		t.Fatal("MongoDB source recovery requires the three-member TLS fixture")
	}
	for _, host := range config.Hosts {
		if !loopbackEndpoint(host) {
			t.Fatal("MongoDB source recovery requires loopback members")
		}
	}
	peer, err := OpenWithOptions(ctx, uri, database, Options{ContentKeyFile: os.Getenv("MANTIS_CONTENT_KEY_FILE"),
		GraphBlobDir: os.Getenv("MANTIS_GRAPH_BLOB_DIR")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { disconnectMongo(ctx, peer.db.Client()) })
	fixture := &mongoCutoverCommitFixture{ctx: ctx, peer: peer, tenant: tenant, owner: owner}
	config.SetAppName(mongoCutoverCommitApp).SetMonitor(&event.CommandMonitor{
		Succeeded: func(_ context.Context, cmd *event.CommandSucceededEvent) {
			if cmd.CommandName != "commitTransaction" || cmd.Reply.Lookup("writeConcernError").Type == 0 {
				return
			}
			fixture.witnessErr = waitForMongoCommitWitness(ctx, func(ctx context.Context) (bool, error) {
				state, err := peer.tenantWriteState(ctx, tenant)
				return state.Epoch == fixture.expectedEpoch, err
			})
			fixture.witnessed = fixture.witnessErr == nil
			if fixture.witnessed && fixture.afterCommit != nil {
				fixture.afterCommit()
			}
		},
	})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { disconnectMongo(ctx, client) })
	writer := *peer
	writer.db = client.Database(database, options.Database().
		SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()))
	fixture.writer = &writer
	return fixture
}

func assertMongoSourceCommit[T comparable](t *testing.T, f *mongoCutoverCommitFixture, before, after TenantWriteFreeze,
	commit, readReceipt func() (T, error)) {
	t.Helper()
	var empty T
	admin := f.peer.db.Client().Database("admin")
	inspect := func(want TenantWriteFreeze) {
		t.Helper()
		if got, err := f.peer.InspectTenantWriteFreeze(f.ctx, f.tenant, f.owner); err != nil || got != want {
			t.Fatalf("peer source state = %+v (%v), want %+v", got, err, want)
		}
	}
	inspect(before)
	stop := failMongoReturnCommit(t, f.ctx, admin, mongoCutoverCommitApp, bson.E{Key: "errorCode", Value: 50})
	unconfirmed, err := commit()
	stop()
	var uncertain *storage.TaskClaimError
	if unconfirmed != empty || !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" {
		t.Fatalf("interrupted source transaction returned a confirmed result: %v", err)
	}
	inspect(before)

	f.expectedEpoch, f.witnessed = after.Epoch, false
	stop = failMongoReturnCommit(t, f.ctx, admin, mongoCutoverCommitApp, bson.E{Key: "writeConcernError", Value: bson.D{
		{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture lost the committed source reply"},
	}})
	confirmed, err := commit()
	stop()
	if !f.witnessed {
		t.Fatalf("the peer did not witness the committed source transition: %v", f.witnessErr)
	}
	inspect(after)
	persisted, readErr := readReceipt()
	if persisted == empty || readErr != nil {
		t.Fatalf("the peer did not find the durable source receipt: %v", readErr)
	}
	if err != nil || confirmed != persisted {
		t.Errorf("source transition did not recover the majority receipt: %v", err)
	}
	replayed, err := commit()
	if err != nil || replayed != persisted {
		t.Fatalf("explicit retry did not return the same transition: %v", err)
	}
	inspect(after)
}
