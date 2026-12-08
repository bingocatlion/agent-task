//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// verifyMongoAuthenticationSnapshot changes a grant between the credential and
// grant reads. These reads must agree on one committed view.
func verifyMongoAuthenticationSnapshot(t *testing.T, uri string, writer, peer *Store) {
	t.Helper()
	const principal = "snapshot-auth-agent"
	key := reconciliationProject(t, writer, "snapshot-auth")
	credential := createReconciliationAgent(t, writer, key, principal)
	config, err := mongoClientOptions(uri)
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	written := make(chan error, 1)
	config.SetMonitor(&event.CommandMonitor{Succeeded: func(_ context.Context, operation *event.CommandSucceededEvent) {
		if operation.CommandName != "find" {
			return
		}
		once.Do(func() {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			id := grantID{Tenant: key.Tenant, Project: key.Project, Actor: principal}
			res, err := writer.db.Collection(grantCollection).UpdateByID(ctx, id, bson.M{"$set": bson.M{"scope": "read"}})
			if err == nil && res.ModifiedCount != 1 {
				err = errors.New("fixture did not downgrade exactly one grant")
			}
			written <- err
		})
	}})
	client, err := mongo.Connect(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Disconnect(ctx); err != nil {
			t.Error(err)
		}
	})

	observed := Store{db: client.Database(writer.db.Name())}
	first, err := observed.AuthenticateRuntime(t.Context(), key.Tenant, credential)
	if err != nil || first.Scope != "write" {
		t.Fatalf("initial authentication mixed two committed snapshots: scope %q (%v)", first.Scope, err)
	}
	select {
	case err := <-written:
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatal("the grant did not change during authentication")
	}
	latest, err := peer.AuthenticateRuntime(t.Context(), key.Tenant, credential)
	if err != nil || latest.Scope != "read" {
		t.Fatalf("subsequent authentication did not see the committed downgrade: scope %q (%v)", latest.Scope, err)
	}
}
