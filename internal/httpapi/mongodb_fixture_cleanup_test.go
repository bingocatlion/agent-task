// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"os"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoHTTPFixtureCleanupChecksAmbiguousDrop(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_FAULTS") != "1" {
		t.Skip("requires the isolated replica set with fault injection enabled")
	}
	for _, tc := range []struct {
		name  string
		fault bson.E
	}{
		{name: "drop_did_not_apply", fault: bson.E{Key: "errorCode", Value: 50}},
		{name: "drop_applied_before_timeout", fault: bson.E{Key: "writeConcernError", Value: bson.D{
			{Key: "code", Value: 50}, {Key: "errmsg", Value: "fixture drop acknowledgement timed out"},
		}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, db := newHTTPMongoExecutionDatabase(t)
			_, other := newHTTPMongoExecutionDatabase(t)
			for _, fixture := range []string{db.Name(), other.Name()} {
				if _, err := db.Client().Database(fixture).Collection("marker").InsertOne(ctx, bson.M{"_id": "marker"}); err != nil {
					t.Fatal(err)
				}
			}
			fault := bson.D{
				{Key: "failCommands", Value: bson.A{"dropDatabase"}},
				{Key: "appName", Value: "mantis-http-fixture-cleanup"},
				tc.fault,
			}
			if err := db.Client().Database("admin").RunCommand(ctx, bson.D{
				{Key: "configureFailPoint", Value: "failCommand"},
				{Key: "mode", Value: bson.D{{Key: "times", Value: 1}}},
				{Key: "data", Value: fault},
			}).Err(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				reset, stop := context.WithTimeout(context.Background(), 5*time.Second)
				defer stop()
				if err := db.Client().Database("admin").RunCommand(reset, bson.D{
					{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"},
				}).Err(); err != nil {
					t.Error(err)
				}
			})
			if err := dropHTTPMongoExecutionDatabase(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI"), db.Name()); err != nil {
				t.Fatal(err)
			}
			names, err := db.Client().ListDatabaseNames(ctx, bson.M{"name": db.Name()})
			if err != nil || len(names) != 0 {
				t.Fatalf("fixture was not removed: %v, %v", names, err)
			}
			n, err := other.Collection("marker").CountDocuments(ctx, bson.D{})
			if err != nil || n != 1 {
				t.Fatalf("cleanup modified a different fixture: %d, %v", n, err)
			}
		})
	}
}
