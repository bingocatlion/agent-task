//go:build ignore

// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

func connection(uri string) *mongo.Client {
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(time.Second))
	if err != nil {
		panic(err)
	}
	return client
}

func main() {
	if len(os.Args) != 5 || os.Getenv("MANTIS_FIXTURE_CA") == "" {
		panic("expected a fixture action, three loopback addresses, and a test CA")
	}
	addresses := os.Args[2:]
	for _, address := range addresses {
		if !strings.HasPrefix(address, "127.0.0.1:") {
			panic("fixture admin requires loopback MongoDB endpoints")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	tls := "&tls=true&tlsCAFile=" + url.QueryEscape(os.Getenv("MANTIS_FIXTURE_CA"))
	replica := connection("mongodb://" + strings.Join(addresses, ",") + "/?replicaSet=mantis-native" + tls)
	defer func() { _ = replica.Disconnect(context.Background()) }()
	direct := connection("mongodb://" + addresses[0] + "/?directConnection=true" + tls)
	defer func() { _ = direct.Disconnect(context.Background()) }()
	switch os.Args[1] {
	case "configure":
		var members bson.A
		for i, address := range addresses {
			members = append(members, bson.D{{Key: "_id", Value: i}, {Key: "host", Value: address}})
		}
		if err := direct.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: bson.D{
			{Key: "_id", Value: "mantis-native"}, {Key: "members", Value: members},
		}}}).Err(); err != nil {
			panic(err)
		}
		fmt.Println("MongoDB fixture primary ready", awaitPrimary(ctx, replica, ""))
	case "primary":
		fmt.Println(awaitPrimary(ctx, replica, ""))
	case "after-loss":
		fmt.Println(awaitPrimary(ctx, replica, os.Getenv("MANTIS_FIXTURE_OLD_PRIMARY")))
	case "change-fixture-receipt":
		changeFixtureReceipt(ctx, replica, 1)
	case "reset-fixture-receipt":
		changeFixtureReceipt(ctx, replica, -1)
	case "set-fixture-future-clock":
		advanceFixtureProjectClock(ctx, replica)
	case "age-fixture-retention-file":
		ageFixtureRetentionFile(ctx, replica)
	case "insert-fixture-pending-retention", "remove-fixture-pending-retention":
		setFixturePendingRetention(ctx, replica, os.Args[1] == "insert-fixture-pending-retention")
	case "read-fixture-conflict-review":
		row := struct {
			ReviewedAt time.Time `bson:"reviewed_at" json:"reviewed_at"`
			ReviewedBy string    `bson:"reviewed_by" json:"reviewed_by"`
		}{}
		filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
			{Key: "_id.change", Value: "published-cutover-plan"}}
		if err := retentionFixtureCollection(replica, "plan_import_conflicts").FindOne(ctx, filter,
			options.FindOne().SetProjection(bson.D{{Key: "reviewed_at", Value: 1}, {Key: "reviewed_by", Value: 1}})).Decode(&row); err != nil {
			panic(err)
		}
		if err := json.NewEncoder(os.Stdout).Encode(row); err != nil {
			panic(err)
		}
	default:
		panic("unknown fixture action")
	}
}

func retentionFixtureCollection(client *mongo.Client, name string) *mongo.Collection {
	if os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_contract" {
		panic("retention mutation requires the isolated TLS contract fixture")
	}
	return client.Database("mantis_contract", options.Database().SetWriteConcern(writeconcern.Majority())).Collection(name)
}

func ageFixtureRetentionFile(ctx context.Context, client *mongo.Client) {
	collection := retentionFixtureCollection(client, "memory_revisions")
	filter := bson.D{{Key: "_id.tenant", Value: "ready-check-team"}, {Key: "_id.project", Value: "ready-project"},
		{Key: "_id.scope", Value: "file"}, {Key: "_id.key", Value: "transfer/memory/retention-fixture.md"}, {Key: "_id.version", Value: 1}}
	// Age the row solely for physical pruning. No product read opens the old envelope before deletion.
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "created_at", Value: time.Now().Add(-2 * time.Hour)}}}}
	result, err := collection.UpdateOne(ctx, filter, update)
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("failed to age the fixture file revision: %v %v", result, err))
	}
}

func setFixturePendingRetention(ctx context.Context, client *mongo.Client, pending bool) {
	collection := retentionFixtureCollection(client, "command_receipts")
	id := bson.D{{Key: "tenant", Value: "ready-check-team"}, {Key: "project", Value: "ready-project"},
		{Key: "principal", Value: "@owner"}, {Key: "kind", Value: "knowledge-retention-pending"}, {Key: "request", Value: "active"}}
	if pending {
		body := []byte(`{"RequestID":"pend-fixture-prune","FileVersions":0,"Objects":[]}`)
		if _, err := collection.InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "fingerprint", Value: strings.Repeat("e", 64)},
			{Key: "count", Value: 1}, {Key: "body", Value: body}}); err != nil {
			panic(err)
		}
		return
	}
	result, err := collection.DeleteOne(ctx, bson.D{{Key: "_id", Value: id}})
	if err != nil || result.DeletedCount != 1 {
		panic(fmt.Sprintf("failed to remove the test-only pending receipt: %v %v", result, err))
	}
}

func advanceFixtureProjectClock(ctx context.Context, client *mongo.Client) {
	if os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_contract" {
		panic("clock changes require the isolated TLS contract fixture")
	}
	collection := client.Database("mantis_contract", options.Database().SetWriteConcern(writeconcern.Majority())).Collection("projects")
	filter := bson.D{{Key: "_id.tenant", Value: "clock-skew-team"}, {Key: "_id.project", Value: "clock-skew-project"}}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "lease_clock", Value: bson.D{{Key: "$add", Value: bson.A{"$$NOW", (30 * time.Minute).Milliseconds()}}}}}}}}
	result, err := collection.UpdateOne(ctx, filter, update)
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("failed to set the fixture lease clock: %v %v", result, err))
	}
}

func changeFixtureReceipt(ctx context.Context, client *mongo.Client, delta int32) {
	if os.Getenv("MANTIS_MONGODB_DATABASE") != "mantis_contract" || os.Getenv("MANTIS_TENANT_ID") != "mongo-contract" {
		panic("receipt changes require the isolated TLS contract fixture")
	}
	collection := client.Database("mantis_contract", options.Database().SetWriteConcern(writeconcern.Majority())).Collection("command_receipts")
	filter := bson.D{{Key: "_id.tenant", Value: "mongo-contract"}, {Key: "_id.project", Value: "source-freeze"},
		{Key: "_id.kind", Value: "create-task"}, {Key: "_id.request", Value: "freeze-task"}}
	update := bson.D{{Key: "$inc", Value: bson.D{{Key: "count", Value: delta}}}}
	result, err := collection.UpdateOne(ctx, filter, update)
	if err != nil || result.ModifiedCount != 1 {
		panic(fmt.Sprintf("failed to change the fixture receipt: %v %v", result, err))
	}
}

func awaitPrimary(ctx context.Context, client *mongo.Client, exclude string) string {
	for ctx.Err() == nil {
		var state struct {
			Primary bool   `bson:"isWritablePrimary"`
			Me      string `bson:"me"`
		}
		if err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&state); err == nil &&
			state.Primary && state.Me != "" && state.Me != exclude {
			return state.Me
		}
		time.Sleep(200 * time.Millisecond)
	}
	panic(ctx.Err())
}
