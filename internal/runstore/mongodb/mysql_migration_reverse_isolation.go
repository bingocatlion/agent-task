// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

type mysqlMongoReverseCollection struct {
	Name     string
	UUID     string
	TTLField string
}

type mysqlMongoReversePrimary struct {
	SetName    string
	SetVersion int64
	Election   bson.ObjectID
	Topology   mysqlMongoReverseTopology
}

type mysqlMongoReverseTopology struct {
	ProcessID bson.ObjectID `bson:"processId"`
	Counter   int64         `bson:"counter"`
}

type mysqlMongoReverseIsolation struct {
	Primary     mysqlMongoReversePrimary
	Collections []mysqlMongoReverseCollection
}

func inspectMySQLMongoReverseIsolation(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoReverseFenceIntent,
	seal bool,
) (mysqlMongoReverseIsolation, error) {
	return inspectMySQLMongoClosedSource(ctx, target, intent.Handoff.Candidate, intent.ReplicaSetID, intent.Handoff.RuntimeAccount, seal)
}

func inspectMySQLMongoClosedSource(ctx context.Context, target mongoMigrationTarget, candidate MySQLMongoCandidate,
	replicaSetID string, runtime MongoMigrationAccount, seal bool,
) (mysqlMongoReverseIsolation, error) {
	var zero mysqlMongoReverseIsolation
	db := target.execution
	admin := executionDatabase(db.Client().Database("admin"))
	primary, err := checkMySQLMongoReversePrimary(ctx, admin, replicaSetID)
	if err != nil {
		return zero, err
	}
	accounts, err := readMySQLMongoIsolationAccounts(ctx, db)
	if err != nil {
		return zero, err
	}
	if slices.Contains(accounts, runtime) {
		return zero, errors.New("MongoDB reverse source requires removal of the authorized runtime account")
	}
	if !seal && slices.Contains(accounts, candidate.Stager) {
		return zero, errors.New("MongoDB reverse source verification requires removal of the fence stager")
	}
	expected := []MongoMigrationAccount{candidate.Administrator, candidate.Reader}
	if seal {
		expected = append(expected, candidate.Stager)
	}
	if len(accounts) != len(expected) {
		return zero, errors.New("MongoDB reverse source accounts differ from its declared offline principals")
	}
	for _, account := range expected {
		if !slices.Contains(accounts, account) {
			return zero, errors.New("MongoDB reverse source accounts differ from its declared offline principals")
		}
	}
	if seal {
		if err := checkMySQLMongoReverseReader(ctx, admin, candidate); err != nil {
			return zero, err
		}
	}
	if err := checkMySQLMongoDatabaseIsolation(ctx, db, candidate); err != nil {
		return zero, err
	}
	if err := checkMySQLMongoReverseDrain(ctx, admin); err != nil {
		return zero, err
	}
	collections, err := inventoryMySQLMongoReverseCollections(ctx, db, target.catalogVersion)
	if err != nil {
		return zero, err
	}
	after, err := checkMySQLMongoReversePrimary(ctx, admin, replicaSetID)
	if err != nil {
		return zero, err
	}
	if primary != after {
		return zero, errors.New("MongoDB reverse source primary changed during the isolation audit")
	}
	return mysqlMongoReverseIsolation{Primary: primary, Collections: collections}, nil
}

func checkMySQLMongoReversePrimary(ctx context.Context, admin *mongo.Database, replicaSetID string) (mysqlMongoReversePrimary, error) {
	var zero mysqlMongoReversePrimary
	var config struct {
		Config struct {
			Name     string `bson:"_id"`
			Version  int64  `bson:"version"`
			Settings struct {
				ReplicaSetID bson.ObjectID `bson:"replicaSetId"`
			} `bson:"settings"`
		} `bson:"config"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "replSetGetConfig", Value: 1}}).Decode(&config); err != nil ||
		config.Config.Settings.ReplicaSetID.Hex() != replicaSetID {
		return zero, errors.New("MongoDB reverse source requires the exact replica-set ID")
	}
	type optime struct {
		Timestamp bson.Timestamp `bson:"ts"`
		Term      int64          `bson:"t"`
	}
	var hello struct {
		SetName    string                    `bson:"setName"`
		SetVersion int64                     `bson:"setVersion"`
		Election   bson.ObjectID             `bson:"electionId"`
		Topology   mysqlMongoReverseTopology `bson:"topologyVersion"`
		Primary    bool                      `bson:"isWritablePrimary"`
		LastWrite  struct {
			Applied   optime `bson:"opTime"`
			Committed optime `bson:"majorityOpTime"`
		} `bson:"lastWrite"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil || !hello.Primary ||
		hello.SetName != config.Config.Name || hello.SetVersion != config.Config.Version ||
		hello.Election.IsZero() || hello.Topology.ProcessID.IsZero() {
		return zero, errors.New("MongoDB reverse source could not pin the replica-set primary")
	}
	if hello.LastWrite.Applied.Timestamp.T == 0 || hello.LastWrite.Applied != hello.LastWrite.Committed {
		return zero, errors.New("MongoDB reverse source requires all applied account and source changes to be majority committed")
	}
	return mysqlMongoReversePrimary{SetName: hello.SetName, SetVersion: hello.SetVersion, Election: hello.Election, Topology: hello.Topology}, nil
}

func checkMySQLMongoReverseReader(ctx context.Context, admin *mongo.Database, candidate MySQLMongoCandidate) error {
	var result struct {
		Users []struct {
			User       string                    `bson:"user"`
			Database   string                    `bson:"db"`
			Privileges []mongoMigrationPrivilege `bson:"inheritedPrivileges"`
		} `bson:"users"`
	}
	reader := candidate.Reader
	if err := admin.RunCommand(ctx, bson.D{{Key: "usersInfo", Value: bson.D{{Key: "user", Value: reader.User}, {Key: "db", Value: reader.Database}}},
		{Key: "showPrivileges", Value: true}, {Key: "showCredentials", Value: false}, {Key: "showCustomData", Value: false}}).Decode(&result); err != nil ||
		len(result.Users) != 1 || result.Users[0].User != reader.User || result.Users[0].Database != reader.Database || len(result.Users[0].Privileges) == 0 {
		return errors.New("MongoDB reverse source could not audit the exact verifier account privileges")
	}
	for _, privilege := range result.Users[0].Privileges {
		for _, action := range privilege.Actions {
			if !allowedMySQLMongoReverseFencePrivilege(candidate, privilege.Resource, action, false) {
				return errors.New("MongoDB reverse source verifier has privileges outside the read-only fence scope")
			}
		}
	}
	return nil
}

func checkMySQLMongoReverseDrain(ctx context.Context, admin *mongo.Database) error {
	// $currentOp observes in-memory state on the primary and only accepts local read concern.
	operations := admin.Client().Database(admin.Name(), options.Database().
		SetReadPreference(readpref.Primary()).SetReadConcern(readconcern.Local()))
	cursor, err := operations.Aggregate(ctx, mongo.Pipeline{
		{{Key: "$currentOp", Value: bson.D{{Key: "allUsers", Value: true}, {Key: "idleSessions", Value: true}}}},
		{{Key: "$match", Value: bson.D{{Key: "$or", Value: bson.A{
			bson.D{{Key: "transaction", Value: bson.D{{Key: "$exists", Value: true}}}},
			bson.D{{Key: "op", Value: bson.D{{Key: "$in", Value: bson.A{"insert", "update", "remove"}}}}},
			bson.D{{Key: "command.commitTransaction", Value: bson.D{{Key: "$exists", Value: true}}}},
			bson.D{{Key: "command.applyOps", Value: bson.D{{Key: "$exists", Value: true}}}},
		}}}}},
		{{Key: "$limit", Value: 1}},
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
	})
	if err != nil {
		return errors.New("MongoDB reverse source could not audit active writes and open transactions")
	}
	defer cursor.Close(ctx)
	if cursor.Next(ctx) {
		return errors.New("MongoDB reverse source has a writer or an undrained transaction")
	}
	if err := cursor.Err(); err != nil {
		return errors.New("MongoDB reverse source could not audit active writes and open transactions")
	}
	return nil
}

func inventoryMySQLMongoReverseCollections(ctx context.Context, db *mongo.Database, version int) ([]mysqlMongoReverseCollection, error) {
	plans, err := readMigrations()
	if err != nil {
		return nil, err
	}
	if version < mysqlMongoLegacyCatalogVersion || version > len(plans) {
		return nil, errors.New("MongoDB reverse source requires a supported audited execution catalog")
	}
	known := map[string]bool{mysqlMongoRuntimeFence: true}
	ttl := make(map[string]catalogIndex)
	for _, plan := range plans[:version] {
		for _, name := range plan.Collections {
			known[name] = true
		}
		for _, index := range plan.Indexes {
			if index.ExpireAfterSeconds != nil {
				if len(index.Fields) != 1 || ttl[index.Collection].Name != "" {
					return nil, errors.New("MongoDB reverse source does not cover its catalog TTL indexes")
				}
				ttl[index.Collection] = index
			}
		}
	}
	specs, err := db.ListCollectionSpecifications(ctx, bson.D{})
	if err != nil || len(specs) != len(known) {
		return nil, errors.New("MongoDB reverse source requires exactly its execution catalog and runtime fence collections")
	}
	result := make([]mysqlMongoReverseCollection, 0, len(specs))
	for _, spec := range specs {
		if !known[spec.Name] || spec.Type != "collection" || spec.ReadOnly || spec.UUID == nil ||
			spec.UUID.Subtype != 4 || len(spec.UUID.Data) != 16 {
			return nil, errors.New("MongoDB reverse source contains an unexpected or non-native execution collection")
		}
		delete(known, spec.Name)
		if err := checkMySQLMongoReverseTTLIndex(ctx, db.Collection(spec.Name), ttl[spec.Name]); err != nil {
			return nil, err
		}
		collection := mysqlMongoReverseCollection{Name: spec.Name, UUID: hex.EncodeToString(spec.UUID.Data)}
		if index := ttl[spec.Name]; index.Name != "" {
			collection.TTLField = index.Fields[0]
		}
		result = append(result, collection)
	}
	slices.SortFunc(result, func(a, b mysqlMongoReverseCollection) int {
		return strings.Compare(a.Name, b.Name)
	})
	return result, nil
}

func checkMySQLMongoReverseTTLIndex(ctx context.Context, collection *mongo.Collection, expected catalogIndex) error {
	cursor, err := collection.Indexes().List(ctx)
	if err != nil {
		return errors.New("MongoDB reverse source could not audit the collection TTL indexes")
	}
	defer cursor.Close(ctx)
	found := false
	for cursor.Next(ctx) {
		if _, err := cursor.Current.LookupErr("expireAfterSeconds"); err != nil {
			continue
		}
		name, _ := cursor.Current.Lookup("name").StringValueOK()
		if expected.Name == "" || name != expected.Name || found {
			return errors.New("MongoDB reverse source contains an unaudited TTL index")
		}
		found = true
	}
	if cursor.Err() != nil || found != (expected.Name != "") {
		return errors.New("MongoDB reverse source could not audit the collection TTL indexes")
	}
	return nil
}

func checkMySQLMongoReverseTTLRows(ctx context.Context, collection *mongo.Collection, field string) error {
	if field == "" {
		return nil
	}
	if err := collection.FindOne(ctx, bson.D{{Key: field, Value: bson.D{{Key: "$type", Value: "date"}}}},
		options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
		return errors.New("MongoDB reverse source contains TTL-managed records that can change after sealing")
	}
	return nil
}
