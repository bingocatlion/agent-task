// SPDX-License-Identifier: GPL-3.0-only

// Package mongodb stores execution commands and projections in a MongoDB
// database selected independently from the Hub database.
package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	mongoNamespaceExists = 48
	dispatchCommands     = "execution_dispatch_commands"
	dispatchKeys         = "execution_dispatch_keys"
	runSnapshots         = "execution_run_snapshots"
	runEntries           = "execution_run_entries"
	admissionGates       = "execution_admission_gates"
	schemaHistory        = "execution_schema_history"
	schemaVersion        = 26
	artifactBlobs        = "execution_run_artifact_blobs"
	artifactChunks       = "execution_run_artifact_chunks"
)

//go:embed migrations/*.json
var catalogs embed.FS

type catalog struct {
	Version                       int
	Collections                   []string
	Indexes                       []catalogIndex
	BackfillTimeline              bool
	BackfillRunAccess             bool
	BackfillRunLineage            bool
	BackfillRunWorkspaceConsumers bool
	BackfillTAPDIssueIdentity     bool
}

type catalogIndex struct {
	Collection            string
	Name                  string
	Fields                []string
	Unique                bool
	ExpireAfterSeconds    *int32
	PartialNonEmptyString string
	PartialStringEquals   *struct{ Field, Value string }
}

func (index catalogIndex) partialFilter() bson.D {
	if equals := index.PartialStringEquals; equals != nil {
		return bson.D{{Key: equals.Field, Value: bson.D{{Key: "$eq", Value: equals.Value}}}}
	}
	if index.PartialNonEmptyString == "" {
		return nil
	}
	return bson.D{{Key: index.PartialNonEmptyString, Value: bson.D{{Key: "$gt", Value: ""}}}}
}

type schemaRecord struct {
	Version   int       `bson:"_id"`
	Filename  string    `bson:"filename"`
	SHA256    string    `bson:"sha256"`
	AppliedAt time.Time `bson:"applied_at"`
}

type migration struct {
	catalog
	record schemaRecord
}

func readMigrations() ([]migration, error) {
	files, err := catalogs.ReadDir("migrations")
	if err != nil || len(files) != schemaVersion {
		return nil, errors.New("invalid embedded MongoDB execution migration directory")
	}
	out := make([]migration, 0, len(files))
	for i, file := range files {
		var plan catalog
		data, err := catalogs.ReadFile("migrations/" + file.Name())
		if err != nil {
			return nil, err
		}
		decoder := json.NewDecoder(bytes.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&plan); err != nil {
			return nil, fmt.Errorf("decode MongoDB execution catalog %q: %w", file.Name(), err)
		}
		if plan.Version != i+1 {
			return nil, fmt.Errorf("invalid MongoDB execution catalog version for %q", file.Name())
		}
		sum := sha256.Sum256(data)
		out = append(out, migration{catalog: plan, record: schemaRecord{
			Version: plan.Version, Filename: file.Name(), SHA256: hex.EncodeToString(sum[:]),
		}})
	}
	return out, nil
}

func executionDatabase(db *mongo.Database) *mongo.Database {
	return db.Client().Database(db.Name(), options.Database().
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()))
}

// InstallDispatchCatalog applies the execution versions explicitly and audits
// every recorded version without rewriting its history.
func InstallDispatchCatalog(ctx context.Context, db *mongo.Database) error {
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return err
	}
	migrations, err := readMigrations()
	if err != nil {
		return err
	}
	if _, err := executionCatalogNamespaces(ctx, db, migrations, false); err != nil {
		return err
	}
	return installMigrations(ctx, db, migrations)
}

func installMigrations(ctx context.Context, db *mongo.Database, migrations []migration) error {
	history, err := readHistory(ctx, db, migrations)
	if err != nil {
		return err
	}
	if len(history) == 0 {
		history, err = checkUnversionedCatalog(ctx, db, migrations)
		if err != nil {
			return err
		}
	}
	for i, plan := range migrations {
		if i < len(history) {
			continue
		}
		if err := installMigration(ctx, db, plan); err != nil {
			return err
		}
	}
	_, err = auditMigrations(ctx, db, migrations)
	return err
}

func checkUnversionedCatalog(ctx context.Context, db *mongo.Database, migrations []migration) ([]schemaRecord, error) {
	for _, name := range migrations[0].Collections {
		if name == schemaHistory {
			continue
		}
		err := db.Collection(name).FindOne(ctx, bson.D{}, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil {
			return nil, err
		}
		// A parallel installer may have finished after our history read.
		history, err := readHistory(ctx, db, migrations)
		if err != nil {
			return nil, err
		}
		if len(history) != 0 {
			return history, nil
		}
		return nil, catalogFailure("unversioned MongoDB execution collection %q contains data", name)
	}
	return nil, nil
}

func offlineIssueCatalog(version int) string {
	switch version {
	case 19:
		return "Issue deletion"
	case 20:
		return "Issue calendar"
	case 21:
		return "Project schedule"
	case tapdIssueCatalogVersion:
		return "TAPD issue identity"
	default:
		return ""
	}
}

func requireOfflineIssueCatalog(ctx context.Context, db *mongo.Database, name string) error {
	err := db.Collection(engineInstances).FindOne(ctx, liveInstances(false, false),
		options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if err == nil {
		return catalogFailure("stop all MongoDB execution API and Worker processes before upgrading the %s catalog", name)
	}
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	return err
}

func installMigration(ctx context.Context, db *mongo.Database, plan migration) error {
	if name := offlineIssueCatalog(plan.Version); name != "" {
		if err := requireOfflineIssueCatalog(ctx, db, name); err != nil {
			return err
		}
	}
	for _, name := range plan.Collections {
		err := db.CreateCollection(ctx, name)
		var command mongo.CommandError
		if err != nil && !(errors.As(err, &command) && command.HasErrorCode(mongoNamespaceExists)) {
			return fmt.Errorf("create MongoDB execution collection %q: %w", name, err)
		}
	}
	for _, index := range plan.Indexes {
		keys := make(bson.D, 0, len(index.Fields))
		for _, field := range index.Fields {
			keys = append(keys, bson.E{Key: field, Value: 1})
		}
		model := mongo.IndexModel{Keys: keys, Options: options.Index().SetName(index.Name)}
		if index.Unique {
			model.Options.SetUnique(true)
		}
		if index.ExpireAfterSeconds != nil {
			model.Options.SetExpireAfterSeconds(*index.ExpireAfterSeconds)
		}
		if partial := index.partialFilter(); partial != nil {
			model.Options.SetPartialFilterExpression(partial)
		}
		if _, err := db.Collection(index.Collection).Indexes().CreateOne(ctx, model); err != nil {
			return fmt.Errorf("create MongoDB execution index %q: %w", index.Name, err)
		}
	}
	if plan.BackfillTimeline {
		if err := backfillTimeline(ctx, db); err != nil {
			return err
		}
	}
	if plan.BackfillRunAccess {
		if err := backfillRunAccess(ctx, db); err != nil {
			return err
		}
	}
	if plan.BackfillRunLineage {
		if err := backfillRunLineage(ctx, db); err != nil {
			return err
		}
	}
	if plan.BackfillRunWorkspaceConsumers {
		if err := backfillRunWorkspaceConsumers(ctx, db); err != nil {
			return err
		}
	}
	if plan.BackfillTAPDIssueIdentity {
		if err := backfillTAPDIssueIdentities(ctx, db); err != nil {
			return err
		}
	}
	record := plan.record
	record.AppliedAt = time.Now().UTC()
	if err := auditCatalog(ctx, db, plan.catalog, record.Version); err != nil {
		return err
	}
	_, err := db.Collection(schemaHistory).InsertOne(ctx, record)
	if mongo.IsDuplicateKeyError(err) {
		// The final audit verifies the winning version record and indexes.
		return nil
	}
	return err
}

// Multi-document dispatch writes require a replica-set primary. Check the
// connection before advertising readiness or installing a catalog.
func requireReplicaPrimary(ctx context.Context, db *mongo.Database) error {
	_, err := readReplicaPrimary(ctx, db)
	return err
}

type executionReplicaPrimary struct {
	SetName             string `bson:"setName"`
	Primary             bool   `bson:"isWritablePrimary"`
	Message             string `bson:"msg"`
	SessionMinutes      *int   `bson:"logicalSessionTimeoutMinutes"`
	MaxWireVersion      int    `bson:"maxWireVersion"`
	MaxBSONObjectSize   int    `bson:"maxBsonObjectSize"`
	MaxMessageSizeBytes int    `bson:"maxMessageSizeBytes"`
	MaxWriteBatchSize   int    `bson:"maxWriteBatchSize"`
}

func readReplicaPrimary(ctx context.Context, db *mongo.Database) (executionReplicaPrimary, error) {
	var hello executionReplicaPrimary
	if err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
		return hello, fmt.Errorf("check MongoDB execution topology: %w", err)
	}
	if hello.SetName == "" || !hello.Primary || hello.Message == "isdbgrid" {
		return hello, catalogFailure("MongoDB execution requires a writable replica-set primary")
	}
	if hello.SessionMinutes == nil || *hello.SessionMinutes <= 0 || hello.MaxWireVersion < 8 {
		return hello, catalogFailure("MongoDB execution requires logical sessions and snapshot transactions")
	}
	return hello, nil
}

func readHistory(ctx context.Context, db *mongo.Database, migrations []migration) ([]schemaRecord, error) {
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(len(migrations) + 1))
	rows, err := db.Collection(schemaHistory).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, err
	}
	var history []schemaRecord
	if err := rows.All(ctx, &history); err != nil {
		return nil, err
	}
	for i, record := range history {
		if i >= len(migrations) || record.Version != i+1 {
			return history[:i], catalogFailure("unsupported MongoDB execution schema version %d at history position %d", record.Version, i+1)
		}
		expected := migrations[i]
		if record.Filename != expected.record.Filename || record.SHA256 != expected.record.SHA256 || record.AppliedAt.IsZero() {
			return history[:i], catalogFailure("MongoDB execution schema version %d has invalid migration metadata", record.Version)
		}
		if err := auditCatalog(ctx, db, expected.catalog, record.Version); err != nil {
			return history[:i], err
		}
	}
	return history, nil
}

func auditDispatchSchema(ctx context.Context, db *mongo.Database) (schemaRecord, error) {
	migrations, err := readMigrations()
	if err != nil {
		return schemaRecord{}, err
	}
	return auditMigrations(ctx, db, migrations)
}

func auditMigrations(ctx context.Context, db *mongo.Database, migrations []migration) (schemaRecord, error) {
	history, err := readHistory(ctx, db, migrations)
	if err != nil {
		return schemaRecord{}, err
	}
	if len(history) != len(migrations) {
		return schemaRecord{}, fmt.Errorf("MongoDB execution schema version %d is pending", len(history)+1)
	}
	return history[len(history)-1], nil
}

func auditCatalog(ctx context.Context, db *mongo.Database, plan catalog, version int) error {
	if len(plan.Collections) > 0 {
		if err := auditCollections(ctx, db, plan.Collections, version); err != nil {
			return err
		}
	}
	for _, expected := range plan.Indexes {
		cursor, err := db.Collection(expected.Collection).Indexes().List(ctx)
		if err != nil {
			return err
		}
		var indexes []bson.Raw
		if err := cursor.All(ctx, &indexes); err != nil {
			return err
		}
		pos := slices.IndexFunc(indexes, func(spec bson.Raw) bool { return spec.Lookup("name").StringValue() == expected.Name })
		if pos < 0 || !matchesIndex(indexes[pos], expected) {
			return catalogFailure("MongoDB execution schema version %d requires index %q on %q", version, expected.Name, expected.Collection)
		}
	}
	return nil
}

func auditCollections(ctx context.Context, db *mongo.Database, names []string, version int) error {
	filter := bson.D{{Key: "name", Value: bson.D{{Key: "$in", Value: names}}}}
	collections, err := db.ListCollectionSpecifications(ctx, filter)
	if err != nil {
		return err
	}
	for _, name := range names {
		pos := slices.IndexFunc(collections, func(spec mongo.CollectionSpecification) bool { return spec.Name == name })
		if pos < 0 || collections[pos].Type != "collection" {
			return catalogFailure("MongoDB execution schema version %d requires collection %q", version, name)
		}
		collation, err := collections[pos].Options.LookupErr("collation")
		if err == nil && collation.Document().Lookup("locale").StringValue() != "simple" {
			return catalogFailure("MongoDB execution collection %q requires simple collation", name)
		}
	}
	return nil
}

func matchesIndex(spec bson.Raw, expected catalogIndex) bool {
	unique, _ := spec.Lookup("unique").BooleanOK()
	sparse, _ := spec.Lookup("sparse").BooleanOK()
	hidden, _ := spec.Lookup("hidden").BooleanOK()
	if unique != expected.Unique || sparse || hidden {
		return false
	}
	partial := spec.Lookup("partialFilterExpression")
	if want := expected.partialFilter(); want == nil {
		if partial.Type != 0 {
			return false
		}
	} else {
		actual, ok := partial.DocumentOK()
		encoded, err := bson.Marshal(want)
		if !ok || err != nil || !bytes.Equal(actual, encoded) {
			return false
		}
	}
	expiry := spec.Lookup("expireAfterSeconds")
	if expected.ExpireAfterSeconds == nil {
		if expiry.Type != 0 {
			return false
		}
	} else if value, ok := expiry.AsInt64OK(); !ok || value != int64(*expected.ExpireAfterSeconds) {
		return false
	}
	collation, hasCollation := spec.Lookup("collation").DocumentOK()
	if hasCollation && collation.Lookup("locale").StringValue() != "simple" {
		return false
	}
	key, ok := spec.Lookup("key").DocumentOK()
	if !ok {
		return false
	}
	rawKeys, err := key.Elements()
	if err != nil || len(rawKeys) != len(expected.Fields) {
		return false
	}
	for i, field := range expected.Fields {
		value, ok := rawKeys[i].Value().AsInt64OK()
		if rawKeys[i].Key() != field || !ok || value != 1 {
			return false
		}
	}
	return true
}
