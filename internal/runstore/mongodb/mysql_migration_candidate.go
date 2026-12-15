// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	mysqlMongoJournal                     = "execution_mysql_migration_v1"
	mysqlMongoLegacyCatalogVersion        = 21
	mysqlMongoIssueDispatchCatalogVersion = 22
	mysqlMongoRunHistoryCatalogVersion    = 23
)

var mysqlMongoNativeCollections = []string{dispatchCommands, dispatchKeys, runSnapshots, runEntries, artifactBlobs, artifactChunks}

type MongoMigrationAccount struct {
	User     string `json:"user" bson:"user"`
	Database string `json:"database" bson:"db"`
}

// MySQLMongoCandidate identifies a dedicated, authenticated replica set used
// for offline staging. JournalDatabase belongs to the same replica set and
// only contains the separately installed migration journal.
type MySQLMongoCandidate struct {
	Database        string                `json:"database" bson:"database"`
	JournalDatabase string                `json:"journalDatabase" bson:"journal_database"`
	IdentitySHA256  string                `json:"identitySha256" bson:"identity_sha256"`
	Administrator   MongoMigrationAccount `json:"administrator" bson:"administrator"`
	Stager          MongoMigrationAccount `json:"stager" bson:"stager"`
	Reader          MongoMigrationAccount `json:"reader" bson:"reader"`
}

type mongoMigrationTarget struct {
	execution      *mongo.Database
	journal        *mongo.Collection
	catalogVersion int
}

type mongoMigrationPrivilege struct {
	Resource bson.Raw `bson:"resource"`
	Actions  []string `bson:"actions"`
}

func (candidate MySQLMongoCandidate) validate() error {
	if !validMigrationMongoDatabase(candidate.Database) || !validMigrationMongoDatabase(candidate.JournalDatabase) ||
		candidate.Database == candidate.JournalDatabase || !mongoMigrationSHA(candidate.IdentitySHA256) {
		return errors.New("MongoDB migration requires exact candidate and journal database identities")
	}
	seen := make(map[MongoMigrationAccount]bool, 3)
	for _, account := range []MongoMigrationAccount{candidate.Administrator, candidate.Stager, candidate.Reader} {
		if !validMySQLMongoAccount(account) || seen[account] {
			return errors.New("MongoDB migration requires distinct DBA, staging and verification accounts")
		}
		seen[account] = true
	}
	return nil
}

func validMySQLMongoAccount(account MongoMigrationAccount) bool {
	return account.User != "" && !strings.ContainsAny(account.User, "\x00\r\n\t") &&
		strings.TrimSpace(account.User) == account.User && validMigrationMongoAuthDB(account.Database)
}

func validMigrationMongoAuthDB(db string) bool {
	return db == "admin" || validMigrationMongoDatabase(db)
}

func validMigrationMongoDatabase(db string) bool {
	return db != "" && len(db) <= 63 && !strings.ContainsAny(db, "` ./$\\\x00\"\t\n\r") &&
		db != "admin" && db != "local" && db != "config" && db != "$external"
}

func mongoMigrationSHA(value string) bool {
	if len(value) != 64 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// IdentifyMySQLMongoCandidate binds the real replica set and application and
// journal namespaces. An operator records this value after explicit setup.
func IdentifyMySQLMongoCandidate(ctx context.Context, db *mongo.Database, journalDatabase string) (string, error) {
	if db == nil || !validMigrationMongoDatabase(db.Name()) || !validMigrationMongoDatabase(journalDatabase) || db.Name() == journalDatabase {
		return "", errors.New("MongoDB migration candidate and journal must be separate named databases")
	}
	db = executionDatabase(db)
	if err := requireReplicaPrimary(ctx, db); err != nil {
		return "", errors.New("MongoDB migration candidate requires a replica-set primary with transactions")
	}
	var hello struct {
		ReplicaSet string `bson:"setName"`
	}
	if err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil || hello.ReplicaSet == "" {
		return "", errors.New("could not identify the MongoDB migration candidate replica set")
	}
	history, err := mysqlMongoCollectionUUID(ctx, db, schemaHistory)
	if err != nil {
		return "", err
	}
	journal, err := mysqlMongoCollectionUUID(ctx, executionDatabase(db.Client().Database(journalDatabase)), mysqlMongoJournal)
	if err != nil {
		return "", err
	}
	identity, err := json.Marshal([]any{"mysql-mongodb-candidate-v1", hello.ReplicaSet, db.Name(), history, journalDatabase, journal})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(identity)
	return hex.EncodeToString(digest[:]), nil
}

func mysqlMongoCollectionUUID(ctx context.Context, db *mongo.Database, name string) ([]byte, error) {
	spec, err := db.ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: name}})
	if err != nil || len(spec) != 1 || spec[0].Type != "collection" || spec[0].ReadOnly ||
		spec[0].UUID == nil || spec[0].UUID.Subtype != 4 || len(spec[0].UUID.Data) != 16 {
		return nil, errors.New("MongoDB migration requires preinstalled catalog and journal collections with verified UUIDs")
	}
	return spec[0].UUID.Data, nil
}

func openMySQLMongoCandidate(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate, write bool) (mongoMigrationTarget, error) {
	expected := candidate.Reader
	if write {
		expected = candidate.Stager
	}
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, expected, func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoPrivilege(candidate, resource, action, write)
	})
	if err != nil {
		return mongoMigrationTarget{}, err
	}
	if err := checkMySQLMongoIsolation(ctx, target.execution, candidate, nil, false); err != nil {
		return mongoMigrationTarget{}, err
	}
	return target, nil
}

func openMySQLMongoCandidateWithAccount(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	expected MongoMigrationAccount, allowed func(bson.Raw, string) bool,
) (mongoMigrationTarget, error) {
	if err := candidate.validate(); err != nil {
		return mongoMigrationTarget{}, err
	}
	if db == nil || db.Name() != candidate.Database {
		return mongoMigrationTarget{}, errors.New("MongoDB migration candidate database does not match its intent")
	}
	db = executionDatabase(db)
	if err := checkMySQLMongoAccount(ctx, db, expected, allowed); err != nil {
		return mongoMigrationTarget{}, err
	}
	identity, err := IdentifyMySQLMongoCandidate(ctx, db, candidate.JournalDatabase)
	if err != nil || identity != candidate.IdentitySHA256 {
		return mongoMigrationTarget{}, errors.New("MongoDB migration candidate identity differs from its intent")
	}
	audit, err := administerCatalog(ctx, db, false, false, true)
	if err != nil || len(audit.Pending) != 0 && !mySQLMongoLegacyCatalog(ctx, db, audit) {
		return mongoMigrationTarget{}, errors.New("MongoDB migration requires the complete audited execution catalog")
	}
	journalDB := executionDatabase(db.Client().Database(candidate.JournalDatabase))
	names, err := journalDB.ListCollectionNames(ctx, bson.D{})
	if err != nil || !slices.Equal(names, []string{mysqlMongoJournal}) {
		return mongoMigrationTarget{}, errors.New("MongoDB migration requires a dedicated preinstalled journal database")
	}
	return mongoMigrationTarget{execution: db, journal: journalDB.Collection(mysqlMongoJournal), catalogVersion: audit.Version}, nil
}

func mySQLMongoLegacyCatalog(ctx context.Context, db *mongo.Database, audit executionstorage.Audit) bool {
	// Only already staged deployments can keep their original audited
	// prefix. A new stage still requires the entire current catalog.
	if audit.Version < mysqlMongoLegacyCatalogVersion || audit.Version >= audit.TargetVersion ||
		audit.TargetVersion != schemaVersion || len(audit.Pending) != audit.TargetVersion-audit.Version {
		return false
	}
	plans, err := readMigrations()
	if err != nil || len(plans) != audit.TargetVersion {
		return false
	}
	for i, pending := range audit.Pending {
		want := plans[audit.Version+i].record
		if pending.Version != want.Version || pending.Filename != want.Filename || pending.SHA256 != want.SHA256 {
			return false
		}
	}
	if _, err := executionCatalogNamespaces(ctx, db, plans[:audit.Version], true); err != nil {
		return false
	}
	// An unrecorded index on an older collection is also a partial upgrade.
	installed := map[string]bool{}
	for _, plan := range plans[:audit.Version] {
		for _, name := range plan.Collections {
			installed[name] = true
		}
	}
	for _, plan := range plans[audit.Version:] {
		for _, pending := range plan.Indexes {
			if !installed[pending.Collection] {
				continue
			}
			indexes, err := db.Collection(pending.Collection).Indexes().ListSpecifications(ctx)
			if err != nil {
				return false
			}
			for _, index := range indexes {
				if index.Name == pending.Name {
					return false
				}
			}
		}
	}
	return true
}

func checkMySQLMongoAccount(ctx context.Context, db *mongo.Database, expected MongoMigrationAccount, allowed func(bson.Raw, string) bool) error {
	var status struct {
		AuthInfo struct {
			Users      []MongoMigrationAccount   `bson:"authenticatedUsers"`
			Privileges []mongoMigrationPrivilege `bson:"authenticatedUserPrivileges"`
		} `bson:"authInfo"`
	}
	if err := db.RunCommand(ctx, bson.D{{Key: "connectionStatus", Value: 1}, {Key: "showPrivileges", Value: true}}).Decode(&status); err != nil ||
		!slices.Equal(status.AuthInfo.Users, []MongoMigrationAccount{expected}) || len(status.AuthInfo.Privileges) == 0 {
		return errors.New("MongoDB migration requires the exact dedicated operation login")
	}
	for _, privilege := range status.AuthInfo.Privileges {
		for _, action := range privilege.Actions {
			if !allowed(privilege.Resource, action) {
				return errors.New("MongoDB migration login has privileges outside its dedicated scope")
			}
		}
	}
	return nil
}

func allowedMySQLMongoPrivilege(candidate MySQLMongoCandidate, resource bson.Raw, action string, write bool) bool {
	cluster, _ := resource.Lookup("cluster").BooleanOK()
	if cluster {
		// MongoDB 7 checks viewUser on the cluster resource for usersInfo
		// with forAllDBs. The database wildcard cannot authorize that form.
		return action == "getCmdLineOpts" || action == "listDatabases" || action == "viewUser"
	}
	db, hasDB := resource.Lookup("db").StringValueOK()
	collection, hasCollection := resource.Lookup("collection").StringValueOK()
	if !hasDB || !hasCollection {
		return false
	}
	if db != candidate.Database && db != candidate.JournalDatabase {
		return false
	}
	switch action {
	case "find", "listCollections", "listIndexes":
		return true
	case "insert":
		return write && (db == candidate.Database && (slices.Contains(mysqlMongoNativeCollections, collection) || mysqlMongoIssueDispatchCollection(collection)) ||
			db == candidate.JournalDatabase && collection == mysqlMongoJournal)
	default:
		return false
	}
}

func checkMySQLMongoIsolation(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	runtime *MongoMigrationAccount, requireRuntime bool,
) error {
	accounts, err := readMySQLMongoIsolationAccounts(ctx, db)
	if err != nil {
		return err
	}
	count := 3
	if runtime != nil {
		if slices.Contains(accounts, *runtime) {
			count++
		} else if requireRuntime {
			return errors.New("MongoDB migration candidate is missing its authorized runtime account")
		}
	}
	if len(accounts) != count || !slices.Contains(accounts, candidate.Administrator) ||
		!slices.Contains(accounts, candidate.Stager) || !slices.Contains(accounts, candidate.Reader) {
		return errors.New("MongoDB migration requires a dedicated replica set with only the declared migration accounts")
	}
	return checkMySQLMongoDatabaseIsolation(ctx, db, candidate)
}

func readMySQLMongoIsolationAccounts(ctx context.Context, db *mongo.Database) ([]MongoMigrationAccount, error) {
	admin := executionDatabase(db.Client().Database("admin"))
	var optionsResult struct {
		Parsed struct {
			Security struct {
				Authorization    string `bson:"authorization"`
				TransitionToAuth bool   `bson:"transitionToAuth"`
			} `bson:"security"`
		} `bson:"parsed"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "getCmdLineOpts", Value: 1}}).Decode(&optionsResult); err != nil ||
		optionsResult.Parsed.Security.Authorization != "enabled" || optionsResult.Parsed.Security.TransitionToAuth {
		return nil, errors.New("MongoDB migration candidate requires explicitly enabled authentication")
	}
	var accounts struct {
		Users []MongoMigrationAccount `bson:"users"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "usersInfo", Value: bson.D{{Key: "forAllDBs", Value: true}}},
		{Key: "showCredentials", Value: false}, {Key: "showCustomData", Value: false}}).Decode(&accounts); err != nil {
		return nil, errors.New("could not verify the MongoDB migration candidate accounts")
	}
	return accounts.Users, nil
}

func checkMySQLMongoDatabaseIsolation(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate) error {
	admin := executionDatabase(db.Client().Database("admin"))
	var databases struct {
		Databases []struct {
			Name string `bson:"name"`
		} `bson:"databases"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "listDatabases", Value: 1}, {Key: "authorizedDatabases", Value: false},
		{Key: "nameOnly", Value: true}}).Decode(&databases); err != nil {
		return errors.New("could not verify the MongoDB migration candidate database inventory")
	}
	for _, entry := range databases.Databases {
		switch entry.Name {
		case "admin", "config", "local", candidate.Database, candidate.JournalDatabase:
		default:
			return errors.New("MongoDB migration candidate replica set contains an unrelated database")
		}
	}
	return nil
}

func checkMySQLMongoRuntimeStopped(ctx context.Context, db *mongo.Database) error {
	err := db.Collection(engineInstances).FindOne(ctx, liveInstances(false, false),
		options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return errors.New("MongoDB migration requires an offline execution candidate with no live API or Worker")
	}
	return nil
}
