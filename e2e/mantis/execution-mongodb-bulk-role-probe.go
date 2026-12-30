//go:build ignore

// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	replicaName      = "mantis-execution-bulk-role-probe"
	executionDB      = "mantis_execution"
	ungrantedDB      = "mantis_execution_role_boundary"
	appUser          = "mantis-execution"
	fixtureAdmin     = "fixture-admin"
	unauthorizedCode = 13
	duplicateKey     = 11000
)

var dispatchCollections = [...]string{
	"execution_dispatch_commands",
	"execution_run_snapshots",
	"execution_run_entries",
	"execution_dispatch_keys",
}

type mongoRole struct {
	Role string `bson:"role" json:"role"`
	DB   string `bson:"db" json:"db"`
}

type receipt struct {
	Version                  string      `json:"mongodb_version,omitempty"`
	Roles                    []mongoRole `json:"authenticated_app_roles,omitempty"`
	CommittedInserts         int         `json:"committed_inserts"`
	TransactionalBulkWrites  int32       `json:"transactional_bulk_writes"`
	MajorityCommitVerified   bool        `json:"majority_commit_verified"`
	UncommittedWritesVisible bool        `json:"uncommitted_writes_visible"`
	CrossDatabaseCode        int32       `json:"cross_database_code"`
	DuplicateIndex           *int        `json:"duplicate_index"`
	DuplicateCode            int32       `json:"duplicate_code"`
	InsertsBeforeDuplicate   int         `json:"inserts_before_duplicate"`
	NegativeCasesRolledBack  bool        `json:"negative_cases_rolled_back"`
	Result                   string      `json:"result"`
	Error                    string      `json:"error,omitempty"`
}

type insert struct {
	database   string
	collection string
	id         string
}

type bulkReply struct {
	Inserted int `bson:"nInserted"`
	Errors   int `bson:"nErrors"`
	Cursor   struct {
		ID    int64 `bson:"id"`
		Batch []struct {
			Index *int  `bson:"idx"`
			Code  int32 `bson:"code"`
		} `bson:"firstBatch"`
	} `bson:"cursor"`
}

func main() {
	report := receipt{Result: "failed"}
	err := runProbe(&report)
	if err == nil {
		report.Result = "passed"
	} else {
		report.Error = err.Error()
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	if err := encoder.Encode(report); err != nil {
		os.Exit(1)
	}
	if err != nil {
		os.Exit(1)
	}
}

func runProbe(report *receipt) error {
	if len(os.Args) != 2 {
		return errors.New("supply the isolated MongoDB fixture port")
	}
	port, err := strconv.ParseUint(os.Args[1], 10, 16)
	if err != nil || port == 0 {
		return errors.New("invalid fixture port")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	address := net.JoinHostPort("127.0.0.1", strconv.FormatUint(port, 10))
	adminPassword, appPassword := rand.Text(), rand.Text()
	if err := bootstrap(ctx, address, adminPassword); err != nil {
		return err
	}
	adminClient, err := mongo.Connect(authOptions(address, fixtureAdmin, adminPassword))
	if err != nil {
		return probeError("connect administrator", err)
	}
	defer adminClient.Disconnect(ctx)

	admin := adminClient.Database("admin")
	var build struct {
		Version string `bson:"version"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&build); err != nil {
		return probeError("read fixture version", err)
	}
	report.Version = build.Version
	if build.Version != "8.0.32" {
		return errors.New("expected MongoDB 8.0.32")
	}
	expectedRole := mongoRole{Role: "readWrite", DB: executionDB}
	if err := createUser(ctx, admin, appUser, appPassword, expectedRole); err != nil {
		return probeError("create scoped Execution user", err)
	}
	observer := adminClient.Database(executionDB, options.Database().SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()))
	for _, name := range dispatchCollections {
		if err := observer.CreateCollection(ctx, name); err != nil {
			return probeError("create Execution fixture collection", err)
		}
	}
	outside := adminClient.Database(ungrantedDB, options.Database().SetReadConcern(readconcern.Majority()))
	if err := outside.CreateCollection(ctx, dispatchCollections[3]); err != nil {
		return probeError("create ungranted fixture collection", err)
	}

	var transactionalBulks, majorityCommits atomic.Int32
	monitor := &event.CommandMonitor{Started: func(_ context.Context, cmd *event.CommandStartedEvent) {
		switch cmd.CommandName {
		case "bulkWrite":
			autocommit, hasAutocommit := cmd.Command.Lookup("autocommit").BooleanOK()
			_, hasTransaction := cmd.Command.Lookup("txnNumber").Int64OK()
			if hasAutocommit && !autocommit && hasTransaction {
				transactionalBulks.Add(1)
			}
		case "commitTransaction":
			if level, ok := cmd.Command.Lookup("writeConcern", "w").StringValueOK(); ok && level == "majority" {
				majorityCommits.Add(1)
			}
		}
	}}
	app, err := mongo.Connect(authOptions(address, appUser, appPassword).SetMonitor(monitor))
	if err != nil {
		return probeError("connect scoped Execution user", err)
	}
	defer app.Disconnect(ctx)
	defer func() { report.TransactionalBulkWrites = transactionalBulks.Load() }()
	if err := verifyRole(ctx, app, expectedRole, report); err != nil {
		return err
	}

	if err := inTransaction(ctx, app, true, func(tx context.Context) error {
		reply, err := bulkInsert(tx, app, executionInserts("commit"))
		if err != nil {
			return probeError("run four app-role inserts", err)
		}
		if reply.Inserted != len(dispatchCollections) || reply.Errors != 0 || reply.Cursor.ID != 0 || len(reply.Cursor.Batch) != 0 {
			return fmt.Errorf("unexpected success receipt: inserted=%d errors=%d batch=%d", reply.Inserted, reply.Errors, len(reply.Cursor.Batch))
		}
		visible, err := countInserts(ctx, observer, "commit")
		if err != nil {
			return err
		}
		report.UncommittedWritesVisible = visible != 0
		if report.UncommittedWritesVisible {
			return errors.New("scoped inserts were visible before the majority commit")
		}
		return nil
	}); err != nil {
		return err
	}
	report.MajorityCommitVerified = majorityCommits.Load() == 1
	if !report.MajorityCommitVerified {
		return errors.New("the app client did not send exactly one majority commit")
	}
	report.CommittedInserts, err = countInserts(ctx, observer, "commit")
	if err != nil {
		return err
	}
	if report.CommittedInserts != len(dispatchCollections) {
		return errors.New("majority observer did not see four committed inserts")
	}

	if err := inTransaction(ctx, app, false, func(tx context.Context) error {
		operations := executionInserts("cross-database")
		operations[3].database = ungrantedDB
		reply, err := bulkInsert(tx, app, operations)
		var rejection mongo.CommandError
		if errors.As(err, &rejection) && rejection.Code == unauthorizedCode {
			report.CrossDatabaseCode = rejection.Code
			return nil
		}
		if err == nil && reply.Errors == 1 && reply.Cursor.ID == 0 && len(reply.Cursor.Batch) == 1 &&
			reply.Cursor.Batch[0].Code == unauthorizedCode &&
			reply.Cursor.Batch[0].Index != nil && *reply.Cursor.Batch[0].Index == 3 {
			report.CrossDatabaseCode = reply.Cursor.Batch[0].Code
			return nil
		}
		return probeError("expected cross-database authorization failure", err)
	}); err != nil {
		return err
	}
	visible, err := countInserts(ctx, observer, "cross-database")
	if err != nil || visible != 0 {
		return probeError("verify no allowed writes leaked from the cross-database transaction", err)
	}
	visibleOutside, err := outside.Collection(dispatchCollections[3]).CountDocuments(ctx, bson.D{{Key: "_id", Value: "cross-database"}})
	if err != nil || visibleOutside != 0 {
		return probeError("verify no ungranted write was published", err)
	}

	if _, err := observer.Collection(dispatchCollections[2]).InsertOne(ctx,
		bson.D{{Key: "_id", Value: "duplicate-seed"}, {Key: "marker", Value: "original"}}); err != nil {
		return probeError("seed duplicate at the third namespace", err)
	}
	duplicateErr := inTransaction(ctx, app, false, func(tx context.Context) error {
		operations := executionInserts("aborted")
		operations[2].id = "duplicate-seed"
		reply, err := bulkInsert(tx, app, operations)
		if err != nil {
			var command mongo.CommandError
			if errors.As(err, &command) {
				report.DuplicateCode = command.Code
			}
			return probeError("duplicate returned a command failure without an indexed write receipt", err)
		}
		report.InsertsBeforeDuplicate = reply.Inserted
		if len(reply.Cursor.Batch) == 1 {
			report.DuplicateIndex = reply.Cursor.Batch[0].Index
			report.DuplicateCode = reply.Cursor.Batch[0].Code
		}
		if reply.Inserted != 2 || reply.Errors != 1 || reply.Cursor.ID != 0 || report.DuplicateCode != duplicateKey ||
			report.DuplicateIndex == nil || *report.DuplicateIndex != 2 {
			return fmt.Errorf("expected duplicate code %d at operation 2 after two writes: inserted=%d errors=%d batch=%d",
				duplicateKey, reply.Inserted, reply.Errors, len(reply.Cursor.Batch))
		}
		return nil
	})
	visible, err = countInserts(ctx, observer, "aborted")
	if err != nil || visible != 0 {
		return errors.Join(duplicateErr, probeError("verify the duplicate aborted all neighboring writes", err))
	}
	if err := observer.Collection(dispatchCollections[2]).FindOne(ctx,
		bson.D{{Key: "_id", Value: "duplicate-seed"}, {Key: "marker", Value: "original"}}).Err(); err != nil {
		return errors.Join(duplicateErr, probeError("verify the original duplicate document", err))
	}
	report.NegativeCasesRolledBack = true
	if transactionalBulks.Load() != 3 {
		return errors.Join(duplicateErr, errors.New("expected three bulk writes in explicit app transactions"))
	}
	return duplicateErr
}

func bootstrap(ctx context.Context, address, password string) error {
	_, port, err := net.SplitHostPort(address)
	if err != nil {
		return errors.New("invalid replica fixture address")
	}
	direct, err := mongo.Connect(options.Client().SetHosts([]string{address}).SetDirect(true))
	if err != nil {
		return probeError("connect uninitialized fixture", err)
	}
	defer direct.Disconnect(ctx)
	member := bson.D{{Key: "_id", Value: 0}, {Key: "host", Value: net.JoinHostPort("localhost", port)}}
	config := bson.D{{Key: "_id", Value: replicaName}, {Key: "members", Value: bson.A{member}}}
	if err := direct.Database("admin").RunCommand(ctx, bson.D{{Key: "replSetInitiate", Value: config}}).Err(); err != nil {
		return probeError("initialize isolated replica set", err)
	}
	primary, err := mongo.Connect(options.Client().SetHosts([]string{address}).SetReplicaSet(replicaName))
	if err != nil {
		return probeError("connect fixture replica set", err)
	}
	defer primary.Disconnect(ctx)
	if err := primary.Ping(ctx, readpref.Primary()); err != nil {
		return probeError("select fixture primary", err)
	}
	if err := createUser(ctx, primary.Database("admin"), fixtureAdmin, password, mongoRole{Role: "root", DB: "admin"}); err != nil {
		return probeError("create first fixture user through loopback bootstrap", err)
	}
	return nil
}

func createUser(ctx context.Context, admin *mongo.Database, user, password string, role mongoRole) error {
	return admin.RunCommand(ctx, bson.D{{Key: "createUser", Value: user}, {Key: "pwd", Value: password},
		{Key: "roles", Value: bson.A{role}}, {Key: "writeConcern", Value: bson.D{{Key: "w", Value: "majority"}}}}).Err()
}

func authOptions(address, user, password string) *options.ClientOptions {
	return options.Client().SetHosts([]string{address}).SetReplicaSet(replicaName).SetAuth(options.Credential{
		AuthSource: "admin", Username: user, Password: password,
	})
}

func verifyRole(ctx context.Context, app *mongo.Client, expected mongoRole, report *receipt) error {
	var status struct {
		AuthInfo struct {
			Roles []mongoRole `bson:"authenticatedUserRoles"`
			Users []struct {
				User string `bson:"user"`
				DB   string `bson:"db"`
			} `bson:"authenticatedUsers"`
		} `bson:"authInfo"`
	}
	if err := app.Database("admin").RunCommand(ctx, bson.D{{Key: "connectionStatus", Value: 1}}).Decode(&status); err != nil {
		return probeError("verify authenticated app role", err)
	}
	report.Roles = status.AuthInfo.Roles
	users := status.AuthInfo.Users
	if len(users) != 1 || users[0].User != appUser || users[0].DB != "admin" ||
		len(report.Roles) != 1 || report.Roles[0] != expected {
		return errors.New("bulk command must use only the expected Execution user and database role")
	}
	return nil
}

func inTransaction(ctx context.Context, app *mongo.Client, commit bool, apply func(context.Context) error) error {
	session, err := app.StartSession()
	if err != nil {
		return probeError("open app transaction session", err)
	}
	defer session.EndSession(ctx)
	if err := session.StartTransaction(options.Transaction().SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Snapshot()).SetWriteConcern(writeconcern.Majority())); err != nil {
		return probeError("start app snapshot transaction", err)
	}
	tx := mongo.NewSessionContext(ctx, session)
	if err := apply(tx); err != nil {
		_ = session.AbortTransaction(tx)
		return err
	}
	if !commit {
		// A failed ordered bulk may already have aborted on the server.
		// The scoped observer checks that no writes escaped either way.
		_ = session.AbortTransaction(tx)
		return nil
	}
	if err := session.CommitTransaction(tx); err != nil {
		return probeError("commit app transaction", err)
	}
	return nil
}

func executionInserts(id string) []insert {
	operations := make([]insert, 0, len(dispatchCollections))
	for _, collection := range dispatchCollections {
		operations = append(operations, insert{database: executionDB, collection: collection, id: id})
	}
	return operations
}

func bulkInsert(tx context.Context, app *mongo.Client, operations []insert) (bulkReply, error) {
	namespaces := make(bson.A, len(operations))
	writes := make(bson.A, len(operations))
	for index, operation := range operations {
		namespaces[index] = bson.D{{Key: "ns", Value: operation.database + "." + operation.collection}}
		document := bson.D{{Key: "_id", Value: operation.id}, {Key: "marker", Value: "bulk probe"}}
		writes[index] = bson.D{{Key: "insert", Value: index}, {Key: "document", Value: document}}
	}
	command := bson.D{{Key: "bulkWrite", Value: 1}, {Key: "ordered", Value: true}, {Key: "errorsOnly", Value: true},
		{Key: "ops", Value: writes}, {Key: "nsInfo", Value: namespaces}}
	var reply bulkReply
	err := app.Database("admin").RunCommand(tx, command).Decode(&reply)
	return reply, err
}

func countInserts(ctx context.Context, observer *mongo.Database, id string) (int, error) {
	total := 0
	for _, collection := range dispatchCollections {
		count, err := observer.Collection(collection).CountDocuments(ctx, bson.D{{Key: "_id", Value: id}})
		if err != nil {
			return 0, probeError("read majority observer receipt", err)
		}
		total += int(count)
	}
	return total, nil
}

func probeError(stage string, err error) error {
	var command mongo.CommandError
	if errors.As(err, &command) {
		return fmt.Errorf("%s (MongoDB command code %d)", stage, command.Code)
	}
	if err != nil {
		return fmt.Errorf("%s (%T)", stage, err)
	}
	return errors.New(stage)
}
