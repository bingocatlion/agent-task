// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	mysqlMongoReverseFenceID   = "reverse-source"
	mysqlMongoReverseFenceKind = "mongodb-mysql-reverse-source-fence"
)

// MySQLMongoReverseFenceIntent names the authorized MongoDB source and pins
// the replica-set ID observed independently by the operator.
type MySQLMongoReverseFenceIntent struct {
	Handoff             MySQLMongoHandoffIntent `json:"handoff" bson:"handoff"`
	AuthorizationSHA256 string                  `json:"authorizationSha256" bson:"authorization_sha256"`
	ReplicaSetID        string                  `json:"replicaSetId" bson:"replica_set_id"`
}

func (intent MySQLMongoReverseFenceIntent) Validate() error {
	if err := intent.Handoff.Validate(); err != nil {
		return err
	}
	setID, err := bson.ObjectIDFromHex(intent.ReplicaSetID)
	if err != nil || setID.IsZero() || setID.Hex() != intent.ReplicaSetID || !mongoMigrationSHA(intent.AuthorizationSHA256) {
		return errors.New("MongoDB reverse source fence requires the exact authorization SHA-256 and replica-set ID")
	}
	return nil
}

type MySQLMongoReverseFenceReceipt struct {
	Kind           string                       `json:"kind" bson:"kind"`
	Version        int                          `json:"version" bson:"version"`
	Intent         MySQLMongoReverseFenceIntent `json:"intent" bson:"intent"`
	SnapshotSHA256 string                       `json:"snapshotSha256" bson:"snapshot_sha256"`
	Collections    int                          `json:"collections" bson:"collections"`
	Documents      int64                        `json:"documents" bson:"documents"`
	SealedAt       time.Time                    `json:"sealedAt" bson:"sealed_at"`
}

type mysqlMongoReverseFenceRecord struct {
	ID                            string `bson:"_id"`
	MySQLMongoReverseFenceReceipt `bson:",inline"`
}

// SealMySQLMongoReverseSource permanently closes guarded Worker startup for the
// authorized MongoDB candidate. First drain its processes, drop the runtime user
// with majority write concern, and narrow the stager to a fence-only insert.
// Keep the DBA outside both databases for the duration of the operation.
func SealMySQLMongoReverseSource(ctx context.Context, db *mongo.Database, mysql *sql.DB,
	intent MySQLMongoReverseFenceIntent,
) (MySQLMongoReverseFenceReceipt, error) {
	return checkMySQLMongoReverseSource(ctx, db, mysql, intent, "", true)
}

// VerifyMySQLMongoReverseSource rechecks the sealed contents using the read-only
// verifier after the DBA removes the fence stager with majority write concern.
func VerifyMySQLMongoReverseSource(ctx context.Context, db *mongo.Database, mysql *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256 string,
) (MySQLMongoReverseFenceReceipt, error) {
	if !mongoMigrationSHA(fenceSHA256) {
		return MySQLMongoReverseFenceReceipt{}, errors.New("MongoDB reverse source verification requires the exact sealed receipt SHA-256")
	}
	return checkMySQLMongoReverseSource(ctx, db, mysql, intent, fenceSHA256, false)
}

func checkMySQLMongoReverseSource(ctx context.Context, db *mongo.Database, mysql *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256 string, seal bool,
) (MySQLMongoReverseFenceReceipt, error) {
	return withMySQLMongoReverseSource(ctx, db, mysql, intent, fenceSHA256, seal, nil)
}

type mysqlMongoReverseSnapshotConsumer func(context.Context, mongoMigrationTarget, MySQLMongoReverseFenceReceipt,
	executionstorage.MySQLMongoProjectSnapshot, []executionstorage.MySQLReverseStageRow) error

func withMySQLMongoReverseSource(ctx context.Context, db *mongo.Database, mysql *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256 string, seal bool, consume mysqlMongoReverseSnapshotConsumer,
) (MySQLMongoReverseFenceReceipt, error) {
	return withMySQLMongoReverseSourceCommit(ctx, db, mysql, intent, fenceSHA256, seal, consume, nil)
}

type mysqlMongoReverseCommit func(string, func(context.Context) error) error

func withMySQLMongoReverseSourceCommit(ctx context.Context, db *mongo.Database, mysql *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256 string, seal bool, consume mysqlMongoReverseSnapshotConsumer,
	commit mysqlMongoReverseCommit,
) (MySQLMongoReverseFenceReceipt, error) {
	var zero MySQLMongoReverseFenceReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	candidate := intent.Handoff.Candidate
	account := candidate.Reader
	if seal {
		account = candidate.Stager
	}
	allowed := func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoReverseFencePrivilege(candidate, resource, action, seal)
	}
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, account, allowed)
	if err != nil {
		return zero, err
	}
	if mysql == nil {
		return zero, errors.New("MongoDB reverse source fence requires the original frozen MySQL source")
	}
	stage := intent.Handoff.Stage
	source := executionstorage.MySQLMongoHandoffSource{ProjectID: stage.ProjectID, BatchID: stage.BatchID,
		IdentitySHA256: stage.SourceIdentitySHA256, ExportSHA256: stage.SourceSHA256, CandidateSHA256: stage.TargetIdentitySHA256}
	readHistory := func(ctx context.Context) (executionstorage.MySQLMongoOfflineHistory, error) {
		return transaction(ctx, target.execution.Client(), func(tx context.Context) (executionstorage.MySQLMongoOfflineHistory, error) {
			_, stage, err := readMySQLMongoReverseForwardHandoff(tx, target, intent)
			return stage.frozenSourceHistory(), err
		})
	}
	var result MySQLMongoReverseFenceReceipt
	apply := func(originalUUID string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
		checkSource func(context.Context) error,
	) error {
		before, err := inspectMySQLMongoReverseIsolation(ctx, target, intent, seal)
		if err != nil {
			return err
		}
		journal := true
		concern := &writeconcern.WriteConcern{W: "majority", Journal: &journal}
		result, err = transactionWithWriteConcern(ctx, target.execution.Client(), concern,
			func(tx context.Context) (MySQLMongoReverseFenceReceipt, error) {
				fence, err := snapshotMySQLMongoReverseFence(tx, target, intent, original, before.Collections, fenceSHA256, seal, checkSource)
				if err != nil || consume == nil {
					return fence, err
				}
				return fence, consume(tx, target, fence, original, baseline)
			})
		if err != nil {
			return err
		}
		validate := func(ctx context.Context) error {
			return checkMySQLMongoReverseSnapshotBoundary(ctx, target, intent, seal, before,
				func() error { return checkMySQLMongoAccount(ctx, target.execution, account, allowed) }, checkSource)
		}
		if err := validate(ctx); err != nil || commit == nil {
			return err
		}
		return commit(originalUUID, func(ctx context.Context) error {
			if err := validate(ctx); err != nil {
				return err
			}
			observed, err := transactionWithWriteConcern(ctx, target.execution.Client(), concern,
				func(tx context.Context) (MySQLMongoReverseFenceReceipt, error) {
					return snapshotMySQLMongoReverseFence(tx, target, intent, original, before.Collections, fenceSHA256, false, checkSource)
				})
			if err != nil {
				return err
			}
			if observed != result {
				return errors.New("MongoDB reverse source fence receipt changed before MySQL staging commit")
			}
			return validate(ctx)
		})
	}
	if consume == nil {
		applyFence := func(original executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
			return apply("", original, nil, checkSource)
		}
		if seal && intent.Handoff.FrozenInsightSHA256 != "" {
			err = executionstorage.WithMySQLMongoReverseSealSource(ctx, mysql, source, readHistory, applyFence)
		} else {
			err = executionstorage.WithMySQLMongoHandoffSourceWithHistory(ctx, mysql, source, true, readHistory, applyFence)
		}
	} else {
		err = executionstorage.WithMySQLMongoReverseBaselineWithHistory(ctx, mysql, source, readHistory, apply)
	}
	if err != nil {
		return zero, err
	}
	return result, nil
}

func checkMySQLMongoReverseSnapshotBoundary(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoReverseFenceIntent,
	seal bool, before mysqlMongoReverseIsolation, checkAccount func() error, checkSource func(context.Context) error,
) error {
	after, err := inspectMySQLMongoReverseIsolation(ctx, target, intent, seal)
	if err != nil {
		return err
	}
	if before.Primary != after.Primary || !slices.Equal(before.Collections, after.Collections) {
		return errors.New("MongoDB reverse source primary or collection identity changed during the fence operation")
	}
	if err := checkAccount(); err != nil {
		return err
	}
	return checkSource(ctx)
}

func allowedMySQLMongoReverseFencePrivilege(candidate MySQLMongoCandidate, resource bson.Raw, action string, seal bool) bool {
	if allowedMySQLMongoPrivilege(candidate, resource, action, false) {
		return true
	}
	if !seal && allowedMySQLMongoNativeWriteBlockRead(resource, action) {
		return true
	}
	cluster, _ := resource.Lookup("cluster").BooleanOK()
	if cluster {
		return action == "inprog" || action == "replSetGetConfig"
	}
	db, _ := resource.Lookup("db").StringValueOK()
	collection, hasCollection := resource.Lookup("collection").StringValueOK()
	if seal && action == "viewUser" && db == candidate.Reader.Database && hasCollection && collection == "" {
		return true
	}
	return seal && action == "insert" && db == candidate.Database && collection == mysqlMongoRuntimeFence
}

func rejectMySQLMongoReverseFence(ctx context.Context, db *mongo.Database) error {
	err := db.Collection(mysqlMongoRuntimeFence).FindOne(ctx, idFilter(mysqlMongoReverseFenceID)).Err()
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return errors.New("MongoDB candidate guarded runtime startup is closed by its reverse source fence")
	}
	return nil
}

func readMySQLMongoReverseForwardHandoff(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoReverseFenceIntent,
) (MySQLMongoHandoffReceipt, mysqlMongoVerifiedStage, error) {
	handoff, stage, err := readExactMySQLMongoHandoffWithStage(ctx, target, intent.Handoff, "authorized")
	if err != nil {
		return MySQLMongoHandoffReceipt{}, mysqlMongoVerifiedStage{}, err
	}
	authorization, err := hashMySQLMongoReport(handoff)
	if err != nil || !handoff.RuntimeWriterAuthorized || authorization != intent.AuthorizationSHA256 {
		return MySQLMongoHandoffReceipt{}, mysqlMongoVerifiedStage{}, errors.New("MongoDB reverse source fence requires the exact authorized handoff receipt")
	}
	return handoff, stage, nil
}

func snapshotMySQLMongoReverseFence(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoReverseFenceIntent,
	source executionstorage.MySQLMongoProjectSnapshot, collections []mysqlMongoReverseCollection, fenceSHA256 string, seal bool,
	checkSource func(context.Context) error,
) (MySQLMongoReverseFenceReceipt, error) {
	var zero MySQLMongoReverseFenceReceipt
	handoff, stage, err := readMySQLMongoReverseForwardHandoff(ctx, target, intent)
	if err != nil {
		return zero, err
	}
	if !stage.matchesFrozenSourceHistory(source.Plan) || source.OriginalDeliverySHA != handoff.OriginalDeliverySHA256 {
		return zero, errors.New("MongoDB reverse forward stage coverage differs from the frozen original MySQL proof")
	}
	if err := checkMySQLMongoRuntimeStopped(ctx, target.execution); err != nil {
		return zero, err
	}
	if handoff.OriginalDeliverySHA256 != "" {
		digest, err := verifyMySQLMongoOriginalDelivery(ctx, target.execution, source)
		if err != nil || digest != handoff.NativeRepositoriesSHA256 {
			return zero, errors.New("MongoDB reverse original delivery differs from the authorized repository BSON")
		}
	}
	if err := checkMySQLMongoReverseProjectScope(ctx, target.execution, intent.Handoff.Stage.ProjectID); err != nil {
		return zero, err
	}
	fences := target.execution.Collection(mysqlMongoRuntimeFence)
	var stored mysqlMongoReverseFenceRecord
	err = fences.FindOne(ctx, idFilter(mysqlMongoReverseFenceID)).Decode(&stored)
	hasFence := err == nil
	if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return zero, err
	}
	if !hasFence && !seal {
		return zero, errors.New("MongoDB reverse source fence was not sealed")
	}
	wantFences := int64(1)
	if hasFence {
		wantFences++
	}
	_, hasTarget, err := readMySQLMongoReverseTargetBinding(ctx, target.execution)
	if err != nil {
		return zero, err
	}
	if hasTarget {
		if !hasFence {
			return zero, errors.New("MongoDB reverse source cannot bind a target before its snapshot is sealed")
		}
		wantFences++
	}
	if count, err := fences.CountDocuments(ctx, bson.D{}, options.Count().SetLimit(wantFences+1)); err != nil || count != wantFences {
		return zero, errors.New("MongoDB reverse source contains unexpected runtime fence records")
	}
	result, err := digestMySQLMongoReverseSnapshot(ctx, target.execution, collections)
	if err != nil {
		return zero, err
	}
	result.Intent = intent
	if hasFence {
		result.SealedAt = stored.SealedAt
		if stored.SealedAt.IsZero() || stored.SealedAt.Before(handoff.DecidedAt) || stored.MySQLMongoReverseFenceReceipt != result {
			return zero, errors.New("MongoDB reverse source snapshot or exact fence intent changed after sealing")
		}
		if fenceSHA256 != "" {
			digest, err := hashMySQLMongoReport(result)
			if err != nil || digest != fenceSHA256 {
				return zero, errors.New("MongoDB reverse source fence receipt differs from its supplied SHA-256")
			}
		}
		return result, nil
	}
	result.SealedAt = time.Now().UTC().Truncate(time.Millisecond)
	if result.SealedAt.Before(handoff.DecidedAt) {
		return zero, errors.New("MongoDB reverse source fence clock predates authorization")
	}
	if _, err := fences.InsertOne(ctx, mysqlMongoReverseFenceRecord{ID: mysqlMongoReverseFenceID, MySQLMongoReverseFenceReceipt: result}); err != nil {
		if mongo.IsDuplicateKeyError(err) {
			return zero, errWriteRace
		}
		return zero, classifyMySQLMongoWrite(err)
	}
	if err := checkSource(ctx); err != nil {
		return zero, err
	}
	return result, nil
}

func checkMySQLMongoReverseProjectScope(ctx context.Context, db *mongo.Database, projectID string) error {
	projects := db.Collection(projectEntries)
	if count, err := projects.CountDocuments(ctx, bson.D{}, options.Count().SetLimit(2)); err != nil || count != 1 {
		return errors.New("MongoDB reverse source must contain exactly one authorized project")
	}
	if err := projects.FindOne(ctx, idFilter(projectID), options.FindOne().SetCollation(&options.Collation{Locale: "simple"})).Err(); err != nil {
		return errors.New("MongoDB reverse source project differs from the authorized project")
	}
	return nil
}

func digestMySQLMongoReverseSnapshot(ctx context.Context, db *mongo.Database,
	collections []mysqlMongoReverseCollection,
) (MySQLMongoReverseFenceReceipt, error) {
	var zero MySQLMongoReverseFenceReceipt
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	if err := writer.Encode("mongodb-mysql-reverse-source-bson-v1"); err != nil {
		return zero, err
	}
	result := MySQLMongoReverseFenceReceipt{Kind: mysqlMongoReverseFenceKind, Version: 1, Collections: len(collections)}
	for _, collection := range collections {
		if err := checkMySQLMongoReverseTTLRows(ctx, db.Collection(collection.Name), collection.TTLField); err != nil {
			return zero, err
		}
		if err := writer.Encode(collection); err != nil {
			return zero, err
		}
		filter := bson.D{}
		if collection.Name == mysqlMongoRuntimeFence {
			filter = idFilter(mysqlMongoFenceID)
		}
		cursor, err := db.Collection(collection.Name).Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetCollation(&options.Collation{Locale: "simple"}))
		if err != nil {
			return zero, err
		}
		for cursor.Next(ctx) {
			if err := writer.Encode([]byte(cursor.Current)); err != nil {
				cursor.Close(ctx)
				return zero, err
			}
			result.Documents++
		}
		err = cursor.Err()
		cursor.Close(ctx)
		if err != nil {
			return zero, err
		}
	}
	result.SnapshotSHA256 = hex.EncodeToString(digest.Sum(nil))
	return result, nil
}
