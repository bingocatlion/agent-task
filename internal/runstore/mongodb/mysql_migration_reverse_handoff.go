// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	mysqlMongoReverseTargetID = "reverse-target"
	mongoWriteBlockDB         = "config"
	mongoWriteBlockCollection = "user_writes_critical_sections"
)

type mysqlMongoReverseTargetBinding struct {
	CandidateServerUUID string `bson:"candidate_server_uuid"`
	CandidateDatabase   string `bson:"candidate_database"`
	AuthorizationSHA256 string `bson:"authorization_sha256"`
	FenceSHA256         string `bson:"fence_sha256"`
	ReverseSourceSHA256 string `bson:"reverse_source_sha256"`
	VerifiedStageSHA256 string `bson:"verified_stage_sha256"`
}

// WithMongoMySQLReverseHandoffSource holds the prior MySQL lock through the
// candidate decision and rechecks the exact sealed MongoDB snapshot, singleton
// bound target, durable native write block and dedicated source account.
func WithMongoMySQLReverseHandoffSource(ctx context.Context, db *mongo.Database, original *sql.DB,
	fence MySQLMongoReverseFenceIntent, intent executionstorage.MongoMySQLReverseHandoffIntent,
	consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error,
) error {
	if consume == nil {
		return errors.New("MongoDB reverse handoff requires a candidate decision consumer")
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	source := mongoReverseStageSourceProof(fence, intent.Stage.Source.FenceSHA256, intent.Stage.Source.SourceSHA256)
	source.Format = intent.Stage.Source.Format
	if db == nil || source != intent.Stage.Source {
		return errors.New("MongoDB reverse handoff requires the exact sealed candidate and typed stage proof")
	}
	candidate := intent.Stage.Candidate
	want := mysqlMongoReverseTargetBinding{CandidateServerUUID: candidate.ServerUUID, CandidateDatabase: candidate.Database,
		AuthorizationSHA256: fence.AuthorizationSHA256, FenceSHA256: intent.Stage.Source.FenceSHA256,
		ReverseSourceSHA256: intent.Stage.Source.SourceSHA256, VerifiedStageSHA256: intent.VerifiedStageSHA256}
	validate := func(ctx context.Context) error {
		actual, found, err := readMySQLMongoReverseTargetBinding(ctx, db)
		if err != nil {
			return err
		}
		if !found || actual != want {
			return errors.New("MongoDB reverse handoff requires the exact bound MySQL candidate and verified stage")
		}
		return checkMySQLMongoNativeWriteBlock(ctx, db)
	}
	return WithMongoMySQLReverseCandidateSource(ctx, db, original, fence, want.FenceSHA256, want.ReverseSourceSHA256,
		func(input executionstorage.MongoMySQLReverseCandidateInput, recheck func(context.Context) error) error {
			if err := validate(ctx); err != nil {
				return err
			}
			return consume(input, func(ctx context.Context) error {
				if err := recheck(ctx); err != nil {
					return err
				}
				return validate(ctx)
			})
		})
}

func readMySQLMongoReverseTargetBinding(ctx context.Context, db *mongo.Database) (mysqlMongoReverseTargetBinding, bool, error) {
	var binding mysqlMongoReverseTargetBinding
	var raw bson.Raw
	err := executionDatabase(db).Collection(mysqlMongoRuntimeFence).FindOne(ctx, idFilter(mysqlMongoReverseTargetID)).Decode(&raw)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return binding, false, nil
	}
	if err != nil {
		return binding, false, err
	}
	if err := requireMongoReverseFields(raw, "reverse target binding", "_id", "candidate_server_uuid", "candidate_database",
		"authorization_sha256", "fence_sha256", "reverse_source_sha256", "verified_stage_sha256"); err != nil {
		return binding, false, err
	}
	if err := bson.Unmarshal(raw, &binding); err != nil || len(binding.CandidateServerUUID) != 36 || binding.CandidateDatabase == "" ||
		!mongoMigrationSHA(binding.AuthorizationSHA256) || !mongoMigrationSHA(binding.FenceSHA256) ||
		!mongoMigrationSHA(binding.ReverseSourceSHA256) || !mongoMigrationSHA(binding.VerifiedStageSHA256) {
		return mysqlMongoReverseTargetBinding{}, false, errors.New("MongoDB reverse source has an invalid bound MySQL candidate record")
	}
	return binding, true, nil
}

func allowedMySQLMongoNativeWriteBlockRead(resource bson.Raw, action string) bool {
	database, db := resource.Lookup("db").StringValueOK()
	collection, coll := resource.Lookup("collection").StringValueOK()
	return action == "find" && db && coll && database == mongoWriteBlockDB && collection == mongoWriteBlockCollection
}

func checkMySQLMongoNativeWriteBlock(ctx context.Context, db *mongo.Database) error {
	// MongoDB 7 persists the global write block in this recoverable critical
	// section. Read it on the primary with majority concern and fail closed if
	// the deployed server cannot prove this exact global state.
	metadata := executionDatabase(db.Client().Database(mongoWriteBlockDB))
	rows, err := metadata.Collection(mongoWriteBlockCollection).Find(ctx, bson.D{}, options.Find().SetLimit(2))
	if err != nil {
		return errors.New("MongoDB reverse handoff could not audit its native majority write block")
	}
	defer rows.Close(ctx)
	var markers []bson.Raw
	if err := rows.All(ctx, &markers); err != nil {
		return errors.New("MongoDB reverse handoff could not read its native majority write block")
	}
	if len(markers) != 1 || !mongoReverseNativeWriteBlock(markers[0]) {
		return errors.New("MongoDB reverse handoff requires an exact native majority global write block")
	}
	return nil
}

func mongoReverseNativeWriteBlock(raw bson.Raw) bool {
	if requireMongoReverseFields(raw, "global write block", "_id", "blockNewUserShardedDDL", "blockUserWrites") != nil {
		return false
	}
	namespace, hasNamespace := raw.Lookup("_id").StringValueOK()
	ddl, hasDDL := raw.Lookup("blockNewUserShardedDDL").BooleanOK()
	writes, hasWrites := raw.Lookup("blockUserWrites").BooleanOK()
	return hasNamespace && namespace == "" && hasDDL && !ddl && hasWrites && writes
}
