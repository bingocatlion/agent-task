// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"errors"
	"io"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

func (db executionDatabase) writeMySQLMongoNativeFamilyHandoff(ctx context.Context, action string, out io.Writer) error {
	settings := db.mongoOfflineMigration
	if settings.runtimeAccount != "" || settings.reverseAuthorization != "" || settings.reverseFenceProof != "" {
		return errors.New("MongoDB native family handoff uses the fenced v6 return plan and ordinary SQL readback")
	}
	if settings.familyHandoffVerifiedLineage == "" || settings.nativeFamilyRunReadbackSHA == "" {
		return errors.New("MongoDB native family handoff requires native lineage and ordinary SQL readback SHA-256 values")
	}
	stage, candidate, err := db.mysqlMongoCandidateIntent()
	if err != nil {
		return err
	}
	original := executionmongo.MySQLMongoOfflineFamilyReturn{Stage: stage, Candidate: candidate,
		VerifiedStageSHA256: settings.verifiedStage, ReplicaSetID: settings.reverseReplicaSet,
		VerifiedNativeLineageSHA256: settings.familyHandoffVerifiedLineage}
	intent := executionstorage.MongoMySQLReverseHandoffIntent{
		Stage:           original.MySQLCandidateIntent(settings.reverseTarget, settings.reverseStageSource),
		OperatorAccount: settings.reverseOperator, RuntimeAccount: settings.reverseRuntime,
		VerifiedStageSHA256: settings.reverseVerifiedStage, NativeFamilyReadbackSHA256: settings.nativeFamilyRunReadbackSHA,
	}
	if err := intent.Validate(); err != nil {
		return err
	}
	verify := action == migrationMongoReverseHandoffVerify
	setting, dsn := reverseMySQLHandoffEnv, db.mysqlReverseHandoff
	if verify {
		setting, dsn = reverseMySQLReaderEnv, db.mysqlReverseReader
	}
	target, err := connectReverseMySQL(ctx, action, setting, dsn)
	if err != nil {
		return err
	}
	defer target.Close()
	readback := repo.MySQLNativeFamilyHandoffReadback(settings.reverseVerifiedStage)
	source := func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
		return db.withMySQLMongoOfflineFamilySources(ctx, action, func(source *mongo.Database, mysql *sql.DB) error {
			return executionmongo.WithMySQLMongoOfflineFamilyReturn(ctx, source, mysql, original, settings.reverseStageSource, consume)
		})
	}
	if settings.nativeFamilyAPIAccount != "" || settings.nativeFamilyWorkerAuthSHA != "" {
		api := executionstorage.MongoMySQLNativeFamilyAPIAuthorityIntent{Handoff: intent,
			APIAccount: settings.nativeFamilyAPIAccount, WorkerAuthorizationSHA256: settings.nativeFamilyWorkerAuthSHA}
		var receipt executionstorage.MongoMySQLNativeFamilyAPIAuthority
		if verify {
			receipt, err = executionstorage.VerifyMongoMySQLNativeFamilyAPI(ctx, target, api, readback)
		} else {
			receipt, err = executionstorage.AuthorizeMongoMySQLNativeFamilyAPI(ctx, target, api, source, readback)
		}
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	var receipt executionstorage.MongoMySQLReverseHandoffReceipt
	if verify {
		receipt, err = executionstorage.VerifyMongoMySQLNativeFamilyHandoff(ctx, target, intent, readback)
	} else {
		receipt, err = executionstorage.DecideMongoMySQLNativeFamilyHandoff(ctx, target, intent,
			action == migrationMongoReverseAuthorize, source, readback)
	}
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
