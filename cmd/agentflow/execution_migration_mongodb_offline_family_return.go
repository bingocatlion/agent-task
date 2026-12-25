// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

func (db executionDatabase) writeMySQLMongoOfflineFamilyReturn(ctx context.Context, action string, out io.Writer) error {
	settings := db.mongoOfflineMigration
	if settings.runtimeAccount != "" || settings.reverseAuthorization != "" || settings.reverseFenceProof != "" {
		return errors.New("offline settled family return uses the verified v3 stage without a runtime account, authorization or live reverse fence")
	}
	stage, candidate, err := db.mysqlMongoCandidateIntent()
	if err != nil {
		return err
	}
	original := executionmongo.MySQLMongoOfflineFamilyReturn{Stage: stage, Candidate: candidate,
		VerifiedStageSHA256: settings.verifiedStage, ReplicaSetID: settings.reverseReplicaSet,
		VerifiedNativeLineageSHA256: settings.familyHandoffVerifiedLineage}
	if action == migrationMongoReversePlan {
		var plan executionmongo.MongoMySQLOfflineFamilyReturnPlan
		err := db.withMySQLMongoOfflineFamilySources(ctx, action, func(source *mongo.Database, mysql *sql.DB) error {
			var err error
			plan, err = executionmongo.PlanMySQLMongoOfflineFamilyReturn(ctx, source, mysql, original)
			return err
		})
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, plan)
	}
	intent := original.MySQLCandidateIntent(settings.reverseTarget, settings.reverseStageSource)
	if err := intent.Validate(); err != nil {
		return err
	}
	setting, dsn := reverseMySQLReaderEnv, db.mysqlReverseReader
	if action == migrationMongoReverseStage {
		setting, dsn = reverseMySQLWriterEnv, db.mysqlReverseWriter
	}
	target, err := connectReverseMySQL(ctx, action, setting, dsn)
	if err != nil {
		return err
	}
	defer target.Close()
	if settings.verifyFamilySQLReadback {
		receipt, err := repo.VerifyMySQLMongoNativeFamilyReadback(ctx, target, intent, settings.reverseVerifiedStage)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	var receipt executionstorage.MongoMySQLReverseCandidateReceipt
	if action == migrationMongoReverseVerify {
		receipt, err = executionstorage.VerifyMongoMySQLReverseCandidate(ctx, target, intent)
	} else {
		receipt, err = executionstorage.StageMongoMySQLReverseCandidate(ctx, target, intent,
			func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
				return db.withMySQLMongoOfflineFamilySources(ctx, action, func(source *mongo.Database, mysql *sql.DB) error {
					return executionmongo.WithMySQLMongoOfflineFamilyReturn(ctx, source, mysql, original, settings.reverseStageSource, consume)
				})
			})
	}
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func (db executionDatabase) withMySQLMongoOfflineFamilySources(ctx context.Context, action string, consume func(*mongo.Database, *sql.DB) error) error {
	source, closeSource, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(mongoMigrationReaderEnv)),
		mongoMigrationReaderEnv, action, "mantis-execution-mongodb-offline-family-return")
	if err != nil {
		return err
	}
	defer closeSource()
	mysql, err := openMySQLMongoExportSource(ctx)
	if err != nil {
		return err
	}
	defer mysql.Close()
	return consume(source, mysql)
}
