// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func (db executionDatabase) writeMySQLMongoReverseHandoff(ctx context.Context, action string, out io.Writer) error {
	if db.mongoOfflineMigration.offlineFamilyReturn {
		return db.writeMySQLMongoNativeFamilyHandoff(ctx, action, out)
	}
	handoff, err := db.mysqlMongoHandoffIntent()
	if err != nil {
		return err
	}
	settings := db.mongoOfflineMigration
	fence := executionmongo.MySQLMongoReverseFenceIntent{Handoff: handoff,
		AuthorizationSHA256: settings.reverseAuthorization, ReplicaSetID: settings.reverseReplicaSet}
	if err := fence.Validate(); err != nil {
		return err
	}
	intent := executionstorage.MongoMySQLReverseHandoffIntent{
		Stage:               fence.MySQLReverseCandidateIntent(settings.reverseTarget, settings.reverseFenceProof, settings.reverseStageSource),
		OperatorAccount:     settings.reverseOperator,
		RuntimeAccount:      settings.reverseRuntime,
		VerifiedStageSHA256: settings.reverseVerifiedStage,
	}
	if err := intent.Validate(); err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	setting, dsn := reverseMySQLHandoffEnv, db.mysqlReverseHandoff
	if action == migrationMongoReverseHandoffVerify {
		setting, dsn = reverseMySQLReaderEnv, db.mysqlReverseReader
	}
	candidate, err := connectReverseMySQL(ctx, action, setting, dsn)
	if err != nil {
		return err
	}
	defer candidate.Close()
	var receipt executionstorage.MongoMySQLReverseHandoffReceipt
	if action == migrationMongoReverseHandoffVerify {
		receipt, err = executionstorage.VerifyMongoMySQLReverseHandoff(ctx, candidate, intent)
	} else {
		receipt, err = executionstorage.DecideMongoMySQLReverseHandoff(ctx, candidate, intent, action == migrationMongoReverseAuthorize,
			func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
				source, closeSource, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(mongoMigrationReaderEnv)),
					mongoMigrationReaderEnv, action, "mantis-execution-mongodb-reverse-handoff")
				if err != nil {
					return err
				}
				defer closeSource()
				original, err := openMySQLMongoExportSource(ctx)
				if err != nil {
					return err
				}
				defer original.Close()
				return executionmongo.WithMongoMySQLReverseHandoffSource(ctx, source, original, fence, intent, consume)
			})
	}
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
