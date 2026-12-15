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

func (db executionDatabase) writeMySQLMongoReverseCandidate(ctx context.Context, action string, out io.Writer) error {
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
	intent := fence.MySQLReverseCandidateIntent(settings.reverseTarget, settings.reverseFenceProof, settings.reverseStageSource)
	if err := intent.Validate(); err != nil {
		return fmt.Errorf("%s: %w", action, err)
	}
	setting, dsn := reverseMySQLReaderEnv, db.mysqlReverseReader
	if action == migrationMongoReverseStage {
		setting, dsn = reverseMySQLWriterEnv, db.mysqlReverseWriter
	}
	candidate, err := connectReverseMySQL(ctx, action, setting, dsn)
	if err != nil {
		return err
	}
	defer candidate.Close()
	var receipt executionstorage.MongoMySQLReverseCandidateReceipt
	if action == migrationMongoReverseVerify {
		receipt, err = executionstorage.VerifyMongoMySQLReverseCandidate(ctx, candidate, intent)
	} else {
		receipt, err = executionstorage.StageMongoMySQLReverseCandidate(ctx, candidate, intent,
			func(ctx context.Context, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error) error {
				source, closeSource, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(mongoMigrationReaderEnv)),
					mongoMigrationReaderEnv, action, "mantis-execution-mongodb-reverse-stage")
				if err != nil {
					return err
				}
				defer closeSource()
				original, err := openMySQLMongoExportSource(ctx)
				if err != nil {
					return err
				}
				defer original.Close()
				return executionmongo.WithMongoMySQLReverseCandidateSource(ctx, source, original, fence,
					settings.reverseFenceProof, settings.reverseStageSource, consume)
			})
	}
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
