// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"io"
	"os"
	"strings"

	executionmongo "agentflow/internal/runstore/mongodb"
)

const (
	migrationMongoFamilyHandoffPreflight = "migration-mongodb-verify-family-handoff"
	mongoFamilyHandoffSourceReaderFlag   = "db-mongodb-source-reader-account"
	mongoFamilyHandoffLineageFlag        = "db-mongodb-verified-family-lineage-sha256"
)

func (db executionDatabase) writeMySQLMongoFamilyHandoffPreflight(ctx context.Context, out io.Writer) error {
	const action = migrationMongoFamilyHandoffPreflight
	handoff, err := db.mysqlMongoHandoffIntent()
	if err != nil {
		return err
	}
	settings := db.mongoOfflineMigration
	intent := executionmongo.MySQLMongoFamilyHandoffPreflightIntent{Handoff: handoff,
		SourceReaderAccount: settings.familyHandoffSourceReader, VerifiedLineageSHA256: settings.familyHandoffVerifiedLineage}
	reader, closeReader, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(mongoMigrationReaderEnv)),
		mongoMigrationReaderEnv, action, "mantis-execution-mongodb-family-preflight-reader")
	if err != nil {
		return err
	}
	defer closeReader()
	writer, closeWriter, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(mongoMigrationHandoffEnv)),
		mongoMigrationHandoffEnv, action, "mantis-execution-mongodb-family-preflight-writer")
	if err != nil {
		return err
	}
	defer closeWriter()
	receipt, err := executionmongo.VerifyMySQLMongoFamilyHandoffPreflight(ctx, reader, writer, intent, openMySQLMongoExportSource)
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
