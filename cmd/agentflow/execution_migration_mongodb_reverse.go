// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"

	executionmongo "agentflow/internal/runstore/mongodb"
)

func (db executionDatabase) writeMySQLMongoReverseFence(ctx context.Context, action string, out io.Writer) error {
	if action == migrationMongoReversePlan && db.mongoOfflineMigration.offlineFamilyReturn {
		return db.writeMySQLMongoOfflineFamilyReturn(ctx, action, out)
	}
	handoff, err := db.mysqlMongoHandoffIntent()
	if err != nil {
		return err
	}
	settings := db.mongoOfflineMigration
	intent := executionmongo.MySQLMongoReverseFenceIntent{Handoff: handoff,
		AuthorizationSHA256: settings.reverseAuthorization, ReplicaSetID: settings.reverseReplicaSet}
	if err := intent.Validate(); err != nil {
		return err
	}
	setting := mongoMigrationFenceEnv
	if action != migrationMongoReverseFence {
		digest, err := hex.DecodeString(settings.reverseFenceProof)
		if err != nil || len(digest) != 32 || strings.ToLower(settings.reverseFenceProof) != settings.reverseFenceProof {
			return fmt.Errorf("%s requires the exact sealed receipt SHA-256 via -%s", action, mongoReverseFenceProofFlag)
		}
		setting = mongoMigrationReaderEnv
	}
	target, closeTarget, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(setting)), setting, action, "mantis-execution-mongodb-reverse-fence")
	if err != nil {
		return err
	}
	defer closeTarget()
	source, err := openMySQLMongoExportSource(ctx)
	if err != nil {
		return err
	}
	defer source.Close()
	if action == migrationMongoReversePlan {
		plan, err := executionmongo.PlanMongoMySQLReverse(ctx, target, source, intent, settings.reverseFenceProof)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, plan)
	}
	var receipt executionmongo.MySQLMongoReverseFenceReceipt
	if action == migrationMongoReverseFenceVerify {
		receipt, err = executionmongo.VerifyMySQLMongoReverseSource(ctx, target, source, intent, settings.reverseFenceProof)
	} else {
		receipt, err = executionmongo.SealMySQLMongoReverseSource(ctx, target, source, intent)
	}
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}
