// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"errors"
	"time"
)

const MongoMySQLLiveFamilyAttemptsTable = "execution_mongodb_family_live_child_attempts_v1"

// The live receipt is separate from the immutable v6 migration manifest.
const MongoMySQLLiveFamilyAttemptsDDL = `CREATE TABLE execution_mongodb_family_live_child_attempts_v1 (
 child_run_id VARCHAR(64) NOT NULL PRIMARY KEY,
 parent_run_id VARCHAR(64) NOT NULL,
 parent_node_id VARCHAR(128) NOT NULL,
 attempt INT NOT NULL CHECK (attempt > 0),
 project_id VARCHAR(128) NOT NULL,
 workflow_id VARCHAR(128) NOT NULL,
 workspace_run_id VARCHAR(64) NOT NULL,
 verified_stage_sha256 CHAR(64) NOT NULL,
 run_readback_sha256 CHAR(64) NOT NULL,
 created_at DATETIME(3) NOT NULL,
 UNIQUE KEY exact_parent_attempt (parent_run_id, parent_node_id, attempt)
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`

// CheckMongoMySQLFamilyPublicationBinding binds a transaction to the exact
// v6 candidate already checked by an independent reader. It is a data
// precondition and does not supply account or runtime authorization.
func CheckMongoMySQLFamilyPublicationBinding(ctx context.Context, conn mysqlReverseQueries, project, candidateSHA, stageSHA string) (time.Time, error) {
	var target MySQLReverseCandidate
	var archivePresent bool
	if err := conn.QueryRowContext(ctx, `SELECT @@GLOBAL.server_uuid, DATABASE(),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`,
		MongoMySQLNativeFamilyAttemptsTable).Scan(&target.ServerUUID, &target.Database, &archivePresent); err != nil ||
		!archivePresent || mysqlReverseCandidateIdentity(target) != candidateSHA {
		return time.Time{}, errors.New("MySQL family child publication differs from its verified candidate identity")
	}
	receipt, found, err := readMongoMySQLReverseCandidateReceipt(ctx, conn)
	if err != nil || !found || !validMongoMySQLStageReceiptFormat(receipt) || receipt.Source.Format != MongoMySQLReverseNativeFamilyFormat ||
		receipt.Source.ProjectID != project || receipt.CandidateIdentitySHA256 != candidateSHA || receipt.CompletedAt.IsZero() {
		return time.Time{}, errors.New("MySQL family child publication requires the committed v6 stage for its exact project")
	}
	digest, err := mysqlReverseReceiptSHA256(receipt)
	if err != nil || digest != stageSHA {
		return time.Time{}, errors.New("MySQL family child publication differs from its independently verified stage")
	}
	return receipt.CompletedAt, nil
}
