// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

// MySQLReverseCandidateIntent derives the destination's expected source proof
// from the same exact guarded intent used for sealing the MongoDB source.
func (intent MySQLMongoReverseFenceIntent) MySQLReverseCandidateIntent(candidate executionstorage.MySQLReverseCandidate,
	fenceSHA256, sourceSHA256 string,
) executionstorage.MongoMySQLReverseCandidateIntent {
	return executionstorage.MongoMySQLReverseCandidateIntent{Candidate: candidate,
		Source: mongoReverseStageSourceProof(intent, fenceSHA256, sourceSHA256)}
}

func mongoReverseStageSourceProof(intent MySQLMongoReverseFenceIntent, fenceSHA256, sourceSHA256 string) executionstorage.MongoMySQLReverseSourceProof {
	stage := intent.Handoff.Stage
	return executionstorage.MongoMySQLReverseSourceProof{
		ProjectID: stage.ProjectID, ForwardBatchID: stage.BatchID, OriginalMySQLIdentitySHA256: stage.SourceIdentitySHA256,
		OriginalMySQLSHA256: stage.SourceSHA256, MongoCandidateSHA256: stage.TargetIdentitySHA256, MongoReplicaSetID: intent.ReplicaSetID,
		AuthorizationSHA256: intent.AuthorizationSHA256, FenceSHA256: fenceSHA256, SourceSHA256: sourceSHA256,
	}
}

// WithMongoMySQLReverseCandidateSource holds the original MySQL global read
// lock through consumption and commit. The consumer gets a complete second
// snapshot check to run after staging rows and before committing them.
func WithMongoMySQLReverseCandidateSource(ctx context.Context, db *mongo.Database, original *sql.DB,
	intent MySQLMongoReverseFenceIntent, fenceSHA256, sourceSHA256 string,
	consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error,
) error {
	if consume == nil || !mongoMigrationSHA(fenceSHA256) || !mongoMigrationSHA(sourceSHA256) {
		return errors.New("MongoDB reverse MySQL stage requires the sealed source and exact typed plan SHA-256 values")
	}
	var input MongoMySQLReverseStageInput
	_, err := withMySQLMongoReverseSourceCommit(ctx, db, original, intent, fenceSHA256, false,
		func(tx context.Context, target mongoMigrationTarget, fence MySQLMongoReverseFenceReceipt,
			baseline executionstorage.MySQLMongoProjectSnapshot, rows []executionstorage.MySQLReverseStageRow,
		) error {
			var err error
			input, err = collectMongoMySQLReverseRows(tx, target, fence, fenceSHA256, baseline, rows)
			if err != nil {
				return err
			}
			if input.Plan.SourceSHA256 != sourceSHA256 {
				return errors.New("MongoDB reverse typed rows differ from the exact source SHA-256")
			}
			return nil
		}, func(originalUUID string, recheck func(context.Context) error) error {
			proof := mongoReverseStageSourceProof(intent, fenceSHA256, sourceSHA256)
			switch input.Plan.Version {
			case 1:
			case executionstorage.MySQLMongoIssueDispatchExportVersion, executionstorage.MongoMySQLReverseNativeIssueFormat, executionstorage.MongoMySQLReverseOriginalDeliveryFormat:
				proof.Format = input.Plan.Version
			default:
				return errors.New("unsupported MongoDB reverse source plan version")
			}
			return consume(executionstorage.MongoMySQLReverseCandidateInput{Proof: proof, OriginalServerUUID: originalUUID,
				MongoSnapshotSHA256: input.Plan.MongoSnapshotSHA256, Counts: input.Plan.Counts, Rows: input.Rows}, recheck)
		})
	return err
}
