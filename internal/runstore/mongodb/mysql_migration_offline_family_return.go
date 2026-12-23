// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"database/sql"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// MySQLMongoOfflineFamilyReturn pins an independent v3 stage receipt from an
// unactivated candidate. It neither carries nor issues runtime authority.
type MySQLMongoOfflineFamilyReturn struct {
	Stage               MySQLMongoProjectMigration
	Candidate           MySQLMongoCandidate
	VerifiedStageSHA256 string
	ReplicaSetID        string
}

type MongoMySQLOfflineFamilyReturnPlan struct {
	Kind                string                                        `json:"kind"`
	Version             int                                           `json:"version"`
	Proof               executionstorage.MongoMySQLReverseSourceProof `json:"source"`
	MongoSnapshotSHA256 string                                        `json:"mongoSnapshotSha256"`
	OriginalRunIDs      []string                                      `json:"originalRunIds"`
	Counts              map[string]int                                `json:"counts"`
}

func (intent MySQLMongoOfflineFamilyReturn) validate() error {
	if err := intent.Stage.Validate(intent.Candidate); err != nil {
		return err
	}
	replica, err := bson.ObjectIDFromHex(intent.ReplicaSetID)
	if err != nil || replica.IsZero() || replica.Hex() != intent.ReplicaSetID || !mongoMigrationSHA(intent.VerifiedStageSHA256) {
		return errors.New("offline settled family return requires the exact v3 receipt hash and MongoDB replica-set ID")
	}
	return nil
}

func (intent MySQLMongoOfflineFamilyReturn) MySQLCandidateIntent(candidate executionstorage.MySQLReverseCandidate,
	sourceSHA256 string,
) executionstorage.MongoMySQLReverseCandidateIntent {
	return executionstorage.MongoMySQLReverseCandidateIntent{Candidate: candidate, Source: intent.sourceProof(sourceSHA256)}
}

func (intent MySQLMongoOfflineFamilyReturn) sourceProof(sourceSHA256 string) executionstorage.MongoMySQLReverseSourceProof {
	stage := intent.Stage
	return executionstorage.MongoMySQLReverseSourceProof{ProjectID: stage.ProjectID, ForwardBatchID: stage.BatchID,
		OriginalMySQLIdentitySHA256: stage.SourceIdentitySHA256, OriginalMySQLSHA256: stage.SourceSHA256,
		MongoCandidateSHA256: stage.TargetIdentitySHA256, MongoReplicaSetID: intent.ReplicaSetID,
		OfflineStageSHA256: intent.VerifiedStageSHA256, SourceSHA256: sourceSHA256, Format: executionstorage.MongoMySQLReverseOfflineFamilyFormat}
}

func PlanMySQLMongoOfflineFamilyReturn(ctx context.Context, db *mongo.Database, original *sql.DB,
	intent MySQLMongoOfflineFamilyReturn,
) (MongoMySQLOfflineFamilyReturnPlan, error) {
	return withMySQLMongoOfflineFamilyReturn(ctx, db, original, intent, "", nil)
}

// WithMySQLMongoOfflineFamilyReturn holds the original MySQL read lock while
// staging and rechecks the Mongo native write block, exact data and identities
// again before the isolated MySQL candidate commits.
func WithMySQLMongoOfflineFamilyReturn(ctx context.Context, db *mongo.Database, original *sql.DB, intent MySQLMongoOfflineFamilyReturn,
	sourceSHA256 string, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error,
) error {
	if !mongoMigrationSHA(sourceSHA256) || consume == nil {
		return errors.New("offline settled family stage requires the exact typed return plan digest")
	}
	_, err := withMySQLMongoOfflineFamilyReturn(ctx, db, original, intent, sourceSHA256, consume)
	return err
}

func withMySQLMongoOfflineFamilyReturn(ctx context.Context, db *mongo.Database, original *sql.DB, intent MySQLMongoOfflineFamilyReturn,
	expected string, consume func(executionstorage.MongoMySQLReverseCandidateInput, func(context.Context) error) error,
) (MongoMySQLOfflineFamilyReturnPlan, error) {
	var plan MongoMySQLOfflineFamilyReturnPlan
	if err := intent.validate(); err != nil {
		return plan, err
	}
	allowed := func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoReverseFencePrivilege(intent.Candidate, resource, action, false)
	}
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, intent.Candidate, intent.Candidate.Reader, allowed)
	if err != nil {
		return plan, err
	}
	before, err := inspectMySQLMongoClosedSource(ctx, target, intent.Candidate, intent.ReplicaSetID, MongoMigrationAccount{}, false)
	if err != nil {
		return plan, err
	}
	source := executionstorage.MySQLMongoHandoffSource{ProjectID: intent.Stage.ProjectID, BatchID: intent.Stage.BatchID,
		IdentitySHA256: intent.Stage.SourceIdentitySHA256, ExportSHA256: intent.Stage.SourceSHA256, CandidateSHA256: intent.Stage.TargetIdentitySHA256}
	err = executionstorage.WithMySQLMongoOfflineFamilyBaseline(ctx, original, source,
		func(uuid string, original executionstorage.MySQLMongoProjectSnapshot, baseline []executionstorage.MySQLReverseStageRow,
			checkOriginal func(context.Context) error,
		) error {
			readSnapshot := func(ctx context.Context) (string, error) {
				if err := checkMySQLMongoNativeWriteBlock(ctx, target.execution); err != nil {
					return "", err
				}
				digest, err := transaction(ctx, target.execution.Client(), func(tx context.Context) (string, error) {
					return verifyOfflineFamilyReturnSnapshot(tx, target, intent, original, before.Collections)
				})
				if err != nil {
					return "", err
				}
				return digest, checkMySQLMongoNativeWriteBlock(ctx, target.execution)
			}
			digest, err := readSnapshot(ctx)
			if err != nil {
				return err
			}
			proof := intent.sourceProof("")
			digestPlan, counts, rows, err := executionstorage.BindMySQLReverseStageRowsForFormat(proof.Format, proof.DigestBinding(digest), baseline)
			if err != nil {
				return err
			}
			if expected != "" && expected != digestPlan {
				return errors.New("offline settled family return rows differ from the exact typed plan")
			}
			proof.SourceSHA256 = digestPlan
			ids := make([]string, 0, len(original.Roots))
			for _, root := range original.Roots {
				ids = append(ids, root.Root.Run.ID)
			}
			plan = MongoMySQLOfflineFamilyReturnPlan{Kind: "mongodb-mysql-offline-family-return-plan", Version: proof.Format,
				Proof: proof, MongoSnapshotSHA256: digest, OriginalRunIDs: ids, Counts: counts}
			recheck := func(ctx context.Context) error {
				after, err := inspectMySQLMongoClosedSource(ctx, target, intent.Candidate, intent.ReplicaSetID, MongoMigrationAccount{}, false)
				if err != nil {
					return err
				}
				if before.Primary != after.Primary || !slices.Equal(before.Collections, after.Collections) {
					return errors.New("offline settled family source primary or collection identity changed")
				}
				if err := checkMySQLMongoAccount(ctx, target.execution, intent.Candidate.Reader, allowed); err != nil {
					return err
				}
				confirmed, err := readSnapshot(ctx)
				if err != nil {
					return err
				}
				if confirmed != digest {
					return errors.New("offline settled family MongoDB source changed before return commit")
				}
				return checkOriginal(ctx)
			}
			if err := recheck(ctx); err != nil || consume == nil {
				return err
			}
			return consume(executionstorage.MongoMySQLReverseCandidateInput{Proof: proof, OriginalServerUUID: uuid,
				MongoSnapshotSHA256: digest, Counts: counts, Rows: rows}, recheck)
		})
	if err != nil {
		return MongoMySQLOfflineFamilyReturnPlan{}, err
	}
	return plan, nil
}

func verifyOfflineFamilyReturnSnapshot(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoOfflineFamilyReturn,
	original executionstorage.MySQLMongoProjectSnapshot, collections []mysqlMongoReverseCollection,
) (string, error) {
	if err := checkMySQLMongoRuntimeStopped(ctx, target.execution); err != nil {
		return "", err
	}
	if err := checkMySQLMongoRuntimeFence(ctx, target.execution, intent.Candidate.IdentitySHA256, intent.Candidate.JournalDatabase); err != nil {
		return "", err
	}
	if count, err := target.execution.Collection(mysqlMongoRuntimeFence).CountDocuments(ctx, bson.D{}, options.Count().SetLimit(2)); err != nil || count != 1 {
		return "", errors.New("offline settled family return requires only the original offline runtime fence")
	}
	if decision, err := readMySQLMongoHandoff(ctx, target.journal); err != nil || decision.Kind != "" {
		return "", errors.New("offline settled family return requires a candidate without a handoff decision")
	}
	stage, err := validateMySQLMongoProjectReceipt(ctx, target, intent.Stage, true)
	if err != nil {
		return "", err
	}
	sum, err := hashMySQLMongoReport(stage.MySQLMongoProjectReceipt)
	if err != nil || sum != intent.VerifiedStageSHA256 || stage.Version != executionstorage.MySQLMongoSettledFamilyExportVersion ||
		!stage.matchesFrozenSourceHistory(original.Plan) || stage.OriginalRunID != original.Plan.OriginalRunID {
		return "", errors.New("offline settled family return differs from the exact independently verified v3 stage")
	}
	if err := checkMySQLMongoReverseProjectScope(ctx, target.execution, intent.Stage.ProjectID); err != nil {
		return "", err
	}
	if err := requireEmptyMySQLMongoCollection(ctx, target.execution.Collection(admissionGates)); err != nil {
		return "", errors.New("offline settled family return requires no native runtime admission history")
	}
	if err := newMongoReverseCodec(target.execution, original, executionstorage.MongoMySQLReverseOfflineFamilyFormat).
		checkCoverage(ctx, target.catalogVersion); err != nil {
		return "", err
	}
	observed, err := digestMySQLMongoReverseSnapshot(ctx, target.execution, collections)
	return observed.SnapshotSHA256, err
}
