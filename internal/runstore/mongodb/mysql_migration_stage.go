// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

var mysqlMongoBatchPattern = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)

const (
	mysqlMongoClaimID   = "claim"
	mysqlMongoReceiptID = "stage"
)

type MySQLMongoProjectMigration struct {
	BatchID              string `json:"batchId" bson:"batch_id"`
	ProjectID            string `json:"projectId" bson:"project_id"`
	SourceIdentitySHA256 string `json:"sourceIdentitySha256" bson:"source_identity_sha256"`
	SourceSHA256         string `json:"sourceSha256" bson:"source_sha256"`
	TargetIdentitySHA256 string `json:"targetIdentitySha256" bson:"target_identity_sha256"`
}

type MySQLMongoProjectReceipt struct {
	Kind                       string `json:"kind" bson:"kind"`
	Version                    int    `json:"version" bson:"version"`
	MySQLMongoProjectMigration `bson:",inline"`
	NativeSHA256               string    `json:"nativeSha256" bson:"native_sha256"`
	OriginalRunID              string    `json:"originalRunId" bson:"original_run_id"`
	ProofRowCount              int       `json:"proofRowCount" bson:"proof_row_count"`
	DispatchCount              int       `json:"dispatchCount" bson:"dispatch_count"`
	CompletedAt                time.Time `json:"completedAt" bson:"completed_at"`
	TargetWriteAuthorized      bool      `json:"targetWriteAuthorized" bson:"target_write_authorized"`
}

type mysqlMongoJournalReceipt struct {
	ID                       string `bson:"_id"`
	MySQLMongoProjectReceipt `bson:",inline"`
}

type mysqlMongoJournalClaim struct {
	ID                         string `bson:"_id"`
	MySQLMongoProjectMigration `bson:",inline"`
}

type mysqlMongoJournalProof struct {
	Index    int64  `bson:"_id"`
	Kind     string `bson:"kind"`
	SourceID string `bson:"source_id"`
	Data     []byte `bson:"data"`
}

// Validate checks the exact batch and candidate scope before either connection is opened.
func (intent MySQLMongoProjectMigration) Validate(candidate MySQLMongoCandidate) error {
	if err := candidate.validate(); err != nil {
		return err
	}
	if !mysqlMongoBatchPattern.MatchString(intent.BatchID) || intent.ProjectID == "" || strings.TrimSpace(intent.ProjectID) != intent.ProjectID ||
		!mongoMigrationSHA(intent.SourceIdentitySHA256) || !mongoMigrationSHA(intent.SourceSHA256) ||
		intent.TargetIdentitySHA256 != candidate.IdentitySHA256 {
		return errors.New("MongoDB migration requires one exact project, batch and matching source and candidate digests")
	}
	return nil
}

// StageMySQLMongoProject publishes native execution rows and the append-only
// proof in one journaled majority transaction. It opens the MySQL source only
// when the dedicated candidate has no previously committed stage.
func StageMySQLMongoProject(ctx context.Context, source *sql.DB, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration,
) (MySQLMongoProjectReceipt, error) {
	return stageMySQLMongoProject(ctx, source, nil, db, candidate, intent)
}

// StageMySQLMongoProjectFromSource opens a source connection only after the
// candidate has been checked and an exact committed receipt cannot be replayed.
// This function closes the connection returned by openSource.
func StageMySQLMongoProjectFromSource(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoProjectReceipt, error) {
	return stageMySQLMongoProject(ctx, nil, openSource, db, candidate, intent)
}

func stageMySQLMongoProject(ctx context.Context, source *sql.DB, openSource func(context.Context) (*sql.DB, error),
	db *mongo.Database, candidate MySQLMongoCandidate, intent MySQLMongoProjectMigration,
) (MySQLMongoProjectReceipt, error) {
	if err := intent.Validate(candidate); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	target, err := openMySQLMongoCandidate(ctx, db, candidate, true)
	if err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	existing, err := checkMySQLMongoProjectReceipt(ctx, target, intent)
	if err != nil || existing.Kind != "" {
		return existing, err
	}
	if _, err := mysqlMongoCollectionUUID(ctx, target.execution, mysqlMongoRuntimeFence); err != nil {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration requires the preinstalled execution runtime fence before staging")
	}
	if err := checkMySQLMongoRuntimeFence(ctx, target.execution, candidate.IdentitySHA256, candidate.JournalDatabase); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	if openSource != nil {
		source, err = openSource(ctx)
		if err != nil {
			return MySQLMongoProjectReceipt{}, err
		}
		if source == nil {
			return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration source opener returned no MySQL connection")
		}
		defer source.Close()
	}
	var receipt MySQLMongoProjectReceipt
	err = executionstorage.WithFrozenMySQLMongoProjectExport(ctx, source, intent.ProjectID, intent.SourceIdentitySHA256, intent.SourceSHA256,
		func(snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
			native, err := projectMySQLMongoSnapshot(snapshot)
			if err != nil {
				return err
			}
			if err := checkMySQLMongoIsolation(ctx, target.execution, candidate, nil, false); err != nil {
				return err
			}
			if err := checkSource(ctx); err != nil {
				return err
			}
			journal := true
			concern := &writeconcern.WriteConcern{W: "majority", Journal: &journal}
			receipt, err = transactionWithWriteConcern(ctx, target.execution.Client(), concern,
				func(ctx context.Context) (MySQLMongoProjectReceipt, error) {
					if err := checkMySQLMongoRuntimeFence(ctx, target.execution, candidate.IdentitySHA256, candidate.JournalDatabase); err != nil {
						return MySQLMongoProjectReceipt{}, err
					}
					return insertMySQLMongoProject(ctx, target, intent, snapshot, native, checkSource)
				})
			return err
		})
	if err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	return receipt, nil
}

// VerifyMySQLMongoProject uses the independent read-only candidate login. It
// never connects to the MySQL source or changes the candidate.
func VerifyMySQLMongoProject(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration,
) (MySQLMongoProjectReceipt, error) {
	if err := intent.Validate(candidate); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	target, err := openMySQLMongoCandidate(ctx, db, candidate, false)
	if err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	receipt, err := checkMySQLMongoProjectReceipt(ctx, target, intent)
	if err == nil && receipt.Kind == "" {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration receipt was not committed")
	}
	return receipt, err
}

func checkMySQLMongoProjectReceipt(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoProjectMigration) (MySQLMongoProjectReceipt, error) {
	return transaction(ctx, target.execution.Client(), func(ctx context.Context) (MySQLMongoProjectReceipt, error) {
		if err := checkMySQLMongoRuntimeStopped(ctx, target.execution); err != nil {
			return MySQLMongoProjectReceipt{}, err
		}
		return readMySQLMongoProjectReceipt(ctx, target, intent)
	})
}

func readMySQLMongoProjectReceipt(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoProjectMigration) (MySQLMongoProjectReceipt, error) {
	return validateMySQLMongoProjectReceipt(ctx, target, intent, true)
}

func validateMySQLMongoProjectReceipt(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoProjectMigration,
	checkNative bool,
) (MySQLMongoProjectReceipt, error) {
	var record mysqlMongoJournalReceipt
	err := target.journal.FindOne(ctx, idFilter(mysqlMongoReceiptID)).Decode(&record)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return MySQLMongoProjectReceipt{}, nil
	}
	if err != nil || record.Kind != "mysql-mongodb-project-stage" || record.Version != executionstorage.MySQLMongoProjectExportVersion ||
		record.MySQLMongoProjectMigration != intent || record.TargetWriteAuthorized || !mongoMigrationSHA(record.NativeSHA256) ||
		record.OriginalRunID == "" || record.ProofRowCount <= 0 || record.DispatchCount <= 0 || record.CompletedAt.IsZero() {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration receipt conflicts with the exact candidate or source batch")
	}
	var claim mysqlMongoJournalClaim
	if err := target.journal.FindOne(ctx, idFilter(mysqlMongoClaimID)).Decode(&claim); err != nil ||
		claim.MySQLMongoProjectMigration != intent {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration candidate claim differs from its receipt")
	}
	proof, err := digestMySQLMongoProof(ctx, target.journal, record.ProofRowCount)
	if err != nil || proof != intent.SourceSHA256 {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration typed source proof differs from its receipt")
	}
	if checkNative {
		digest, err := digestMySQLMongoNative(ctx, target.execution)
		if err != nil || digest != record.NativeSHA256 {
			return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration native candidate data differs from its receipt")
		}
	}
	return record.MySQLMongoProjectReceipt, nil
}

func insertMySQLMongoProject(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoProjectMigration,
	source executionstorage.MySQLMongoProjectSnapshot, native mysqlMongoNativeProject, checkSource func(context.Context) error,
) (MySQLMongoProjectReceipt, error) {
	if err := checkMySQLMongoRuntimeStopped(ctx, target.execution); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	existing, err := readMySQLMongoProjectReceipt(ctx, target, intent)
	if err != nil || existing.Kind != "" {
		return existing, err
	}
	if err := verifyMySQLMongoAnchors(ctx, target.execution, source); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	for _, name := range mysqlMongoNativeCollections {
		if err := requireEmptyMySQLMongoCollection(ctx, target.execution.Collection(name)); err != nil {
			return MySQLMongoProjectReceipt{}, err
		}
	}
	if err := requireEmptyMySQLMongoCollection(ctx, target.journal); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	// The append-only singleton claim serializes all requests for this
	// isolated candidate. A failed transaction also rolls its claim back.
	if _, err := target.journal.InsertOne(ctx, mysqlMongoJournalClaim{ID: mysqlMongoClaimID, MySQLMongoProjectMigration: intent}); err != nil {
		return MySQLMongoProjectReceipt{}, classifyMySQLMongoWrite(err)
	}
	record := mysqlMongoJournalReceipt{ID: mysqlMongoReceiptID, MySQLMongoProjectReceipt: MySQLMongoProjectReceipt{
		Kind: "mysql-mongodb-project-stage", Version: executionstorage.MySQLMongoProjectExportVersion,
		MySQLMongoProjectMigration: intent, OriginalRunID: source.Plan.OriginalRunID,
		ProofRowCount: len(source.ProofRows), DispatchCount: len(source.Dispatches),
	}}
	if err := writeMySQLMongoNative(ctx, target.execution, native); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	for index, row := range source.ProofRows {
		if _, err := target.journal.InsertOne(ctx, mysqlMongoJournalProof{Index: int64(index), Kind: row.Kind, SourceID: row.ID, Data: row.Encoded}); err != nil {
			return MySQLMongoProjectReceipt{}, classifyMySQLMongoWrite(err)
		}
	}
	if proof, err := digestMySQLMongoProof(ctx, target.journal, len(source.ProofRows)); err != nil || proof != intent.SourceSHA256 {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration typed source proof failed readback")
	}
	if err := checkMySQLMongoDispatchReadback(ctx, target.execution, source); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	record.NativeSHA256, err = digestMySQLMongoNative(ctx, target.execution)
	if err != nil {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration native data failed readback")
	}
	record.CompletedAt = time.Now().UTC().Truncate(time.Millisecond)
	if _, err := target.journal.InsertOne(ctx, record); err != nil {
		return MySQLMongoProjectReceipt{}, classifyMySQLMongoWrite(err)
	}
	if err := checkSource(ctx); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	return record.MySQLMongoProjectReceipt, nil
}

func requireEmptyMySQLMongoCollection(ctx context.Context, collection *mongo.Collection) error {
	err := collection.FindOne(ctx, bson.D{}, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return errors.New("MongoDB migration requires an empty candidate history and journal before staging")
	}
	return nil
}

func classifyMySQLMongoWrite(err error) error {
	// Retain only errors which can participate in driver transaction retry.
	// The operator entry boundary returns a bounded safe failure label.
	if mongo.IsDuplicateKeyError(err) {
		return errWriteRace
	}
	if mongoErrorLabel(err, "TransientTransactionError") {
		return err
	}
	return errors.New("MongoDB migration candidate write failed")
}

func writeMySQLMongoNative(ctx context.Context, db *mongo.Database, native mysqlMongoNativeProject) error {
	if _, err := db.Collection(runSnapshots).InsertOne(ctx, native.run); err != nil {
		return classifyMySQLMongoWrite(err)
	}
	if err := insertEntries(ctx, db.Collection(runEntries), native.entries); err != nil {
		return classifyMySQLMongoWrite(err)
	}
	for _, name := range []string{dispatchCommands, dispatchKeys} {
		for _, dispatch := range native.dispatches {
			if _, err := db.Collection(name).InsertOne(ctx, dispatch); err != nil {
				return classifyMySQLMongoWrite(err)
			}
		}
	}
	for _, manifest := range native.blobs {
		if _, err := db.Collection(artifactBlobs).InsertOne(ctx, manifest); err != nil {
			return classifyMySQLMongoWrite(err)
		}
	}
	for _, chunk := range native.chunks {
		if _, err := db.Collection(artifactChunks).InsertOne(ctx, chunk); err != nil {
			return classifyMySQLMongoWrite(err)
		}
	}
	return nil
}

func checkMySQLMongoDispatchReadback(ctx context.Context, db *mongo.Database, source executionstorage.MySQLMongoProjectSnapshot) error {
	repo := RunsRepo{db: db}
	for _, dispatch := range source.Dispatches {
		id := dispatchID{ProjectID: source.Plan.ProjectID, Key: dispatch.Key}
		var command, key dispatchCommand
		if db.Collection(dispatchCommands).FindOne(ctx, idFilter(id)).Decode(&command) != nil ||
			db.Collection(dispatchKeys).FindOne(ctx, idFilter(id)).Decode(&key) != nil || command != key ||
			command.ID != id || command.RunID != dispatch.RunID || command.Fingerprint != dispatch.Fingerprint || !command.AppliedAt.Equal(dispatch.CreatedAt) {
			return errors.New("MongoDB migration original dispatch command or index failed readback")
		}
		run, err := repo.resolveDispatch(ctx, command, dispatch.Fingerprint)
		switch dispatch.Disposition {
		case "present":
			if err != nil || run.ID != source.Plan.OriginalRunID || run.Status != source.Root.Run.Status ||
				len(run.Events) != source.Plan.Counts.Events || len(run.Nodes) != source.Plan.Counts.Nodes || run.ArtifactCount != source.Plan.Counts.Artifacts {
				return errors.New("MongoDB migration original Run failed normal readback")
			}
		case "sealed":
			if !errors.Is(err, runstore.ErrRunDispatchSealed) {
				return errors.New("MongoDB migration original sealed dispatch failed readback")
			}
		case "deleted":
			if !errors.Is(err, runstore.ErrRunDispatchDeleted) {
				return errors.New("MongoDB migration original deleted dispatch failed readback")
			}
		}
	}
	return nil
}

func digestMySQLMongoProof(ctx context.Context, journal *mongo.Collection, count int) (string, error) {
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}})
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$nin", Value: bson.A{mysqlMongoClaimID, mysqlMongoReceiptID, mysqlMongoDecisionID}}}}}
	cursor, err := journal.Find(ctx, filter, opts)
	if err != nil {
		return "", err
	}
	defer cursor.Close(ctx)
	var rows []executionstorage.MySQLMongoProofRow
	for cursor.Next(ctx) {
		var row mysqlMongoJournalProof
		if err := cursor.Decode(&row); err != nil || row.Index != int64(len(rows)) || len(rows) == count ||
			row.Kind == "" || len(row.Data) == 0 {
			return "", errors.New("MongoDB migration journal has incomplete or unexpected proof rows")
		}
		rows = append(rows, executionstorage.MySQLMongoProofRow{Kind: row.Kind, ID: row.SourceID, Encoded: row.Data})
	}
	if err := cursor.Err(); err != nil || len(rows) != count {
		return "", errors.New("MongoDB migration journal proof row count differs from its receipt")
	}
	return executionstorage.HashMySQLMongoProjectRows(rows)
}

func digestMySQLMongoNative(ctx context.Context, db *mongo.Database) (string, error) {
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	for _, name := range mysqlMongoProofCollections() {
		if err := writer.Encode(name); err != nil {
			return "", err
		}
		cursor, err := db.Collection(name).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
		if err != nil {
			return "", err
		}
		for cursor.Next(ctx) {
			if err := writer.Encode([]byte(cursor.Current)); err != nil {
				cursor.Close(ctx)
				return "", err
			}
		}
		err = cursor.Err()
		cursor.Close(ctx)
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func mysqlMongoProofCollections() []string {
	return append([]string{projectEntries, accountEntries, issueEntries, workflowEntries, workflowRevisions}, mysqlMongoNativeCollections...)
}
