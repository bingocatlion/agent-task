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
	"slices"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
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
	RootCount                  int       `json:"rootCount,omitempty" bson:"root_count,omitempty"`
	ChildCount                 int       `json:"childCount,omitempty" bson:"child_count,omitempty"`
	IssueDispatchAttemptCount  int       `json:"issueDispatchAttemptCount,omitempty" bson:"issue_dispatch_attempt_count,omitempty"`
	IssueDispatchTaskCount     int       `json:"issueDispatchTaskCount,omitempty" bson:"issue_dispatch_task_count,omitempty"`
	NativeIssueArchiveSHA256   string    `json:"nativeIssueArchiveSha256,omitempty" bson:"native_issue_archive_sha256,omitempty"`
	MRHistoryVersion           int       `json:"mrHistoryVersion,omitempty" bson:"mr_history_version,omitempty"`
	MRHistoryRowCount          int       `json:"mrHistoryRowCount,omitempty" bson:"mr_history_row_count,omitempty"`
	MRRepositoryAnchorCount    int       `json:"mrRepositoryAnchorCount,omitempty" bson:"mr_repository_anchor_count,omitempty"`
	InsightHistoryVersion      int       `json:"insightHistoryVersion,omitempty" bson:"insight_history_version,omitempty"`
	InsightHistoryRowCount     int       `json:"insightHistoryRowCount,omitempty" bson:"insight_history_row_count,omitempty"`
	IssueRosterVersion         int       `json:"issueRosterVersion,omitempty" bson:"issue_roster_version,omitempty"`
	IssueRosterRowCount        int       `json:"issueRosterRowCount,omitempty" bson:"issue_roster_row_count,omitempty"`
	CompletedAt                time.Time `json:"completedAt" bson:"completed_at"`
	TargetWriteAuthorized      bool      `json:"targetWriteAuthorized" bson:"target_write_authorized"`
}

type mysqlMongoVerifiedStage struct {
	MySQLMongoProjectReceipt
	proof mysqlMongoIssueDispatchProof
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
	return stageMySQLMongoProject(ctx, source, nil, db, candidate, intent, executionstorage.MySQLMongoOfflineHistory{})
}

// StageMySQLMongoProjectFromSource opens a source connection only after the
// candidate has been checked and an exact committed receipt cannot be replayed.
// This function closes the connection returned by openSource.
func StageMySQLMongoProjectFromSource(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoProjectReceipt, error) {
	return stageMySQLMongoProject(ctx, nil, openSource, db, candidate, intent, executionstorage.MySQLMongoOfflineHistory{})
}

// StageMySQLMongoProjectFromSourceWithMRHistory stages the opt-in source
// proof. Archived SQL observations are not live MR rows or a handoff approval.
func StageMySQLMongoProjectFromSourceWithMRHistory(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoProjectReceipt, error) {
	return StageMySQLMongoProjectFromSourceWithHistory(ctx, db, candidate, intent, openSource, executionstorage.MySQLMongoOfflineHistory{MR: true})
}

func StageMySQLMongoProjectFromSourceWithHistory(ctx context.Context, db *mongo.Database, candidate MySQLMongoCandidate,
	intent MySQLMongoProjectMigration, openSource func(context.Context) (*sql.DB, error), history executionstorage.MySQLMongoOfflineHistory,
) (MySQLMongoProjectReceipt, error) {
	return stageMySQLMongoProject(ctx, nil, openSource, db, candidate, intent, history)
}

func stageMySQLMongoProject(ctx context.Context, source *sql.DB, openSource func(context.Context) (*sql.DB, error),
	db *mongo.Database, candidate MySQLMongoCandidate, intent MySQLMongoProjectMigration, history executionstorage.MySQLMongoOfflineHistory,
) (MySQLMongoProjectReceipt, error) {
	if err := intent.Validate(candidate); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	target, err := openMySQLMongoCandidate(ctx, db, candidate, true)
	if err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	existing, err := checkMySQLMongoProjectReceipt(ctx, target, intent)
	if err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	if existing.Kind != "" {
		if history.SettledFamilies && existing.Version != executionstorage.MySQLMongoSettledFamilyExportVersion {
			return MySQLMongoProjectReceipt{}, errors.New("the exact staged batch does not include settled Run families")
		}
		if history.MRRepositoryAnchors && existing.MRHistoryVersion != executionstorage.MySQLMongoMRRepositoryAnchorsVersion {
			return MySQLMongoProjectReceipt{}, errors.New("the exact staged batch does not include MR repository anchors")
		}
		if history.MRLineage && !history.MRRepositoryAnchors && existing.MRHistoryVersion != executionstorage.MySQLMongoMRLineageVersion {
			return MySQLMongoProjectReceipt{}, errors.New("the exact staged batch does not include MR lineage")
		}
		if history.MR && existing.MRHistoryVersion == 0 {
			return MySQLMongoProjectReceipt{}, errors.New("the exact staged batch does not include MR history")
		}
		if history.Insight && existing.InsightHistoryVersion == 0 {
			return MySQLMongoProjectReceipt{}, errors.New("the exact staged batch does not include Insight history")
		}
		if history.IssueRoster && existing.IssueRosterVersion == 0 {
			return MySQLMongoProjectReceipt{}, errors.New("the exact staged batch does not include the original Issue roster")
		}
		if history.IssueReportHistory && existing.IssueRosterVersion != executionstorage.MySQLMongoIssueReportHistoryVersion {
			return MySQLMongoProjectReceipt{}, errors.New("the exact staged batch does not include frozen Issue report evidence")
		}
		return existing, nil
	}
	if target.catalogVersion != schemaVersion {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration requires the current audited execution catalog before a new stage")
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
	err = executionstorage.WithFrozenMySQLMongoProjectExportWithHistory(ctx, source, intent.ProjectID, intent.SourceIdentitySHA256, intent.SourceSHA256, history,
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
	stage, err := validateMySQLMongoProjectReceipt(ctx, target, intent, true)
	return stage.MySQLMongoProjectReceipt, err
}

func validateMySQLMongoProjectReceipt(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoProjectMigration,
	checkNative bool,
) (mysqlMongoVerifiedStage, error) {
	var zero mysqlMongoVerifiedStage
	var record mysqlMongoJournalReceipt
	err := target.journal.FindOne(ctx, idFilter(mysqlMongoReceiptID)).Decode(&record)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return zero, nil
	}
	if err != nil || record.Kind != "mysql-mongodb-project-stage" || !record.validVersionCoverage() ||
		target.catalogVersion == mysqlMongoLegacyCatalogVersion && record.Version != executionstorage.MySQLMongoProjectExportVersion ||
		record.MySQLMongoProjectMigration != intent || record.TargetWriteAuthorized || !mongoMigrationSHA(record.NativeSHA256) ||
		record.ProofRowCount <= 0 || record.CompletedAt.IsZero() {
		return zero, errors.New("MongoDB migration receipt conflicts with the exact candidate or source batch")
	}
	var claim mysqlMongoJournalClaim
	if err := target.journal.FindOne(ctx, idFilter(mysqlMongoClaimID)).Decode(&claim); err != nil ||
		claim.MySQLMongoProjectMigration != intent {
		return zero, errors.New("MongoDB migration candidate claim differs from its receipt")
	}
	proof, err := readMySQLMongoProof(ctx, target.journal, record.MySQLMongoProjectReceipt)
	if err != nil {
		return zero, err
	}
	if checkNative {
		if err := verifyMySQLMongoMRRepositoryAnchors(ctx, target.execution, proof.history); err != nil {
			return zero, err
		}
		digest, err := digestMySQLMongoNative(ctx, target.execution, record.Version)
		if err != nil || digest != record.NativeSHA256 {
			return zero, errors.New("MongoDB migration native candidate data differs from its receipt")
		}
		if err := verifyMySQLMongoIssueDispatchProof(ctx, target, record.MySQLMongoProjectReceipt, proof); err != nil {
			return zero, err
		}
		if err := verifyMySQLMongoOriginalIssueArchiveReadback(ctx, target.execution, proof.issueArchive); err != nil {
			return zero, err
		}
	}
	return mysqlMongoVerifiedStage{MySQLMongoProjectReceipt: record.MySQLMongoProjectReceipt, proof: proof}, nil
}

func (receipt MySQLMongoProjectReceipt) validVersionCoverage() bool {
	switch receipt.Version {
	case executionstorage.MySQLMongoProjectExportVersion:
		return receipt.OriginalRunID != "" && receipt.DispatchCount > 0 && receipt.RootCount == 0 && receipt.ChildCount == 0 &&
			receipt.IssueDispatchAttemptCount == 0 && receipt.IssueDispatchTaskCount == 0 && receipt.NativeIssueArchiveSHA256 == ""
	case executionstorage.MySQLMongoIssueDispatchExportVersion:
		return receipt.RootCount >= 0 && receipt.ChildCount == 0 && (receipt.RootCount == 0) == (receipt.OriginalRunID == "") &&
			receipt.DispatchCount >= 0 && receipt.IssueDispatchAttemptCount > 0 && receipt.IssueDispatchTaskCount >= 0 &&
			(receipt.NativeIssueArchiveSHA256 == "" || mongoMigrationSHA(receipt.NativeIssueArchiveSHA256))
	case executionstorage.MySQLMongoSettledFamilyExportVersion:
		return receipt.OriginalRunID != "" && receipt.DispatchCount > 0 && receipt.RootCount > 0 && receipt.ChildCount > 0 &&
			receipt.RootCount < receipt.ProofRowCount && receipt.ChildCount < receipt.ProofRowCount-receipt.RootCount &&
			receipt.IssueDispatchAttemptCount == 0 && receipt.IssueDispatchTaskCount == 0 && receipt.NativeIssueArchiveSHA256 == "" &&
			receipt.MRHistoryVersion == 0 && receipt.InsightHistoryVersion == 0 && receipt.IssueRosterVersion == 0
	default:
		return false
	}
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
	for _, name := range append(slices.Clone(mysqlMongoNativeCollections), mysqlMongoIssueDispatchCollections...) {
		if err := requireEmptyMySQLMongoCollection(ctx, target.execution.Collection(name)); err != nil {
			return MySQLMongoProjectReceipt{}, err
		}
	}
	if source.Plan.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		if err := requireEmptyMySQLMongoCollection(ctx, target.execution.Collection(issueDispatchReceipts)); err != nil {
			return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration requires no candidate keyed Issue dispatch receipts before staging")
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
		Kind: "mysql-mongodb-project-stage", Version: source.Plan.Version,
		MySQLMongoProjectMigration: intent, OriginalRunID: source.Plan.OriginalRunID,
		ProofRowCount: len(source.ProofRows), DispatchCount: len(source.Dispatches),
		RootCount: source.Plan.Counts.RootRuns, ChildCount: source.Plan.Counts.ChildRuns, IssueDispatchAttemptCount: len(source.IssueDispatch.Attempts),
		IssueDispatchTaskCount: len(source.IssueDispatch.Tasks),
		MRHistoryVersion:       source.Plan.MRHistoryVersion, MRHistoryRowCount: source.Plan.Counts.MRHistoryRows,
		MRRepositoryAnchorCount: source.Plan.Counts.MRRepositoryAnchors,
		InsightHistoryVersion:   source.Plan.InsightHistoryVersion, InsightHistoryRowCount: source.Plan.Counts.InsightHistoryRows,
		IssueRosterVersion: source.Plan.IssueRosterVersion, IssueRosterRowCount: source.Plan.Counts.IssueRosterRows,
	}}
	if !record.validVersionCoverage() {
		return MySQLMongoProjectReceipt{}, errors.New("MongoDB migration source does not match the stage proof version")
	}
	if err := writeMySQLMongoNative(ctx, target.execution, native); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	for index, row := range source.ProofRows {
		if _, err := target.journal.InsertOne(ctx, mysqlMongoJournalProof{Index: int64(index), Kind: row.Kind, SourceID: row.ID, Data: row.Encoded}); err != nil {
			return MySQLMongoProjectReceipt{}, classifyMySQLMongoWrite(err)
		}
	}
	record.NativeIssueArchiveSHA256, err = writeMySQLMongoOriginalIssueArchive(ctx, target, source)
	if err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	proof, err := readMySQLMongoProof(ctx, target.journal, record.MySQLMongoProjectReceipt)
	if err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	if err := verifyMySQLMongoIssueDispatchProof(ctx, target, record.MySQLMongoProjectReceipt, proof); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	if err := verifyMySQLMongoMRRepositoryAnchors(ctx, target.execution, proof.history); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	if err := checkMySQLMongoDispatchReadback(ctx, target.execution, source); err != nil {
		return MySQLMongoProjectReceipt{}, err
	}
	record.NativeSHA256, err = digestMySQLMongoNative(ctx, target.execution, record.Version)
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
	for _, run := range native.runs {
		if _, err := db.Collection(runSnapshots).InsertOne(ctx, run); err != nil {
			return classifyMySQLMongoWrite(err)
		}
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
	return writeMySQLMongoIssueDispatch(ctx, db, native.issueDispatch)
}

func checkMySQLMongoDispatchReadback(ctx context.Context, db *mongo.Database, source executionstorage.MySQLMongoProjectSnapshot) error {
	repo := RunsRepo{db: db}
	roots, err := mysqlMongoProjectRoots(source)
	if err != nil {
		return err
	}
	byID := make(map[string]executionstorage.MySQLMongoProjectRoot, len(roots))
	for _, root := range roots {
		byID[root.Root.Run.ID] = root
	}
	keyed := make(map[string]bool, len(source.Dispatches))
	for _, dispatch := range source.Dispatches {
		command, err := readMySQLMongoOriginalDispatch(ctx, db, source.Plan.ProjectID, dispatch)
		if err != nil {
			return err
		}
		run, err := repo.resolveDispatch(ctx, command, dispatch.Fingerprint)
		switch dispatch.Disposition {
		case "present":
			if err != nil || !mysqlMongoRunMatchesRoot(run, byID[dispatch.RunID]) {
				return errors.New("MongoDB migration original Run failed normal readback")
			}
			keyed[dispatch.RunID] = true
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
	for _, root := range roots {
		if keyed[root.Root.Run.ID] {
			continue
		}
		run, err := repo.readRun(ctx, root.Root.Run.ID, runProgress)
		if err != nil || !mysqlMongoRunMatchesRoot(run, root) {
			return errors.New("MongoDB migration original Issue Run failed normal readback")
		}
	}
	return nil
}

func readMySQLMongoOriginalDispatch(ctx context.Context, db *mongo.Database, projectID string, dispatch executionstorage.MySQLMongoDispatch) (dispatchCommand, error) {
	id := dispatchID{ProjectID: projectID, Key: dispatch.Key}
	var command, key dispatchCommand
	if db.Collection(dispatchCommands).FindOne(ctx, idFilter(id)).Decode(&command) != nil ||
		db.Collection(dispatchKeys).FindOne(ctx, idFilter(id)).Decode(&key) != nil || command != key ||
		command.ID != id || command.RunID != dispatch.RunID || command.Fingerprint != dispatch.Fingerprint || !command.AppliedAt.Equal(dispatch.CreatedAt) {
		return dispatchCommand{}, errors.New("MongoDB migration original dispatch command or index failed readback")
	}
	return command, nil
}

func mysqlMongoRunMatchesRoot(run domain.Run, source executionstorage.MySQLMongoProjectRoot) bool {
	return source.Root != nil && run.ID == source.Root.Run.ID && run.Status == source.Root.Run.Status &&
		len(run.Events) == len(source.Root.Events) && len(run.Nodes) == len(source.Root.Nodes) && run.ArtifactCount == len(source.Artifacts)
}

func readMySQLMongoProof(ctx context.Context, journal *mongo.Collection, receipt MySQLMongoProjectReceipt) (mysqlMongoIssueDispatchProof, error) {
	var issueProof mysqlMongoIssueDispatchProof
	opts := options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetCollation(&options.Collation{Locale: "simple"})
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$nin", Value: bson.A{mysqlMongoClaimID, mysqlMongoReceiptID, mysqlMongoDecisionID}}}}}
	cursor, err := journal.Find(ctx, filter, opts)
	if err != nil {
		return issueProof, err
	}
	defer cursor.Close(ctx)
	var rows []executionstorage.MySQLMongoProofRow
	var aliasApproval *MySQLMongoInsightAliasApprovalReceipt
	dispatchCount := 0
	families := receipt.Version == executionstorage.MySQLMongoSettledFamilyExportVersion
	archiveBudget := mysqlMongoIssueArchiveLimit
	for cursor.Next(ctx) {
		if id, ok := cursor.Current.Lookup("_id").StringValueOK(); ok && id == mysqlMongoInsightAliasApprovalID {
			record, err := decodeMySQLMongoInsightAliasApprovalRecord(cursor.Current)
			if err != nil || aliasApproval != nil || receipt.InsightHistoryVersion != executionstorage.MySQLMongoInsightHistoryVersion {
				return issueProof, errors.New("MongoDB migration journal has invalid Insight alias approval metadata")
			}
			aliasApproval = &record.MySQLMongoInsightAliasApprovalReceipt
			continue
		}
		if key, ok := cursor.Current.Lookup("_id").DocumentOK(); ok {
			var archived mysqlMongoOriginalIssueBSON
			idFields, idErr := key.Elements()
			if receipt.NativeIssueArchiveSHA256 == "" || cursor.Decode(&archived) != nil || idErr != nil || len(idFields) != 1 ||
				archived.ID.IssueID == "" || archived.Kind != mysqlMongoIssueArchiveKind || len(archived.Data) == 0 || len(archived.Data) > archiveBudget {
				return issueProof, errors.New("MongoDB migration journal has invalid original Issue BSON")
			}
			archiveBudget -= len(archived.Data)
			issueProof.issueArchive = append(issueProof.issueArchive, archived)
			continue
		}
		var row mysqlMongoJournalProof
		if err := cursor.Decode(&row); err != nil || row.Index != int64(len(rows)) || len(rows) == receipt.ProofRowCount ||
			row.Kind == "" || len(row.Data) == 0 {
			return issueProof, errors.New("MongoDB migration journal has incomplete or unexpected proof rows")
		}
		proofRow := executionstorage.MySQLMongoProofRow{Kind: row.Kind, ID: row.SourceID, Encoded: row.Data}
		rows = append(rows, proofRow)
		switch row.Kind {
		case "run":
			runID, err := mysqlMongoProofRunID(proofRow, receipt.Version)
			if err != nil || !families && len(issueProof.runIDs) == 0 && runID != receipt.OriginalRunID ||
				len(issueProof.runIDs) > 0 && runID <= issueProof.runIDs[len(issueProof.runIDs)-1] {
				return issueProof, errors.New("MongoDB migration journal has a conflicting original Run roster")
			}
			issueProof.runIDs = append(issueProof.runIDs, runID)
		case "dispatch":
			dispatchCount++
			if families && issueProof.families.addDispatch(proofRow) != nil {
				return issueProof, errors.New("MongoDB migration journal has invalid settled family dispatch proof")
			}
		case "family_member":
			if !families || issueProof.families.addMember(proofRow, receipt.Version) != nil {
				return issueProof, errors.New("MongoDB migration journal has invalid settled family lineage proof")
			}
		case "issue_scope":
			var project []string
			if row.SourceID == "" || json.Unmarshal(row.Data, &project) != nil || len(project) != 1 || project[0] != receipt.ProjectID {
				return issueProof, errors.New("MongoDB migration journal has an invalid original Issue scope")
			}
			if families {
				issueProof.families.issues = append(issueProof.families.issues, row.SourceID)
			} else if receipt.Version == executionstorage.MySQLMongoProjectExportVersion && issueProof.originalIssueID == "" {
				issueProof.originalIssueID = row.SourceID
			} else {
				return issueProof, errors.New("MongoDB migration journal has an invalid original Issue scope")
			}
		case "issue_dispatch_attempt", "issue_dispatch_task", "issue_dispatch_anchor":
			if receipt.Version != executionstorage.MySQLMongoIssueDispatchExportVersion || issueProof.collect(proofRow) != nil {
				return issueProof, errors.New("MongoDB migration journal has invalid versioned Issue dispatch proof")
			}
		}
	}
	wantRuns := receipt.RootCount + receipt.ChildCount
	if receipt.Version == executionstorage.MySQLMongoProjectExportVersion {
		wantRuns = 1
	}
	if err := cursor.Err(); err != nil || len(rows) != receipt.ProofRowCount || len(issueProof.runIDs) != wantRuns || dispatchCount != receipt.DispatchCount ||
		len(issueProof.ledger.Attempts) != receipt.IssueDispatchAttemptCount || len(issueProof.ledger.Tasks) != receipt.IssueDispatchTaskCount {
		return issueProof, errors.New("MongoDB migration journal proof row count differs from its receipt")
	}
	// The one terminal Insight approval is journal metadata. Recognize it
	// independently of the frozen proof count only for its exact handoff.
	if aliasApproval != nil {
		if err := verifyMySQLMongoInsightAliasApprovalJournalScope(ctx, journal, receipt, *aliasApproval); err != nil {
			return issueProof, err
		}
	}
	history, err := executionstorage.ReadMySQLMongoProjectHistory(executionstorage.MySQLMongoHistoryProof{
		ProjectID: receipt.ProjectID, ProjectVersion: receipt.Version, SourceSHA256: receipt.SourceSHA256,
		MRVersion: receipt.MRHistoryVersion, MRRowCount: receipt.MRHistoryRowCount, MRRepositoryAnchorCount: receipt.MRRepositoryAnchorCount,
		InsightVersion: receipt.InsightHistoryVersion, InsightRowCount: receipt.InsightHistoryRowCount,
		IssueRosterVersion: receipt.IssueRosterVersion, IssueRosterRowCount: receipt.IssueRosterRowCount,
	}, rows)
	if err != nil {
		return mysqlMongoIssueDispatchProof{}, err
	}
	if families {
		if err := issueProof.families.validate(receipt, issueProof.runIDs); err != nil {
			return mysqlMongoIssueDispatchProof{}, err
		}
	}
	if history.IssueRosterVersion != 0 {
		if _, found := slices.BinarySearch(history.IssueIDs, issueProof.originalIssueID); issueProof.originalIssueID != "" && !found {
			return mysqlMongoIssueDispatchProof{}, errors.New("MongoDB migration verified Issue roster omits the original linked Issue")
		}
		for _, anchor := range issueProof.anchors {
			_, found := slices.BinarySearch(history.IssueIDs, anchor.ID)
			if found != anchor.Exists {
				return mysqlMongoIssueDispatchProof{}, errors.New("MongoDB migration verified Issue roster disagrees with an original dispatch Issue")
			}
		}
	}
	issueProof.history = history
	return issueProof, validateMySQLMongoOriginalIssueArchive(receipt, issueProof)
}

func mysqlMongoProofRunID(row executionstorage.MySQLMongoProofRow, version int) (string, error) {
	if version == executionstorage.MySQLMongoProjectExportVersion && row.ID != "" {
		return row.ID, nil
	}
	var fields []json.RawMessage
	var runID string
	if err := json.Unmarshal(row.Encoded, &fields); err != nil || len(fields) == 0 ||
		json.Unmarshal(fields[0], &runID) != nil || runID == "" || row.ID != strconv.Itoa(len(runID))+":"+runID+runID {
		return "", errors.New("invalid MySQL Run source proof identity")
	}
	return runID, nil
}

func digestMySQLMongoNative(ctx context.Context, db *mongo.Database, version int) (string, error) {
	return digestFilteredMySQLMongoNative(ctx, db, version, nil, nil)
}

func digestFilteredMySQLMongoNative(ctx context.Context, db *mongo.Database, version int, selectRows func(string) bson.D,
	projectRow func(string, bson.Raw) (bson.Raw, error),
) (string, error) {
	digest := sha256.New()
	writer := json.NewEncoder(digest)
	for _, name := range mysqlMongoNativeProofCollections(version) {
		if err := writer.Encode(name); err != nil {
			return "", err
		}
		filter := bson.D{}
		if selectRows != nil {
			filter = selectRows(name)
		}
		if err := walkMongoReverseDocuments(ctx, db, name, filter, func(raw bson.Raw) error {
			if projectRow != nil {
				var err error
				raw, err = projectRow(name, raw)
				if err != nil {
					return err
				}
			}
			return writer.Encode([]byte(raw))
		}); err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func mysqlMongoNativeProofCollections(version int) []string {
	collections := mysqlMongoProofCollections()
	if version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		return append(append(collections, issueCounters, issueDispatchReceipts), mysqlMongoIssueDispatchCollections...)
	}
	return collections
}

func mysqlMongoProofCollections() []string {
	return append([]string{projectEntries, accountEntries, issueEntries, workflowEntries, workflowRevisions}, mysqlMongoNativeCollections...)
}
