// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

const (
	mysqlMongoDecisionID   = "handoff"
	mysqlMongoRuntimeFence = "execution_mysql_migration_runtime_fence_v1"
	mysqlMongoFenceID      = "candidate"
	mysqlMongoHandoffKind  = "mysql-mongodb-project-handoff"
)

type MySQLMongoHandoffAction string

const (
	AuthorizeMySQLMongoHandoff MySQLMongoHandoffAction = "migration-mongodb-authorize"
	AbortMySQLMongoHandoff     MySQLMongoHandoffAction = "migration-mongodb-abort"
)

type MySQLMongoHandoffIntent struct {
	Stage               MySQLMongoProjectMigration `json:"stage" bson:"stage"`
	Candidate           MySQLMongoCandidate        `json:"candidate" bson:"candidate"`
	VerifiedStageSHA256 string                     `json:"verifiedStageSha256" bson:"verified_stage_sha256"`
	RuntimeAccount      MongoMigrationAccount      `json:"runtimeAccount" bson:"runtime_account"`
	FrozenInsightSHA256 string                     `json:"frozenInsightSha256,omitempty" bson:"frozen_insight_sha256,omitempty"`
}

func (intent MySQLMongoHandoffIntent) Validate() error {
	if err := intent.Stage.Validate(intent.Candidate); err != nil {
		return err
	}
	candidate := intent.Candidate
	if intent.FrozenInsightSHA256 != "" && !mongoMigrationSHA(intent.FrozenInsightSHA256) {
		return errors.New("MongoDB handoff requires the exact approved frozen Insight coverage SHA-256")
	}
	if !mongoMigrationSHA(intent.VerifiedStageSHA256) || !validMySQLMongoAccount(intent.RuntimeAccount) ||
		slices.Contains([]MongoMigrationAccount{candidate.Administrator, candidate.Stager, candidate.Reader}, intent.RuntimeAccount) {
		return errors.New("MongoDB handoff requires the exact verified stage SHA-256 and a separate exact runtime account")
	}
	return nil
}

type MySQLMongoHandoffReceipt struct {
	Kind                     string                  `json:"kind" bson:"kind"`
	Version                  int                     `json:"version" bson:"version"`
	Scope                    string                  `json:"scope" bson:"scope"`
	State                    string                  `json:"state" bson:"state"`
	Intent                   MySQLMongoHandoffIntent `json:"intent" bson:"intent"`
	DecidedAt                time.Time               `json:"decidedAt" bson:"decided_at"`
	RuntimeWriterAuthorized  bool                    `json:"runtimeWriterAuthorized" bson:"runtime_writer_authorized"`
	OriginalDeliverySHA256   string                  `json:"originalDeliverySha256,omitempty" bson:"original_delivery_sha256,omitempty"`
	NativeRepositoriesSHA256 string                  `json:"nativeRepositoriesSha256,omitempty" bson:"native_repositories_sha256,omitempty"`
}

const mysqlMongoHandoffScope = "isolated-settled-project-worker"

type mysqlMongoHandoffRecord struct {
	ID                       string `bson:"_id"`
	MySQLMongoHandoffReceipt `bson:",inline"`
}

type mysqlMongoFenceRecord struct {
	CandidateIdentitySHA256 string `bson:"candidate_identity_sha256"`
	JournalDatabase         string `bson:"journal_database"`
}

// ApplyMySQLMongoHandoff commits a single append-only authorization or abort.
// The DBA narrows the staging principal to journal inserts before deciding and
// provisions the separate runtime account only after observing authorization.
// The method never changes credentials, role grants, or MySQL's durable fence.
func ApplyMySQLMongoHandoff(ctx context.Context, db *mongo.Database, action MySQLMongoHandoffAction,
	intent MySQLMongoHandoffIntent, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoHandoffReceipt, error) {
	return applyMySQLMongoHandoff(ctx, db, action, intent, nil, openSource)
}

func ApplyMySQLMongoHandoffWithApprovedInsight(ctx context.Context, db *mongo.Database,
	intent MySQLMongoHandoffIntent, approved MySQLMongoFrozenInsightVerification, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoHandoffReceipt, error) {
	return applyMySQLMongoHandoff(ctx, db, AuthorizeMySQLMongoHandoff, intent, &approved, openSource)
}

func applyMySQLMongoHandoff(ctx context.Context, db *mongo.Database, action MySQLMongoHandoffAction,
	intent MySQLMongoHandoffIntent, insight *MySQLMongoFrozenInsightVerification, openSource func(context.Context) (*sql.DB, error),
) (MySQLMongoHandoffReceipt, error) {
	var zero MySQLMongoHandoffReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	state := "authorized"
	if action == AbortMySQLMongoHandoff {
		state = "aborted"
	} else if action != AuthorizeMySQLMongoHandoff {
		return zero, errors.New("unknown MongoDB migration handoff action")
	}
	if action == AbortMySQLMongoHandoff && intent.FrozenInsightSHA256 != "" {
		return zero, errors.New("MongoDB abort cannot authorize frozen Insight coverage")
	}
	if err := validateMySQLMongoHandoffInsightApproval(intent, insight); err != nil {
		return zero, err
	}
	candidate := intent.Candidate
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, candidate.Stager, func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoHandoffPrivilege(candidate, resource, action)
	})
	if err != nil {
		return zero, err
	}
	if _, err := mysqlMongoCollectionUUID(ctx, target.execution, mysqlMongoRuntimeFence); err != nil {
		return zero, errors.New("MongoDB handoff requires its preinstalled execution runtime fence")
	}
	existing, err := transaction(ctx, target.execution.Client(), func(ctx context.Context) (MySQLMongoHandoffReceipt, error) {
		return readExactMySQLMongoHandoff(ctx, target, intent, state)
	})
	if err != nil {
		return zero, err
	}
	if existing.Kind != "" {
		if err := checkMySQLMongoDecisionIsolation(ctx, target.execution, existing, false); err != nil {
			return zero, err
		}
		return existing, nil
	}
	if insight != nil {
		for _, name := range []string{insightSources, insightExecutions} {
			if _, err := mysqlMongoCollectionUUID(ctx, target.execution, name); err != nil {
				return zero, errors.New("MongoDB frozen Insight handoff requires the audited native Insight collections")
			}
		}
	}
	if err := checkMySQLMongoIsolation(ctx, target.execution, candidate, nil, false); err != nil {
		return zero, err
	}
	if openSource == nil {
		return zero, errors.New("a new MongoDB handoff decision requires the original fenced MySQL source")
	}
	source, err := openSource(ctx)
	if err != nil {
		return zero, err
	}
	if source == nil {
		return zero, errors.New("MongoDB handoff source opener returned no MySQL connection")
	}
	defer source.Close()
	sourceIntent := executionstorage.MySQLMongoHandoffSource{
		ProjectID: intent.Stage.ProjectID, BatchID: intent.Stage.BatchID, IdentitySHA256: intent.Stage.SourceIdentitySHA256,
		ExportSHA256: intent.Stage.SourceSHA256, CandidateSHA256: intent.Stage.TargetIdentitySHA256,
	}
	var result MySQLMongoHandoffReceipt
	readHistory := func(ctx context.Context) (executionstorage.MySQLMongoOfflineHistory, error) {
		return transaction(ctx, target.execution.Client(), func(tx context.Context) (executionstorage.MySQLMongoOfflineHistory, error) {
			stage, err := verifyMySQLMongoHandoffStage(tx, target, intent, false)
			return stage.frozenSourceHistory(), err
		})
	}
	commit := func(snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
		journal := true
		concern := &writeconcern.WriteConcern{W: "majority", Journal: &journal}
		result, err = transactionWithWriteConcern(ctx, target.execution.Client(), concern,
			func(tx context.Context) (MySQLMongoHandoffReceipt, error) {
				decision, err := readExactMySQLMongoHandoff(tx, target, intent, state)
				if err != nil || decision.Kind != "" {
					return decision, err
				}
				return insertMySQLMongoHandoff(ctx, tx, target, intent, state, snapshot, checkSource)
			})
		return err
	}
	if insight == nil {
		err = executionstorage.WithMySQLMongoHandoffSourceWithHistory(ctx, source, sourceIntent, state == "authorized", readHistory, commit)
	} else {
		err = executionstorage.WithMySQLMongoHandoffSourceWithApprovedInsight(ctx, source, sourceIntent, readHistory, insight.Coverage,
			func(snapshot executionstorage.MySQLMongoProjectSnapshot, _ []executionstorage.MySQLMongoFrozenInsightSource,
				checkSource func(context.Context) error,
			) error {
				return commit(snapshot, checkSource)
			})
	}
	if err != nil {
		return zero, err
	}
	return result, nil
}

func insertMySQLMongoHandoff(ctx, tx context.Context, target mongoMigrationTarget, intent MySQLMongoHandoffIntent, state string,
	snapshot executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error,
) (MySQLMongoHandoffReceipt, error) {
	var zero MySQLMongoHandoffReceipt
	if err := checkMySQLMongoRuntimeStopped(tx, target.execution); err != nil {
		return zero, err
	}
	authorize := state == "authorized"
	stage, err := verifyMySQLMongoHandoffStage(tx, target, intent, authorize)
	if err != nil {
		return zero, err
	}
	var repositorySHA string
	if authorize {
		if !stage.matchesFrozenSourceHistory(snapshot.Plan) {
			return zero, errors.New("MySQL frozen source coverage differs from the verified MongoDB stage")
		}
		if err := verifyMySQLMongoAnchors(tx, target.execution, snapshot); err != nil {
			return zero, err
		}
		if err := checkMySQLMongoDispatchReadback(tx, target.execution, snapshot); err != nil {
			return zero, err
		}
		repositorySHA, err = verifyMySQLMongoOriginalDelivery(tx, target.execution, snapshot)
		if err != nil {
			return zero, err
		}
		if intent.FrozenInsightSHA256 != "" {
			for _, name := range []string{insightSources, insightExecutions} {
				if err := requireEmptyMySQLMongoCollection(tx, target.execution.Collection(name)); err != nil {
					return zero, errors.New("MongoDB frozen Insight handoff requires empty native Insight sources and executions")
				}
			}
		}
		if err := checkMySQLMongoHandoffTargetScope(tx, target.execution, snapshot, target.catalogVersion); err != nil {
			return zero, err
		}
	}
	// Account and database inventory commands cannot run in the snapshot
	// transaction. Check them on the client immediately before the write.
	candidate := intent.Candidate
	if err := checkMySQLMongoIsolation(ctx, target.execution, candidate, nil, false); err != nil {
		return zero, err
	}
	if err := checkMySQLMongoAccount(ctx, target.execution, candidate.Stager, func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoHandoffPrivilege(candidate, resource, action)
	}); err != nil {
		return zero, err
	}
	decision := MySQLMongoHandoffReceipt{
		Kind: mysqlMongoHandoffKind, Version: 1, Scope: mysqlMongoHandoffScope, State: state, Intent: intent,
		DecidedAt: time.Now().UTC().Truncate(time.Millisecond), RuntimeWriterAuthorized: authorize,
		OriginalDeliverySHA256: snapshot.OriginalDeliverySHA, NativeRepositoriesSHA256: repositorySHA,
	}
	if _, err := target.journal.InsertOne(tx, mysqlMongoHandoffRecord{ID: mysqlMongoDecisionID, MySQLMongoHandoffReceipt: decision}); err != nil {
		return zero, classifyMySQLMongoWrite(err)
	}
	if err := checkSource(tx); err != nil {
		return zero, err
	}
	return decision, nil
}

// VerifyMySQLMongoHandoff reads a terminal decision using the independent
// verifier. It can replay the original decision after native runtime writes.
func VerifyMySQLMongoHandoff(ctx context.Context, db *mongo.Database, intent MySQLMongoHandoffIntent) (MySQLMongoHandoffReceipt, error) {
	var zero MySQLMongoHandoffReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	candidate := intent.Candidate
	target, err := openMySQLMongoCandidateWithAccount(ctx, db, candidate, candidate.Reader, func(resource bson.Raw, action string) bool {
		return allowedMySQLMongoPrivilege(candidate, resource, action, false)
	})
	if err != nil {
		return zero, err
	}
	receipt, err := transaction(ctx, target.execution.Client(), func(ctx context.Context) (MySQLMongoHandoffReceipt, error) {
		return readExactMySQLMongoHandoff(ctx, target, intent, "")
	})
	if err != nil {
		return zero, err
	}
	if receipt.Kind == "" {
		return zero, errors.New("MongoDB handoff decision was not committed")
	}
	if err := checkMySQLMongoDecisionIsolation(ctx, target.execution, receipt, false); err != nil {
		return zero, err
	}
	return receipt, nil
}

func checkMySQLMongoDecisionIsolation(ctx context.Context, db *mongo.Database, receipt MySQLMongoHandoffReceipt, requireRuntime bool) error {
	var runtime *MongoMigrationAccount
	if receipt.RuntimeWriterAuthorized {
		runtime = &receipt.Intent.RuntimeAccount
	}
	return checkMySQLMongoIsolation(ctx, db, receipt.Intent.Candidate, runtime, requireRuntime)
}

func readExactMySQLMongoHandoff(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoHandoffIntent,
	state string,
) (MySQLMongoHandoffReceipt, error) {
	receipt, _, err := readExactMySQLMongoHandoffWithStage(ctx, target, intent, state)
	return receipt, err
}

func readExactMySQLMongoHandoffWithStage(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoHandoffIntent,
	state string,
) (MySQLMongoHandoffReceipt, mysqlMongoVerifiedStage, error) {
	var zero MySQLMongoHandoffReceipt
	if err := checkMySQLMongoRuntimeFence(ctx, target.execution, intent.Candidate.IdentitySHA256, intent.Candidate.JournalDatabase); err != nil {
		return zero, mysqlMongoVerifiedStage{}, err
	}
	receipt, err := readMySQLMongoHandoff(ctx, target.journal)
	if err != nil || receipt.Kind == "" {
		return zero, mysqlMongoVerifiedStage{}, err
	}
	if receipt.Intent != intent {
		return zero, mysqlMongoVerifiedStage{}, errors.New("MongoDB candidate already has a different handoff intent")
	}
	if state == "aborted" && receipt.RuntimeWriterAuthorized {
		return zero, mysqlMongoVerifiedStage{}, errors.New("MongoDB candidate was authorized to write; source restoration requires reconciliation of candidate writes")
	}
	if state != "" && receipt.State != state {
		return zero, mysqlMongoVerifiedStage{}, errors.New("MongoDB candidate handoff was aborted")
	}
	stage, err := verifyMySQLMongoHandoffStage(ctx, target, intent, false)
	if err != nil {
		return zero, mysqlMongoVerifiedStage{}, err
	}
	if !receipt.matchesOriginalDeliveryStage(stage) {
		return zero, mysqlMongoVerifiedStage{}, errors.New("MongoDB handoff original delivery authority differs from its stage")
	}
	if receipt.OriginalDeliverySHA256 != "" {
		digest, err := digestMySQLMongoOriginalRepositories(ctx, target.execution, stage.MRRepositoryAnchorCount, nil)
		if err != nil || digest != receipt.NativeRepositoriesSHA256 {
			return zero, mysqlMongoVerifiedStage{}, errors.New("MongoDB handoff differs from the authorized repository BSON or empty native MR ledger")
		}
	}
	return receipt, stage, nil
}

func (receipt MySQLMongoHandoffReceipt) matchesOriginalDeliveryStage(stage mysqlMongoVerifiedStage) bool {
	want := receipt.RuntimeWriterAuthorized && stage.MRHistoryVersion == executionstorage.MySQLMongoMRRepositoryAnchorsVersion && stage.MRHistoryRowCount > 0
	return (receipt.OriginalDeliverySHA256 != "") == want && (!want ||
		stage.Version == executionstorage.MySQLMongoIssueDispatchExportVersion && stage.MRRepositoryAnchorCount > 0)
}

func readMySQLMongoHandoff(ctx context.Context, journal *mongo.Collection) (MySQLMongoHandoffReceipt, error) {
	var record mysqlMongoHandoffRecord
	err := journal.FindOne(ctx, idFilter(mysqlMongoDecisionID)).Decode(&record)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return MySQLMongoHandoffReceipt{}, nil
	}
	if err != nil || record.Kind != mysqlMongoHandoffKind || record.Version != 1 || record.Scope != mysqlMongoHandoffScope ||
		record.DecidedAt.IsZero() || record.State != "authorized" && record.State != "aborted" ||
		record.RuntimeWriterAuthorized != (record.State == "authorized") || record.Intent.Validate() != nil ||
		record.Intent.FrozenInsightSHA256 != "" && !record.RuntimeWriterAuthorized ||
		(record.OriginalDeliverySHA256 != "" || record.NativeRepositoriesSHA256 != "") &&
			(!record.RuntimeWriterAuthorized || !mongoMigrationSHA(record.OriginalDeliverySHA256) || !mongoMigrationSHA(record.NativeRepositoriesSHA256)) {
		return MySQLMongoHandoffReceipt{}, errors.New("MongoDB migration candidate has an invalid handoff record")
	}
	return record.MySQLMongoHandoffReceipt, nil
}

func verifyMySQLMongoHandoffStage(ctx context.Context, target mongoMigrationTarget, intent MySQLMongoHandoffIntent,
	checkNative bool,
) (mysqlMongoVerifiedStage, error) {
	stage, err := validateMySQLMongoProjectReceipt(ctx, target, intent.Stage, checkNative)
	if err != nil {
		return mysqlMongoVerifiedStage{}, err
	}
	if stage.Kind == "" {
		return mysqlMongoVerifiedStage{}, errors.New("MongoDB handoff requires the exact committed project stage")
	}
	if intent.FrozenInsightSHA256 != "" && stage.InsightHistoryVersion != executionstorage.MySQLMongoInsightHistoryVersion {
		return mysqlMongoVerifiedStage{}, errors.New("MongoDB handoff requires a verified archive for approved frozen Insight coverage")
	}
	if stage.Version == executionstorage.MySQLMongoSettledFamilyExportVersion {
		return mysqlMongoVerifiedStage{}, errors.New("MongoDB settled family stage supports offline verification only")
	}
	digest, err := hashMySQLMongoReport(stage.MySQLMongoProjectReceipt)
	if err != nil || intent.VerifiedStageSHA256 != digest {
		return mysqlMongoVerifiedStage{}, errors.New("MongoDB handoff stage differs from the independently verified receipt SHA-256")
	}
	return stage, nil
}

func hashMySQLMongoReport(receipt any) (string, error) {
	body, err := json.Marshal(receipt)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(append(body, '\n'))
	return hex.EncodeToString(digest[:]), nil
}

func allowedMySQLMongoHandoffPrivilege(candidate MySQLMongoCandidate, resource bson.Raw, action string) bool {
	if allowedMySQLMongoPrivilege(candidate, resource, action, false) {
		return true
	}
	database, _ := resource.Lookup("db").StringValueOK()
	collection, _ := resource.Lookup("collection").StringValueOK()
	return action == "insert" && database == candidate.JournalDatabase && collection == mysqlMongoJournal
}

func checkMySQLMongoRuntimeFence(ctx context.Context, db *mongo.Database, identity, journalDatabase string) error {
	collection := db.Collection(mysqlMongoRuntimeFence)
	var fence mysqlMongoFenceRecord
	if err := collection.FindOne(ctx, idFilter(mysqlMongoFenceID)).Decode(&fence); err != nil ||
		fence.CandidateIdentitySHA256 != identity || fence.JournalDatabase != journalDatabase {
		return errors.New("MongoDB migration requires the exact preinstalled execution runtime fence")
	}
	return nil
}

func checkMySQLMongoHandoffTargetScope(ctx context.Context, db *mongo.Database, snapshot executionstorage.MySQLMongoProjectSnapshot, catalogVersion int) error {
	counts := snapshot.Plan.Counts
	anchors := map[string]int64{projectEntries: 1, workflowEntries: int64(counts.WorkflowIDs),
		workflowRevisions: int64(counts.WorkflowRevisions), accountEntries: 0, issueEntries: 0}
	if snapshot.OriginalDeliverySHA != "" {
		anchors[repositoryEntries] = int64(counts.MRRepositoryAnchors)
	}
	for _, account := range snapshot.Accounts {
		if account.Exists {
			anchors[accountEntries]++
		}
	}
	if snapshot.Plan.Version == executionstorage.MySQLMongoIssueDispatchExportVersion {
		for _, issue := range snapshot.IssueDispatchAnchors {
			if !issue.Exists {
				continue
			}
			anchors[issueEntries]++
			var source domain.Issue
			if json.Unmarshal(issue.Payload, &source) != nil {
				return errors.New("MongoDB handoff source contains an invalid Issue anchor")
			}
			if source.Number > 0 {
				anchors[issueCounters] = 1
			}
		}
	} else if snapshot.Plan.Version == executionstorage.MySQLMongoSettledFamilyExportVersion {
		anchors[issueEntries] = int64(len(snapshot.FamilyIssues))
	} else if snapshot.IssueID != "" {
		anchors[issueEntries] = 1
	}
	collections, err := mysqlMongoCatalogCollections(catalogVersion)
	if err != nil {
		return errors.New("could not read the bounded MongoDB handoff execution catalog")
	}
	for name := range collections {
		if name == schemaHistory || slices.Contains(mysqlMongoNativeCollections, name) || mysqlMongoIssueDispatchCollection(name) {
			continue
		}
		want := anchors[name]
		count, err := db.Collection(name).CountDocuments(ctx, bson.D{}, options.Count().SetLimit(want+1))
		if err != nil || count != want {
			return errors.New("MongoDB candidate contains data outside the one-project handoff")
		}
	}
	return nil
}

func mysqlMongoCatalogCollections(version int) (map[string]bool, error) {
	plans, err := readMigrations()
	if err != nil {
		return nil, err
	}
	collections := make(map[string]bool)
	if version < mysqlMongoLegacyCatalogVersion || version > len(plans) {
		return nil, errors.New("unsupported MongoDB migration catalog version")
	}
	for _, plan := range plans[:version] {
		for _, name := range plan.Collections {
			collections[name] = true
		}
	}
	return collections, nil
}
