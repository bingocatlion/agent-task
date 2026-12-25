// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const (
	mongoMySQLReverseCandidateJournal             = "execution_mongodb_reverse_migration_batches"
	MongoMySQLReverseDigestFormat                 = "mongodb-mysql-typed-settled-history-v1"
	MongoMySQLReverseIssueDispatchDigestFormat    = "mongodb-mysql-typed-settled-history-v2"
	MongoMySQLReverseNativeIssueDigestFormat      = "mongodb-mysql-typed-settled-history-v3"
	MongoMySQLReverseNativeIssueFormat            = 3
	MongoMySQLReverseOriginalDeliveryFormat       = 4
	MongoMySQLReverseOriginalDeliveryDigestFormat = "mongodb-mysql-typed-original-delivery-v4"
	MongoMySQLReverseOfflineFamilyFormat          = 5
	MongoMySQLReverseOfflineFamilyDigestFormat    = "mongodb-mysql-offline-settled-family-v5"
	MongoMySQLReverseNativeFamilyFormat           = 6
	MongoMySQLReverseNativeFamilyDigestFormat     = "mongodb-mysql-fenced-native-family-v6"
	MongoMySQLNativeFamilyAttemptsTable           = "execution_mongodb_family_child_attempts_v1"
	mongoMySQLReversePendingGrantFormat           = -1
	mongoMySQLReverseStageKind                    = "mongodb-mysql-reverse-stage"
)

var reverseMongoNativeIssueEvidenceRelation = reverseManifestRelation{
	name: mongoMySQLReturnIssueEvidenceTable, columns: "kind:s record_id:s payload:x", order: "kind, record_id",
}

var reverseMongoFamilyRunnerEvidence = reverseManifestRelation{
	name: "runner_tasks", order: "id",
	columns: "id:s runner_id:s provider:s status:s lease_owner:s lease_until:d desired_state:s attempt:i max_attempts:i payload:j created_at:d updated_at:d",
}

var reverseMongoNativeFamilyAttempts = reverseManifestRelation{
	name: MongoMySQLNativeFamilyAttemptsTable, order: "child_run_id",
	columns: "child_run_id:s parent_run_id:s parent_node_id:s attempt:i project_id:s workflow_id:s workspace_run_id:s created_at:d parent_attempt:i current_attachment:b",
}

// MongoMySQLNativeFamilyAttemptsDDL is installed only on a dedicated,
// already fenced v6 SQL candidate before granting the staging login INSERT.
const MongoMySQLNativeFamilyAttemptsDDL = `CREATE TABLE execution_mongodb_family_child_attempts_v1 (
 child_run_id VARCHAR(64) NOT NULL PRIMARY KEY,
 parent_run_id VARCHAR(64) NOT NULL,
 parent_node_id VARCHAR(128) NOT NULL,
 attempt INT NOT NULL,
 project_id VARCHAR(128) NOT NULL,
 workflow_id VARCHAR(128) NOT NULL,
 workspace_run_id VARCHAR(64) NOT NULL,
 created_at DATETIME(6) NOT NULL,
 parent_attempt INT NOT NULL,
 current_attachment BOOLEAN NOT NULL,
 UNIQUE KEY exact_parent_attempt (parent_run_id, parent_node_id, attempt)
) ENGINE=InnoDB CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin`

func mongoMySQLReverseDigestFormat(format int) string {
	switch format {
	case 0:
		return MongoMySQLReverseDigestFormat
	case 2:
		return MongoMySQLReverseIssueDispatchDigestFormat
	case MongoMySQLReverseNativeIssueFormat:
		return MongoMySQLReverseNativeIssueDigestFormat
	case MongoMySQLReverseOriginalDeliveryFormat:
		return MongoMySQLReverseOriginalDeliveryDigestFormat
	case MongoMySQLReverseOfflineFamilyFormat:
		return MongoMySQLReverseOfflineFamilyDigestFormat
	case MongoMySQLReverseNativeFamilyFormat:
		return MongoMySQLReverseNativeFamilyDigestFormat
	default:
		return ""
	}
}

func mysqlMongoReverseRelationsForFormat(format int) ([]mysqlReverseRelation, error) {
	switch format {
	case 0:
		return mysqlReverseRelations(), nil
	case 2:
		return mysqlReverseRelationsForDigest(postgresReverseIssueDispatchMigrationFormat)
	case MongoMySQLReverseNativeIssueFormat:
		manifest := reverseManifestRelationsForFormat(postgresReverseIssueDispatchMigrationFormat)
		return mysqlReverseRelationsFor(append(manifest, reverseMongoNativeIssueEvidenceRelation)), nil
	case MongoMySQLReverseOriginalDeliveryFormat:
		manifest := reverseManifestRelationsForFormat(postgresReverseIssueDispatchMigrationFormat)
		return mysqlReverseRelationsFor(append(manifest, mysqlMongoOriginalDeliveryManifest...)), nil
	case MongoMySQLReverseOfflineFamilyFormat:
		return mysqlReverseRelationsFor(append(slices.Clone(reverseManifestRelations), reverseMongoFamilyRunnerEvidence)), nil
	case MongoMySQLReverseNativeFamilyFormat:
		return mysqlReverseRelationsFor(append(slices.Clone(reverseManifestRelations), reverseMongoFamilyRunnerEvidence, reverseMongoNativeFamilyAttempts)), nil
	default:
		return nil, errors.New("unsupported MongoDB reverse migration digest format")
	}
}

// MongoMySQLReverseSourceProof binds the typed input to the sealed MongoDB
// candidate and the same frozen MySQL instance used in the forward handoff.
type MongoMySQLReverseSourceProof struct {
	ProjectID                   string `json:"projectId"`
	ForwardBatchID              string `json:"forwardBatchId"`
	OriginalMySQLIdentitySHA256 string `json:"originalMySqlIdentitySha256"`
	OriginalMySQLSHA256         string `json:"originalMySqlSha256"`
	MongoCandidateSHA256        string `json:"mongoCandidateSha256"`
	MongoReplicaSetID           string `json:"mongoReplicaSetId"`
	AuthorizationSHA256         string `json:"authorizationSha256,omitempty"`
	FenceSHA256                 string `json:"fenceSha256,omitempty"`
	OfflineStageSHA256          string `json:"offlineStageSha256,omitempty"`
	FamilyLineageSHA256         string `json:"familyLineageSha256,omitempty"`
	SourceSHA256                string `json:"sourceSha256"`
	Format                      int    `json:"format,omitempty"`
}

func (proof MongoMySQLReverseSourceProof) validate() error {
	if mongoMySQLReverseDigestFormat(proof.Format) == "" {
		return errors.New("unsupported MongoDB reverse migration digest format")
	}
	if proof.ProjectID == "" || proof.ForwardBatchID == "" || strings.TrimSpace(proof.ProjectID) != proof.ProjectID ||
		strings.TrimSpace(proof.ForwardBatchID) != proof.ForwardBatchID || strings.ContainsAny(proof.ProjectID+proof.ForwardBatchID, "\x00\t\r\n") {
		return errors.New("MongoDB reverse stage requires the exact authorized project and forward batch")
	}
	digests := []string{proof.OriginalMySQLIdentitySHA256, proof.OriginalMySQLSHA256, proof.MongoCandidateSHA256, proof.SourceSHA256}
	if proof.Format == MongoMySQLReverseNativeFamilyFormat {
		digests = append(digests, proof.FamilyLineageSHA256)
	} else if proof.FamilyLineageSHA256 != "" {
		return errors.New("MongoDB reverse stage requires a native family format for lineage evidence")
	}
	if proof.offlineFamily() {
		if proof.AuthorizationSHA256 != "" || proof.FenceSHA256 != "" {
			return errors.New("offline settled family return requires no prior runtime authorization")
		}
		digests = append(digests, proof.OfflineStageSHA256)
	} else {
		if proof.OfflineStageSHA256 != "" {
			return errors.New("authorized MongoDB return cannot consume an offline family receipt")
		}
		digests = append(digests, proof.AuthorizationSHA256, proof.FenceSHA256)
	}
	for _, digest := range digests {
		if !migrationDigestPattern.MatchString(digest) {
			return errors.New("MongoDB reverse stage requires exact source, authorization, fence and typed plan SHA-256 values")
		}
	}
	replicaSetID, err := hex.DecodeString(proof.MongoReplicaSetID)
	if err != nil || len(replicaSetID) != 12 || proof.MongoReplicaSetID == strings.Repeat("0", 24) ||
		strings.ToLower(proof.MongoReplicaSetID) != proof.MongoReplicaSetID {
		return errors.New("MongoDB reverse stage requires the exact replica-set ID")
	}
	return nil
}

func (proof MongoMySQLReverseSourceProof) DigestBinding(snapshotSHA256 string) []string {
	if proof.offlineFamily() {
		binding := []string{mongoMySQLReverseDigestFormat(proof.Format), proof.ProjectID, proof.ForwardBatchID, proof.OriginalMySQLIdentitySHA256,
			proof.OriginalMySQLSHA256, proof.MongoCandidateSHA256, proof.MongoReplicaSetID, proof.OfflineStageSHA256, snapshotSHA256}
		if proof.Format == MongoMySQLReverseNativeFamilyFormat {
			binding = append(binding, proof.FamilyLineageSHA256)
		}
		return binding
	}
	return []string{mongoMySQLReverseDigestFormat(proof.Format), proof.ProjectID, proof.ForwardBatchID, proof.OriginalMySQLIdentitySHA256,
		proof.OriginalMySQLSHA256, proof.AuthorizationSHA256, proof.FenceSHA256, snapshotSHA256}
}

func (proof MongoMySQLReverseSourceProof) offlineFamily() bool {
	return proof.Format == MongoMySQLReverseOfflineFamilyFormat || proof.Format == MongoMySQLReverseNativeFamilyFormat
}

func (proof MongoMySQLReverseSourceProof) receiptVersion() int {
	if proof.Format != 0 {
		return proof.Format
	}
	return 1
}

// The exact source SHA-256 already binds the format. Intents created without a
// format (including existing CLI invocations) learn it from the sealed source
// or validate it by recomputing the corresponding candidate manifest.
func (proof MongoMySQLReverseSourceProof) matchesIntent(expected MongoMySQLReverseSourceProof) bool {
	if expected.Format == 0 {
		expected.Format = proof.Format
	}
	return proof == expected
}

type MongoMySQLReverseCandidateIntent struct {
	Candidate MySQLReverseCandidate
	Source    MongoMySQLReverseSourceProof
}

func (intent MongoMySQLReverseCandidateIntent) Validate() error {
	if err := intent.Source.validate(); err != nil {
		return err
	}
	return intent.Candidate.validate()
}

type MongoMySQLReverseCandidateReceipt struct {
	Kind                      string                       `json:"kind"`
	Version                   int                          `json:"version"`
	Source                    MongoMySQLReverseSourceProof `json:"source"`
	OriginalMySQLServerSHA256 string                       `json:"originalMySqlServerSha256"`
	MongoSnapshotSHA256       string                       `json:"mongoSnapshotSha256"`
	CandidateIdentitySHA256   string                       `json:"candidateIdentitySha256"`
	DigestFormat              string                       `json:"digestFormat"`
	Counts                    map[string]int               `json:"counts"`
	CompletedAt               time.Time                    `json:"completedAt"`
	CatalogSHA256             string                       `json:"catalogSha256,omitempty"`
}

type MongoMySQLReverseCandidateInput struct {
	Proof               MongoMySQLReverseSourceProof
	OriginalServerUUID  string
	MongoSnapshotSHA256 string
	Counts              map[string]int
	Rows                []MySQLReverseStageRow
}

// MongoMySQLReverseCandidateSource invokes its consumer while the original
// MySQL read lock is held. recheck must verify the complete sealed MongoDB
// snapshot and both source fences again before the consumer commits.
type MongoMySQLReverseCandidateSource func(context.Context,
	func(MongoMySQLReverseCandidateInput, func(context.Context) error) error) error

func StageMongoMySQLReverseCandidate(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseCandidateIntent,
	source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseCandidateReceipt, error) {
	receipt, err := processMongoMySQLReverseCandidate(ctx, candidate, intent, source, true, nil)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func VerifyMongoMySQLReverseCandidate(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseCandidateIntent) (MongoMySQLReverseCandidateReceipt, error) {
	receipt, err := processMongoMySQLReverseCandidate(ctx, candidate, intent, nil, false, nil)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

// WithVerifiedMongoMySQLNativeFamilyStage exposes the exact fenced v6 rows
// to a readback while the independent candidate reader owns the transaction.
func WithVerifiedMongoMySQLNativeFamilyStage(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseCandidateIntent,
	stageSHA256 string, readback func(*sql.Tx, MongoMySQLReverseCandidateReceipt) error,
) error {
	if intent.Source.Format != MongoMySQLReverseNativeFamilyFormat || !migrationDigestPattern.MatchString(stageSHA256) || readback == nil {
		return errors.New("MongoDB native family MySQL readback requires the exact independently verified v6 stage SHA-256")
	}
	_, err := processMongoMySQLReverseCandidate(ctx, candidate, intent, nil, false, func(tx *sql.Tx, receipt MongoMySQLReverseCandidateReceipt) error {
		digest, err := mysqlReverseReceiptSHA256(receipt)
		if err != nil || digest != stageSHA256 {
			return errors.New("MongoDB native family MySQL readback differs from the independently verified v6 stage")
		}
		return readback(tx, receipt)
	})
	return sanitizeMySQLReverseCandidateError(err)
}

func processMongoMySQLReverseCandidate(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseCandidateIntent,
	source MongoMySQLReverseCandidateSource, staging bool, readback func(*sql.Tx, MongoMySQLReverseCandidateReceipt) error,
) (MongoMySQLReverseCandidateReceipt, error) {
	var zero MongoMySQLReverseCandidateReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if candidate == nil {
		return zero, errors.New("MongoDB reverse stage requires a dedicated MySQL candidate connection")
	}
	conn, release, err := lockMySQL(ctx, candidate, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	// Before the source or receipt establishes the exact format, only the
	// union of the individually scoped writer grant sets is allowed.
	if err := checkMongoMySQLCandidateFence(ctx, conn, intent.Candidate, staging, false, mongoMySQLReversePendingGrantFormat); err != nil {
		return zero, err
	}
	steps, err := mysqlPlan()
	if err != nil {
		return zero, err
	}
	audit, err := inspectMySQL(ctx, conn, steps)
	if err != nil {
		return zero, err
	}
	if audit.Version != audit.TargetVersion || len(audit.Pending) != 0 {
		return zero, errors.New("MongoDB reverse stage requires the complete initialized MySQL release catalog")
	}
	isolation := sql.LevelRepeatableRead
	if staging {
		isolation = sql.LevelReadCommitted
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: !staging})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseJournalTable(ctx, tx, mongoMySQLReverseCandidateJournal); err != nil {
		return zero, err
	}
	receipt, found, err := readMongoMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if found {
		if err := verifyMongoMySQLCandidateReceipt(ctx, tx, intent, receipt); err != nil {
			return zero, err
		}
		if readback != nil {
			if err := readback(tx, receipt); err != nil {
				return zero, err
			}
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		if err := checkMongoMySQLCandidateFence(ctx, conn, intent.Candidate, staging, false, receipt.Source.Format); err != nil {
			return zero, err
		}
		return receipt, nil
	}
	if !staging {
		return zero, errors.New("MongoDB reverse MySQL candidate has no committed staging receipt")
	}
	if source == nil {
		return zero, errors.New("a new MongoDB reverse MySQL stage requires the sealed MongoDB and frozen original MySQL sources")
	}
	nativeCatalog, err := inspectMongoMySQLReturnIssueCatalog(ctx, tx)
	if err != nil {
		return zero, err
	}
	if err := checkMongoMySQLCandidateClosure(ctx, tx, nil, true, nativeCatalog); err != nil {
		return zero, err
	}
	if err := checkMongoMySQLCandidateFence(ctx, tx, intent.Candidate, true, true, mongoMySQLReversePendingGrantFormat); err != nil {
		return zero, err
	}
	committed := false
	err = source(ctx, func(input MongoMySQLReverseCandidateInput, recheck func(context.Context) error) error {
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
		if committed {
			return errors.New("MongoDB reverse source published its typed input more than once")
		}
		if recheck == nil {
			return errors.New("MongoDB reverse source requires a final full fence recheck")
		}
		if err := matchMongoMySQLReturnIssueCatalog(nativeCatalog, input.Proof.Format); err != nil {
			return err
		}
		if err := checkMongoMySQLCandidateFence(ctx, tx, intent.Candidate, true, true, input.Proof.Format); err != nil {
			return err
		}
		var err error
		receipt, err = stageMongoMySQLCandidateRows(ctx, tx, intent, input)
		if err != nil {
			return err
		}
		if err := checkMongoMySQLCandidateFence(ctx, tx, intent.Candidate, true, true, input.Proof.Format); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit MongoDB reverse MySQL candidate; retry the exact stage to reconcile: %v", sanitizeMySQLReverseCandidateError(err))
		}
		committed = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !committed {
		return zero, errors.New("MongoDB reverse source did not publish a complete typed stage")
	}
	return receipt, nil
}

func stageMongoMySQLCandidateRows(ctx context.Context, tx *sql.Tx,
	intent MongoMySQLReverseCandidateIntent, input MongoMySQLReverseCandidateInput,
) (MongoMySQLReverseCandidateReceipt, error) {
	var zero MongoMySQLReverseCandidateReceipt
	if input.Proof.validate() != nil || !input.Proof.matchesIntent(intent.Source) || !mysqlReverseServerUUID.MatchString(input.OriginalServerUUID) ||
		!migrationDigestPattern.MatchString(input.MongoSnapshotSHA256) {
		return zero, errors.New("MongoDB reverse source differs from the exact stage intent")
	}
	if input.OriginalServerUUID == intent.Candidate.ServerUUID {
		return zero, errors.New("MongoDB reverse MySQL candidate must be a separate server from the frozen original")
	}
	relations, err := mysqlMongoReverseRelationsForFormat(input.Proof.Format)
	if err != nil {
		return zero, err
	}
	digest, counts, ordered, err := bindMySQLReverseStageRows(relations, input.Proof.DigestBinding(input.MongoSnapshotSHA256), input.Rows)
	if err != nil {
		return zero, err
	}
	if digest != intent.Source.SourceSHA256 || !maps.Equal(counts, input.Counts) || !validMongoMySQLReverseManifest(input.Proof, counts) {
		return zero, errors.New("MongoDB reverse candidate received rows outside the exact typed source manifest")
	}
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return zero, err
	}
	for _, row := range ordered {
		if err := insertMySQLReverseRow(ctx, tx, relations, row); err != nil {
			return zero, err
		}
	}
	receipt := MongoMySQLReverseCandidateReceipt{Kind: mongoMySQLReverseStageKind, Version: input.Proof.receiptVersion(), Source: input.Proof,
		OriginalMySQLServerSHA256: mysqlReverseHash(input.OriginalServerUUID), MongoSnapshotSHA256: input.MongoSnapshotSHA256,
		CandidateIdentitySHA256: mysqlReverseCandidateIdentity(intent.Candidate), DigestFormat: mongoMySQLReverseDigestFormat(input.Proof.Format),
		Counts: counts, CompletedAt: time.Now().UTC().Truncate(time.Microsecond)}
	if input.Proof.Format == MongoMySQLReverseNativeIssueFormat {
		receipt.CatalogSHA256 = mongoMySQLReturnIssueCatalogSHA256()
	}
	packed, err := json.Marshal(receipt)
	if err != nil {
		return zero, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+quoteMySQLReverseName(mongoMySQLReverseCandidateJournal)+`
		(slot, receipt) VALUES (1, CAST(? AS JSON))`, string(packed)); err != nil {
		return zero, err
	}
	stored, found, err := readMongoMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	storedJSON, err := json.Marshal(stored)
	if err != nil || !found || !bytes.Equal(storedJSON, packed) {
		return zero, errors.New("MongoDB reverse MySQL candidate did not preserve the exact staging receipt")
	}
	if err := verifyMongoMySQLCandidateReceipt(ctx, tx, intent, stored); err != nil {
		return zero, err
	}
	return receipt, nil
}

func readMongoMySQLReverseCandidateReceipt(ctx context.Context, conn mysqlReverseQueries) (MongoMySQLReverseCandidateReceipt, bool, error) {
	var receipt MongoMySQLReverseCandidateReceipt
	found, err := readStrictMongoMySQLReverseReceipt(ctx, conn, mongoMySQLReverseCandidateJournal, &receipt)
	return receipt, found, err
}

func readStrictMongoMySQLReverseReceipt(ctx context.Context, conn mysqlReverseQueries, journal string, receipt any) (bool, error) {
	var raw json.RawMessage
	found, err := readMySQLReverseJournalReceipt(ctx, conn, journal, &raw)
	if err != nil || !found {
		return found, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(receipt); err != nil {
		return false, errors.New("MongoDB reverse MySQL candidate has an invalid journal receipt")
	}
	return true, nil
}

func verifyMongoMySQLCandidateReceipt(ctx context.Context, tx *sql.Tx,
	intent MongoMySQLReverseCandidateIntent, receipt MongoMySQLReverseCandidateReceipt,
) error {
	if !validMongoMySQLStageReceiptFormat(receipt) || !receipt.Source.matchesIntent(intent.Source) ||
		receipt.CandidateIdentitySHA256 != mysqlReverseCandidateIdentity(intent.Candidate) ||
		receipt.OriginalMySQLServerSHA256 == mysqlReverseHash(intent.Candidate.ServerUUID) ||
		!migrationDigestPattern.MatchString(receipt.OriginalMySQLServerSHA256) ||
		!migrationDigestPattern.MatchString(receipt.MongoSnapshotSHA256) || receipt.CompletedAt.IsZero() {
		return errors.New("MongoDB reverse MySQL candidate has a different immutable stage intent or invalid source provenance")
	}
	relations, err := mysqlMongoReverseRelationsForFormat(receipt.Source.Format)
	if err != nil {
		return err
	}
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return err
	}
	nativeCatalog, err := inspectMongoMySQLReturnIssueCatalog(ctx, tx)
	if err != nil {
		return err
	}
	if err := matchMongoMySQLReturnIssueCatalog(nativeCatalog, receipt.Source.Format); err != nil {
		return err
	}
	var auditedMetadata []string
	if receipt.Source.Format == MongoMySQLReverseNativeFamilyFormat {
		apiJournal, err := auditMongoMySQLNativeFamilyAPIAuthority(ctx, tx, receipt)
		if err != nil {
			return err
		}
		if apiJournal {
			auditedMetadata = append(auditedMetadata, MongoMySQLNativeFamilyAPIAuthorityTable)
		}
	}
	if err := checkMongoMySQLCandidateClosure(ctx, tx, relations, false, nativeCatalog, auditedMetadata...); err != nil {
		return err
	}
	digest, counts, err := digestMySQLReverseBoundRows(ctx, tx, relations, receipt.Source.DigestBinding(receipt.MongoSnapshotSHA256))
	if err != nil {
		return err
	}
	if digest != intent.Source.SourceSHA256 || !maps.Equal(counts, receipt.Counts) {
		return errors.New("MongoDB reverse MySQL candidate content differs from the exact typed MongoDB manifest")
	}
	return nil
}

func validMongoMySQLStageReceiptFormat(receipt MongoMySQLReverseCandidateReceipt) bool {
	catalogSHA := ""
	if receipt.Source.Format == MongoMySQLReverseNativeIssueFormat {
		catalogSHA = mongoMySQLReturnIssueCatalogSHA256()
	}
	return receipt.Kind == mongoMySQLReverseStageKind && receipt.Source.validate() == nil &&
		receipt.Version == receipt.Source.receiptVersion() && receipt.DigestFormat == mongoMySQLReverseDigestFormat(receipt.Source.Format) &&
		receipt.CatalogSHA256 == catalogSHA && validMongoMySQLReverseManifest(receipt.Source, receipt.Counts)
}

func validMongoMySQLReverseManifest(proof MongoMySQLReverseSourceProof, counts map[string]int) bool {
	count, present := counts[reverseIssueDispatchManifestRelation.name]
	evidence, hasEvidence := counts[mongoMySQLReturnIssueEvidenceTable]
	familyAttempts, hasFamilyAttempts := counts[MongoMySQLNativeFamilyAttemptsTable]
	if hasFamilyAttempts != (proof.Format == MongoMySQLReverseNativeFamilyFormat) {
		return false
	}
	repositories, hasRepositories := counts["repositories"]
	mrs, hasMRs := counts["mr_delivery_states"]
	if proof.Format == MongoMySQLReverseOriginalDeliveryFormat {
		return present && count > 0 && !hasEvidence && repositories > 0 && mrs >= repositories
	}
	if hasRepositories || hasMRs {
		return false
	}
	switch proof.Format {
	case MongoMySQLReverseNativeIssueFormat:
		return present && count > 0 && hasEvidence && evidence > 0
	case 2:
		return present && count > 0 && !hasEvidence
	case 0:
		return !present && !hasEvidence
	case MongoMySQLReverseOfflineFamilyFormat:
		_, hasRunnerEvidence := counts[reverseMongoFamilyRunnerEvidence.name]
		return !present && !hasEvidence && hasRunnerEvidence && counts["runs"] >= 2 && counts["run_dispatch_keys"] > 0
	case MongoMySQLReverseNativeFamilyFormat:
		_, hasRunnerEvidence := counts[reverseMongoFamilyRunnerEvidence.name]
		return !present && !hasEvidence && hasRunnerEvidence && familyAttempts > 0 &&
			counts["runs"] >= familyAttempts+3 && counts["run_dispatch_keys"] >= 2
	default:
		return false
	}
}

func checkMongoMySQLCandidateClosure(ctx context.Context, tx *sql.Tx, relations []mysqlReverseRelation, newStage, nativeCatalog bool,
	auditedMetadata ...string,
) error {
	if nativeCatalog {
		auditedMetadata = append(auditedMetadata, mongoMySQLReturnIssueSchemaTable)
	}
	return checkMySQLReverseCandidateJournalClosure(ctx, tx, relations, mongoMySQLReverseCandidateJournal, newStage, auditedMetadata...)
}

func checkMongoMySQLCandidateFence(ctx context.Context, conn mysqlReverseQueries, candidate MySQLReverseCandidate, staging, writing bool, format int) error {
	account := candidate.ReaderAccount
	if staging {
		account = candidate.WriterAccount
	}
	return checkMongoMySQLCandidateScope(ctx, conn, candidate, account, writing, func(grant, privileges, object string) bool {
		return mongoMySQLCandidateStageGrant(grant, privileges, object, candidate.Database, staging, format)
	})
}

func mongoMySQLCandidateStageGrant(grant, privileges, object, database string, staging bool, format int) bool {
	if staging && mysqlReverseCandidateInsertGrant(privileges) {
		prefix := quoteMySQLReverseName(database) + "."
		if (format == MongoMySQLReverseOfflineFamilyFormat || format == MongoMySQLReverseNativeFamilyFormat || format == mongoMySQLReversePendingGrantFormat) &&
			object == prefix+quoteMySQLReverseName(reverseMongoFamilyRunnerEvidence.name) {
			return true
		}
		if (format == MongoMySQLReverseNativeFamilyFormat || format == mongoMySQLReversePendingGrantFormat) &&
			object == prefix+quoteMySQLReverseName(MongoMySQLNativeFamilyAttemptsTable) {
			return true
		}
		if (format == 2 || format == MongoMySQLReverseNativeIssueFormat || format == MongoMySQLReverseOriginalDeliveryFormat || format == mongoMySQLReversePendingGrantFormat) &&
			object == prefix+quoteMySQLReverseName(reverseIssueDispatchManifestRelation.name) ||
			(format == MongoMySQLReverseNativeIssueFormat || format == mongoMySQLReversePendingGrantFormat) &&
				object == prefix+quoteMySQLReverseName(mongoMySQLReturnIssueEvidenceTable) {
			return true
		}
		if format == MongoMySQLReverseOriginalDeliveryFormat || format == mongoMySQLReversePendingGrantFormat {
			for _, relation := range mysqlMongoOriginalDeliveryManifest {
				if object == prefix+quoteMySQLReverseName(relation.name) {
					return true
				}
			}
		}
	}
	return mongoMySQLCandidateGrant(grant, privileges, object, database, staging)
}

func checkMongoMySQLCandidateScope(ctx context.Context, conn mysqlReverseQueries, candidate MySQLReverseCandidate,
	account string, writing bool, operationGrant func(grant, privileges, object string) bool, peers ...string,
) error {
	if err := checkMySQLReverseCandidateMaintenance(ctx, conn, candidate, account, writing, peers...); err != nil {
		return err
	}
	canInspectSchemas, canInspectTables := false, false
	if err := checkMySQLReverseGrants(ctx, conn, func(grant string) bool {
		privileges, object, ok := mysqlReverseGrantParts(grant)
		if ok && privileges == "SHOW DATABASES" && object == "*.*" {
			canInspectSchemas = true
			return true
		}
		if ok && privileges == "SELECT" && object == quoteMySQLReverseName(candidate.Database)+".*" {
			canInspectTables = true
		}
		return ok && operationGrant(grant, privileges, object)
	}); err != nil {
		return err
	}
	if !canInspectSchemas || !canInspectTables {
		return errors.New("MongoDB reverse MySQL candidate requires complete schema and table inventory visibility")
	}
	var isolated, foreignJournal bool
	if err := conn.QueryRowContext(ctx, `SELECT NOT EXISTS (SELECT 1 FROM information_schema.SCHEMATA
		WHERE SCHEMA_NAME NOT IN ('mysql','information_schema','performance_schema','sys') AND SCHEMA_NAME <> DATABASE()),
		EXISTS (SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN (?, ?))`,
		mysqlReverseJournal, mysqlReverseHandoffJournal).Scan(&isolated, &foreignJournal); err != nil {
		return err
	}
	if !isolated || foreignJournal {
		return errors.New("MongoDB reverse MySQL candidate requires an isolated execution database with no PostgreSQL reverse journal")
	}
	return nil
}

func mongoMySQLCandidateGrant(grant, privileges, object, database string, staging bool) bool {
	if privileges == "USAGE" || strings.HasPrefix(object, quoteMySQLReverseName(database)+".") {
		return mysqlReverseCandidateJournalGrant(grant, database, mongoMySQLReverseCandidateJournal, staging)
	}
	switch object {
	case "`performance_schema`.`threads`", "`performance_schema`.`replication_connection_configuration`":
		return privileges == "SELECT"
	case "`mysql`.`user`":
		metadata := []string{"account_locked", "create_user_priv", "grant_priv", "host", "super_priv", "user"}
		if !strings.HasPrefix(privileges, "SELECT (") || !strings.HasSuffix(privileges, ")") {
			return false
		}
		columns := strings.Split(strings.TrimSuffix(strings.TrimPrefix(privileges, "SELECT ("), ")"), ", ")
		for i, column := range columns {
			columns[i] = strings.ToLower(strings.Trim(column, "`"))
		}
		slices.Sort(columns)
		return slices.Equal(columns, metadata)
	default:
		return false
	}
}
