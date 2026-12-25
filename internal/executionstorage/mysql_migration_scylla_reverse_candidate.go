// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"
)

const ScyllaMySQLReverseDigestFormat = "scylladb-mysql-typed-settled-history-and-native-evidence-v1"
const ScyllaMySQLReverseIssueDispatchDigestFormat = "scylladb-mysql-typed-issue-dispatch-and-native-evidence-v2"
const ScyllaMySQLReverseIssueDispatchFormat = 2
const ScyllaMySQLReverseNativeIssueDigestFormat = "scylladb-mysql-typed-native-issue-dispatch-and-native-evidence-v3"
const ScyllaMySQLReverseNativeIssueFormat = 3
const ScyllaMySQLReverseReportFormat = 4
const ScyllaMySQLReverseReportDigestFormat = "scylladb-mysql-typed-run-and-original-delivery-v4"
const ScyllaMySQLReverseInsightFormat = 5
const ScyllaMySQLReverseInsightDigestFormat = "scylladb-mysql-typed-run-delivery-and-insight-v5"
const scyllaMySQLReverseStageKind = "scylladb-mysql-reverse-stage"

var scyllaMySQLReverseKeyspacePattern = regexp.MustCompile(`^[a-z][a-z0-9_]{0,47}$`)

type ScyllaMySQLReverseSourceProof struct {
	Format                      int    `json:"format,omitempty"`
	ProjectID                   string `json:"projectId"`
	ForwardBatchID              string `json:"forwardBatchId"`
	Keyspace                    string `json:"keyspace"`
	OriginalMySQLIdentitySHA256 string `json:"originalMySqlIdentitySha256"`
	OriginalMySQLSHA256         string `json:"originalMySqlSha256"`
	ScyllaCandidateSHA256       string `json:"scyllaCandidateSha256"`
	AuthorizationSHA256         string `json:"authorizationSha256"`
	FenceSHA256                 string `json:"fenceSha256"`
	SourceSHA256                string `json:"sourceSha256"`
	NativeEvidenceSHA256        string `json:"nativeEvidenceSha256"`
}

func (proof ScyllaMySQLReverseSourceProof) DigestBinding(snapshotSHA256 string) []string {
	format := ScyllaMySQLReverseDigestFormat
	switch proof.Format {
	case ScyllaMySQLReverseIssueDispatchFormat:
		format = ScyllaMySQLReverseIssueDispatchDigestFormat
	case ScyllaMySQLReverseNativeIssueFormat:
		format = ScyllaMySQLReverseNativeIssueDigestFormat
	}
	return []string{format, proof.Keyspace, proof.ProjectID, proof.ForwardBatchID, proof.OriginalMySQLIdentitySHA256,
		proof.OriginalMySQLSHA256, proof.AuthorizationSHA256, proof.FenceSHA256, snapshotSHA256}
}

func (proof ScyllaMySQLReverseSourceProof) validate() error {
	if proof.Format != 0 && !scyllaMySQLReverseWithIssueDispatch(proof.Format) {
		return errors.New("unsupported ScyllaDB reverse source format")
	}
	if proof.ProjectID == "" || proof.ForwardBatchID == "" || strings.TrimSpace(proof.ProjectID) != proof.ProjectID ||
		strings.TrimSpace(proof.ForwardBatchID) != proof.ForwardBatchID || strings.ContainsAny(proof.ProjectID+proof.ForwardBatchID, "\x00\t\r\n") ||
		!scyllaMySQLReverseKeyspacePattern.MatchString(proof.Keyspace) || strings.HasPrefix(proof.Keyspace, "system") {
		return errors.New("ScyllaDB reverse stage requires the exact authorized project, forward batch and keyspace")
	}
	for _, digest := range []string{proof.OriginalMySQLIdentitySHA256, proof.OriginalMySQLSHA256, proof.ScyllaCandidateSHA256,
		proof.AuthorizationSHA256, proof.FenceSHA256, proof.SourceSHA256, proof.NativeEvidenceSHA256} {
		if !migrationDigestPattern.MatchString(digest) {
			return errors.New("ScyllaDB reverse stage requires exact source, authorization, fence, typed history and native evidence SHA-256 values")
		}
	}
	return nil
}

func scyllaMySQLReverseWithIssueDispatch(format int) bool {
	return format == ScyllaMySQLReverseIssueDispatchFormat || scyllaMySQLReverseUsesNativeIssueCatalog(format)
}

func scyllaMySQLReverseUsesNativeIssueCatalog(format int) bool {
	return format == ScyllaMySQLReverseNativeIssueFormat || IsScyllaMySQLReverseReportFormat(format)
}

func IsScyllaMySQLReverseReportFormat(format int) bool {
	return format == ScyllaMySQLReverseReportFormat || format == ScyllaMySQLReverseInsightFormat
}

func scyllaMySQLReverseRelations(format int) []mysqlReverseRelation {
	if scyllaMySQLReverseWithIssueDispatch(format) {
		manifest := scyllaMySQLIssueDispatchManifest(scyllaMySQLReverseUsesNativeIssueCatalog(format))
		if IsScyllaMySQLReverseReportFormat(format) {
			manifest = append(manifest, mysqlMongoOriginalDeliveryManifest...)
		}
		if format == ScyllaMySQLReverseInsightFormat {
			manifest = append(manifest, scyllaMySQLReverseInsightManifest...)
		}
		return mysqlReverseRelationsFor(manifest)
	}
	return mysqlReverseRelations()
}

func scyllaMySQLIssueDispatchManifest(native bool) []reverseManifestRelation {
	manifest := append(slices.Clone(reverseManifestRelations), reverseIssueDispatchManifestRelation)
	if native {
		for index := range manifest {
			if manifest[index].name == scyllaMySQLReverseArtifactTable {
				// Scylla identifies each artifact within its original Run.
				manifest[index].order = `run_id COLLATE "C", id COLLATE "C"`
				break
			}
		}
	}
	return manifest
}

// BindScyllaMySQLReverseStageRows commits the selected SQL manifest to the
// exact frozen source and audited ScyllaDB snapshot.
func BindScyllaMySQLReverseStageRows(proof ScyllaMySQLReverseSourceProof, snapshotSHA256 string,
	rows []MySQLReverseStageRow,
) (string, map[string]int, []MySQLReverseStageRow, error) {
	if IsScyllaMySQLReverseReportFormat(proof.Format) || proof.Format != 0 && !scyllaMySQLReverseWithIssueDispatch(proof.Format) {
		return "", nil, nil, errors.New("unsupported ScyllaDB reverse source format")
	}
	sum, counts, ordered, err := bindMySQLReverseStageRows(scyllaMySQLReverseRelations(proof.Format), proof.DigestBinding(snapshotSHA256), rows)
	if err != nil {
		return "", nil, nil, err
	}
	if scyllaMySQLReverseWithIssueDispatch(proof.Format) && counts[reverseIssueDispatchManifestRelation.name] == 0 {
		return "", nil, nil, errors.New("ScyllaDB reverse Issue dispatch manifest has no attempts")
	}
	return sum, counts, ordered, nil
}

// BindScyllaMySQLReportReverseRows binds typed execution and original delivery
// together, including the approval evidence needed for independent SQL readback.
func BindScyllaMySQLReportReverseRows(proof ScyllaMySQLReverseSourceProof, snapshotSHA256, originalSQLSHA256, approvalSHA256 string,
	rows []MySQLReverseStageRow,
) (string, map[string]int, []MySQLReverseStageRow, error) {
	binding, err := proof.reportDigestBinding(snapshotSHA256, originalSQLSHA256, approvalSHA256)
	if err != nil {
		return "", nil, nil, err
	}
	digest, counts, ordered, err := bindMySQLReverseStageRows(scyllaMySQLReverseRelations(proof.Format), binding, rows)
	if err != nil {
		return "", nil, nil, err
	}
	if counts[reverseIssueDispatchManifestRelation.name] == 0 {
		return "", nil, nil, errors.New("ScyllaDB report reverse manifest has no original Issue dispatch attempts")
	}
	return digest, counts, ordered, nil
}

func (proof ScyllaMySQLReverseSourceProof) reportDigestBinding(snapshotSHA256, originalSQLSHA256, approvalSHA256 string) ([]string, error) {
	if !IsScyllaMySQLReverseReportFormat(proof.Format) || !migrationDigestPattern.MatchString(snapshotSHA256) ||
		!migrationDigestPattern.MatchString(originalSQLSHA256) || !migrationDigestPattern.MatchString(approvalSHA256) {
		return nil, errors.New("ScyllaDB report reverse requires the exact native snapshot, original SQL and report approval")
	}
	binding := proof.DigestBinding(snapshotSHA256)
	binding[0] = ScyllaMySQLReverseReportDigestFormat
	if proof.Format == ScyllaMySQLReverseInsightFormat {
		binding[0] = ScyllaMySQLReverseInsightDigestFormat
	}
	return append(binding, originalSQLSHA256, approvalSHA256, proof.NativeEvidenceSHA256), nil
}

func (proof ScyllaMySQLReverseSourceProof) receiptVersion() int {
	if scyllaMySQLReverseWithIssueDispatch(proof.Format) {
		return proof.Format
	}
	return 1
}

type ScyllaMySQLReverseCandidateIntent struct {
	Candidate MySQLReverseCandidate
	Source    ScyllaMySQLReverseSourceProof
}

func (intent ScyllaMySQLReverseCandidateIntent) validateReconciliation() error {
	if err := intent.Validate(); err != nil {
		return err
	}
	if intent.Source.Format == ScyllaMySQLReverseIssueDispatchFormat {
		return errors.New("ScyllaDB reverse Issue dispatch supports offline staging and verification only")
	}
	return nil
}

func (intent ScyllaMySQLReverseCandidateIntent) Validate() error {
	if err := intent.Source.validate(); err != nil {
		return err
	}
	return intent.Candidate.validate()
}

type ScyllaMySQLReverseCandidateReceipt struct {
	Kind                        string                        `json:"kind"`
	Version                     int                           `json:"version"`
	Source                      ScyllaMySQLReverseSourceProof `json:"source"`
	OriginalMySQLServerSHA256   string                        `json:"originalMySqlServerSha256"`
	CandidateIdentitySHA256     string                        `json:"candidateIdentitySha256"`
	SQLReleaseSHA256            string                        `json:"sqlReleaseSha256"`
	NativeIssueSQLReleaseSHA256 string                        `json:"nativeIssueSqlReleaseSha256,omitempty"`
	OriginalSQLSHA256           string                        `json:"originalSqlSha256,omitempty"`
	ReportApprovalSHA256        string                        `json:"reportApprovalSha256,omitempty"`
	NativeSnapshotSHA256        string                        `json:"nativeSnapshotSha256"`
	NativeRows                  int                           `json:"nativeRows"`
	MySQLRows                   map[string]int                `json:"mysqlRows"`
	RequiresReconciliation      bool                          `json:"requiresReconciliation"`
	CompletedAt                 time.Time                     `json:"completedAt"`
}

type ScyllaMySQLReverseCandidateInput struct {
	Proof                ScyllaMySQLReverseSourceProof
	OriginalServerUUID   string
	NativeSnapshotSHA256 string
	OriginalSQLSHA256    string
	ReportApprovalSHA256 string
	Rows                 []MySQLReverseStageRow
	Native               []ScyllaMySQLNativeRow
}

// The source invokes its consumer while the exact original MySQL lock is
// held. recheck verifies both sources again at the target commit boundary.
type ScyllaMySQLReverseCandidateSource func(context.Context,
	func(ScyllaMySQLReverseCandidateInput, func(context.Context) error) error) error

func StageScyllaMySQLReverseCandidate(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent,
	source ScyllaMySQLReverseCandidateSource,
) (ScyllaMySQLReverseCandidateReceipt, error) {
	receipt, err := processScyllaMySQLReverseCandidate(ctx, db, intent, source, true, nil)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func VerifyScyllaMySQLReverseCandidate(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent) (ScyllaMySQLReverseCandidateReceipt, error) {
	receipt, err := processScyllaMySQLReverseCandidate(ctx, db, intent, nil, false, nil)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func processScyllaMySQLReverseCandidate(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent,
	source ScyllaMySQLReverseCandidateSource, staging bool, inspect scyllaMySQLCandidateInspector,
) (ScyllaMySQLReverseCandidateReceipt, error) {
	var zero ScyllaMySQLReverseCandidateReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if db == nil {
		return zero, errors.New("ScyllaDB reverse stage requires a dedicated MySQL candidate connection")
	}
	conn, release, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	if err := checkScyllaMySQLCandidateFence(ctx, conn, intent, staging, false); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return zero, err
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
	if err := checkScyllaMySQLReverseCatalogForIntent(ctx, tx, intent); err != nil {
		return zero, err
	}
	receipt, found, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if found {
		if err := verifyScyllaMySQLCandidateContent(ctx, tx, intent, receipt); err != nil {
			return zero, err
		}
		if _, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, receipt, false); err != nil {
			return zero, err
		}
		if inspect != nil {
			if err := inspect(ctx, tx, receipt); err != nil {
				return zero, err
			}
		}
		if err := checkScyllaMySQLCandidateFence(ctx, tx, intent, staging, false); err != nil {
			return zero, err
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		return receipt, nil
	}
	if !staging {
		return zero, errors.New("ScyllaDB reverse MySQL candidate has no committed staging receipt")
	}
	if source == nil {
		return zero, errors.New("a new ScyllaDB reverse MySQL stage requires the exact sealed ScyllaDB and frozen original MySQL sources")
	}
	if _, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, receipt, false); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLCandidateRelations(ctx, tx, true, false, false, false, intent.Source.Format); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLCandidateFence(ctx, tx, intent, true, true); err != nil {
		return zero, err
	}
	committed := false
	err = source(ctx, func(input ScyllaMySQLReverseCandidateInput, recheck func(context.Context) error) error {
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
		if committed || recheck == nil {
			return errors.New("ScyllaDB reverse source must provide one typed batch and a final full fence recheck")
		}
		var err error
		receipt, err = writeScyllaMySQLCandidate(ctx, tx, intent, input)
		if err != nil {
			return err
		}
		if err := checkScyllaMySQLCandidateFence(ctx, tx, intent, true, true); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit ScyllaDB reverse MySQL candidate; retry the exact stage to reconcile: %v", sanitizeMySQLReverseCandidateError(err))
		}
		committed = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !committed {
		return zero, errors.New("ScyllaDB reverse source did not supply a complete typed stage")
	}
	return receipt, nil
}

func writeScyllaMySQLCandidate(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReverseCandidateIntent,
	input ScyllaMySQLReverseCandidateInput,
) (ScyllaMySQLReverseCandidateReceipt, error) {
	var zero ScyllaMySQLReverseCandidateReceipt
	if input.Proof != intent.Source || !mysqlReverseServerUUID.MatchString(input.OriginalServerUUID) ||
		!migrationDigestPattern.MatchString(input.NativeSnapshotSHA256) {
		return zero, errors.New("ScyllaDB reverse source differs from the exact stage intent")
	}
	if input.OriginalServerUUID == intent.Candidate.ServerUUID {
		return zero, errors.New("ScyllaDB reverse MySQL candidate must be a separate server from the frozen original")
	}
	typed, counts, ordered, err := input.bindRows()
	if err != nil {
		return zero, err
	}
	archive, err := HashScyllaMySQLNativeRows(input.Native)
	if err != nil {
		return zero, err
	}
	if typed != intent.Source.SourceSHA256 || archive != intent.Source.NativeEvidenceSHA256 {
		return zero, errors.New("ScyllaDB reverse candidate received history or native evidence outside the exact source manifest")
	}
	if err := checkScyllaMySQLTextWidths(ctx, tx, ordered); err != nil {
		return zero, err
	}
	relations := scyllaMySQLReverseRelations(input.Proof.Format)
	for _, row := range ordered {
		if err := insertMySQLReverseRow(ctx, tx, relations, row); err != nil {
			return zero, err
		}
	}
	if err := insertScyllaMySQLArchive(ctx, tx, input.Native); err != nil {
		return zero, err
	}
	receipt := ScyllaMySQLReverseCandidateReceipt{Kind: scyllaMySQLReverseStageKind, Version: input.Proof.receiptVersion(), Source: input.Proof,
		OriginalMySQLServerSHA256: mysqlReverseHash(input.OriginalServerUUID), CandidateIdentitySHA256: mysqlReverseCandidateIdentity(intent.Candidate),
		SQLReleaseSHA256: scyllaMySQLReverseReleaseSHA(), NativeSnapshotSHA256: input.NativeSnapshotSHA256, NativeRows: len(input.Native),
		MySQLRows: counts, RequiresReconciliation: true, CompletedAt: time.Now().UTC().Truncate(time.Microsecond)}
	if scyllaMySQLReverseUsesNativeIssueCatalog(input.Proof.Format) {
		receipt.NativeIssueSQLReleaseSHA256 = scyllaMySQLNativeIssueReleaseSHA()
	}
	receipt.OriginalSQLSHA256, receipt.ReportApprovalSHA256 = input.OriginalSQLSHA256, input.ReportApprovalSHA256
	packed, err := json.Marshal(receipt)
	if err != nil {
		return zero, err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+scyllaMySQLReverseJournal+" (slot, receipt) VALUES (1, CAST(? AS JSON))", string(packed)); err != nil {
		return zero, err
	}
	stored, found, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	encoded, err := json.Marshal(stored)
	if err != nil || !found || !bytes.Equal(encoded, packed) {
		return zero, errors.New("ScyllaDB reverse MySQL candidate did not preserve the exact staging receipt")
	}
	if err := verifyScyllaMySQLCandidateContent(ctx, tx, intent, stored); err != nil {
		return zero, err
	}
	return stored, nil
}

func (input ScyllaMySQLReverseCandidateInput) bindRows() (string, map[string]int, []MySQLReverseStageRow, error) {
	if IsScyllaMySQLReverseReportFormat(input.Proof.Format) {
		return BindScyllaMySQLReportReverseRows(input.Proof, input.NativeSnapshotSHA256, input.OriginalSQLSHA256, input.ReportApprovalSHA256, input.Rows)
	}
	if input.OriginalSQLSHA256 != "" || input.ReportApprovalSHA256 != "" {
		return "", nil, nil, errors.New("ScyllaDB legacy reverse candidate cannot carry report approval or original SQL evidence")
	}
	return BindScyllaMySQLReverseStageRows(input.Proof, input.NativeSnapshotSHA256, input.Rows)
}

func readScyllaMySQLCandidateReceipt(ctx context.Context, q mysqlReverseQueries) (ScyllaMySQLReverseCandidateReceipt, bool, error) {
	var receipt ScyllaMySQLReverseCandidateReceipt
	var raw json.RawMessage
	found, err := readMySQLReverseJournalReceipt(ctx, q, scyllaMySQLReverseJournal, &raw)
	if err != nil || !found {
		return receipt, found, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&receipt); err != nil {
		return receipt, false, errors.New("ScyllaDB reverse MySQL candidate has an invalid journal receipt")
	}
	return receipt, true, nil
}

func verifyScyllaMySQLCandidateContent(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReverseCandidateIntent,
	receipt ScyllaMySQLReverseCandidateReceipt,
) error {
	return verifyScyllaMySQLCandidateContentWithReturn(ctx, tx, intent, receipt, false)
}

func verifyScyllaMySQLCandidateContentWithReturn(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReverseCandidateIntent,
	receipt ScyllaMySQLReverseCandidateReceipt, allowReturn bool,
) error {
	return verifyScyllaCandidateInventoryMode(ctx, tx, intent, receipt, allowReturn)
}
func verifyScyllaCandidateInventoryMode(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReverseCandidateIntent, receipt ScyllaMySQLReverseCandidateReceipt, allowReturn bool, checkpointJournals ...string) error {
	if receipt.Kind != scyllaMySQLReverseStageKind || receipt.Version != intent.Source.receiptVersion() || receipt.Source != intent.Source ||
		receipt.SQLReleaseSHA256 != scyllaMySQLReverseReleaseSHA() || receipt.CandidateIdentitySHA256 != mysqlReverseCandidateIdentity(intent.Candidate) ||
		!receipt.RequiresReconciliation || receipt.CompletedAt.IsZero() || receipt.NativeRows <= 0 ||
		!migrationDigestPattern.MatchString(receipt.NativeSnapshotSHA256) || !migrationDigestPattern.MatchString(receipt.OriginalMySQLServerSHA256) ||
		receipt.OriginalMySQLServerSHA256 == mysqlReverseHash(intent.Candidate.ServerUUID) {
		return errors.New("ScyllaDB reverse candidate already has a different immutable stage intent or invalid receipt")
	}
	history, _, reconciled, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
	if err != nil {
		return err
	}
	if !scyllaMySQLCandidateNativeReleaseMatches(receipt) {
		return errors.New("ScyllaDB reverse candidate receipt differs from its audited native Issue SQL release")
	}
	if intent.Source.Format == ScyllaMySQLReverseIssueDispatchFormat && (reconciled || allowReturn) {
		return errors.New("ScyllaDB reverse Issue dispatch receipt only supports verified offline staging")
	}
	if intent.Source.Format == ScyllaMySQLReverseReportFormat && allowReturn {
		return errors.New("ScyllaDB report return authorization requires the staged Insight history in format 5")
	}
	if scyllaMySQLReverseWithIssueDispatch(intent.Source.Format) && receipt.MySQLRows[reverseIssueDispatchManifestRelation.name] == 0 {
		return errors.New("ScyllaDB reverse Issue dispatch receipt lacks its exact typed ledger")
	}
	if err := checkScyllaMySQLCandidateInventory(ctx, tx, false, reconciled, allowReturn, false, intent.Source.Format, history.Version == 2, checkpointJournals...); err != nil {
		return err
	}
	if reconciled {
		if err := verifyScyllaMySQLReconciliationHistory(ctx, tx, receipt, history); err != nil {
			return err
		}
	}
	binding, err := receipt.digestBinding()
	if err != nil {
		return err
	}
	sum, counts, err := digestMySQLReverseBoundRows(ctx, tx, scyllaMySQLReverseRelations(intent.Source.Format), binding)
	if err != nil {
		return err
	}
	hasCheckpoints := false
	archive, archived, err := visitScyllaMySQLArchive(ctx, tx, func(row ScyllaMySQLNativeRow) error {
		if row.Table == scyllaNativeCheckpointTable {
			hasCheckpoints = true
		}
		return nil
	})
	if err != nil {
		return err
	}
	if sum != intent.Source.SourceSHA256 || !maps.Equal(counts, receipt.MySQLRows) || archive != intent.Source.NativeEvidenceSHA256 || archived != receipt.NativeRows {
		return errors.New("ScyllaDB reverse MySQL candidate content differs from the exact typed history or native evidence")
	}
	if reconciled && hasCheckpoints != (history.Version == 2) {
		return errors.New("ScyllaDB reconciliation version differs from its sealed workspace archive")
	}
	if err := checkOptionalCheckpointRelease(ctx, tx, receipt, hasCheckpoints); err != nil {
		return err
	}
	return nil
}

func (receipt ScyllaMySQLReverseCandidateReceipt) digestBinding() ([]string, error) {
	if IsScyllaMySQLReverseReportFormat(receipt.Source.Format) {
		return receipt.Source.reportDigestBinding(receipt.NativeSnapshotSHA256, receipt.OriginalSQLSHA256, receipt.ReportApprovalSHA256)
	}
	if receipt.OriginalSQLSHA256 != "" || receipt.ReportApprovalSHA256 != "" {
		return nil, errors.New("ScyllaDB legacy reverse receipt cannot carry report approval or original SQL evidence")
	}
	return receipt.Source.DigestBinding(receipt.NativeSnapshotSHA256), nil
}

func scyllaMySQLCandidateNativeReleaseMatches(receipt ScyllaMySQLReverseCandidateReceipt) bool {
	if scyllaMySQLReverseUsesNativeIssueCatalog(receipt.Source.Format) {
		return receipt.NativeIssueSQLReleaseSHA256 == scyllaMySQLNativeIssueReleaseSHA()
	}
	return receipt.NativeIssueSQLReleaseSHA256 == ""
}
