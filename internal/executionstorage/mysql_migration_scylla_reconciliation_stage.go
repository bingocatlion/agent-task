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
	"strconv"
	"time"

	"agentflow/migrations"
)

const scyllaMySQLReconciliationJournal = "execution_scylladb_reverse_reconciliation"
const scyllaMySQLReconciliationKind = "scylladb-mysql-offline-reconciliation"

type ScyllaMySQLReconciliationReceipt struct {
	Kind                    string                        `json:"kind"`
	Version                 int                           `json:"version"`
	Source                  ScyllaMySQLReverseSourceProof `json:"source"`
	CandidateIdentitySHA256 string                        `json:"candidateIdentitySha256"`
	VerifiedStageSHA256     string                        `json:"verifiedStageSha256"`
	NativeSnapshotSHA256    string                        `json:"nativeSnapshotSha256"`
	HistoryCatalogSHA256    string                        `json:"historyCatalogSha256"`
	ReleaseSHA256           string                        `json:"releaseSha256"`
	PlanSHA256              string                        `json:"planSha256"`
	CheckpointVersion       int                           `json:"checkpointVersion,omitempty"`
	CheckpointReleaseSHA256 string                        `json:"checkpointReleaseSha256,omitempty"`
	RunnerHistorySHA256     string                        `json:"runnerHistorySha256"`
	Rows                    map[string]int                `json:"rows"`
	RetiredRunnerSessions   int                           `json:"retiredRunnerSessions"`
	CompletedAt             time.Time                     `json:"completedAt"`
}

type ScyllaMySQLReconciliationHistory struct {
	// ReadVerified executes in this reader's snapshot only after its rebuilt
	// receipt matches the immutable journal. It never runs for a writer.
	ReadVerified          func(receiptSHA256 string) error `json:"-"`
	Rows                  []MySQLReverseStageRow
	PlanSHA256            string
	RetiredRunnerSessions int
}

type ScyllaMySQLReconciliationProjector func(context.Context, *sql.Tx,
	ScyllaMySQLReverseCandidateReceipt, []ScyllaMySQLNativeRow) (ScyllaMySQLReconciliationHistory, error)

// ReconcileScyllaMySQLCandidate materializes proved Runner history with both
// sources held closed. A nil source performs independent readback only.
func ReconcileScyllaMySQLCandidate(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent, verifiedStage string,
	inspect ScyllaMySQLReconciliationProjector, staging bool, source ScyllaMySQLReverseCandidateSource,
) (ScyllaMySQLReconciliationReceipt, error) {
	receipt, err := reconcileScyllaMySQLCandidate(ctx, db, intent, verifiedStage, inspect, staging, source)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func reconcileScyllaMySQLCandidate(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent, verifiedStage string,
	inspect ScyllaMySQLReconciliationProjector, staging bool, source ScyllaMySQLReverseCandidateSource,
) (ScyllaMySQLReconciliationReceipt, error) {
	var zero ScyllaMySQLReconciliationReceipt
	if err := intent.validateReconciliation(); err != nil {
		return zero, err
	}
	if db == nil || !migrationDigestPattern.MatchString(verifiedStage) || inspect == nil {
		return zero, errors.New("ScyllaDB reconciliation requires the exact independently verified MySQL candidate stage receipt")
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer unlock()
	if err := checkScyllaMySQLCandidateStageFence(ctx, conn, intent.Candidate, staging, staging, true, intent.Source.Format); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return zero, err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: !staging})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	stage, err := checkScyllaMySQLRunnerHistoryStage(ctx, tx, intent, verifiedStage)
	if err != nil {
		return zero, err
	}
	catalog, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, stage, false)
	if err != nil {
		return zero, err
	}
	if catalog.Kind == "" {
		return zero, errors.New("ScyllaDB reconciliation requires its audited offline Runner history catalog")
	}
	stored, installed, found, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if !installed {
		return zero, errors.New("ScyllaDB reconciliation requires its separately installed candidate journal")
	}
	if !found && (!staging || source == nil) {
		return zero, errors.New("ScyllaDB reconciliation requires sealed sources for a new candidate transaction")
	}

	checkpoints := false
	native := make([]ScyllaMySQLNativeRow, 0, stage.NativeRows)
	digest, count, err := visitScyllaMySQLArchive(ctx, tx, func(row ScyllaMySQLNativeRow) error {
		if row.Table == scyllaNativeCheckpointTable {
			checkpoints = true
		}
		native = append(native, row)
		return nil
	})
	if err != nil {
		return zero, err
	}
	if digest != stage.Source.NativeEvidenceSHA256 || count != stage.NativeRows {
		return zero, errors.New("ScyllaDB reconciliation native archive differs from the verified stage")
	}
	projection, err := inspect(ctx, tx, stage, native)
	if err != nil {
		return zero, err
	}
	if !migrationDigestPattern.MatchString(projection.PlanSHA256) || projection.RetiredRunnerSessions < 0 {
		return zero, errors.New("ScyllaDB reconciliation requires an exact closed Runner history plan")
	}
	catalogSHA, err := mysqlReverseReceiptSHA256(catalog)
	if err != nil {
		return zero, err
	}
	receipt := ScyllaMySQLReconciliationReceipt{Kind: scyllaMySQLReconciliationKind, Version: 1,
		Source: stage.Source, CandidateIdentitySHA256: stage.CandidateIdentitySHA256, VerifiedStageSHA256: verifiedStage,
		NativeSnapshotSHA256: stage.NativeSnapshotSHA256, HistoryCatalogSHA256: catalogSHA,
		ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaReconciliationRelease), PlanSHA256: projection.PlanSHA256,
		RetiredRunnerSessions: projection.RetiredRunnerSessions}
	var ordered []MySQLReverseStageRow
	relations := scyllaMySQLRunnerHistoryRelations()
	if checkpoints {
		if err := checkCheckpointCatalog(ctx, tx, verifiedStage, false); err != nil {
			return zero, err
		}
		receipt.Version = 2
		receipt.CheckpointVersion = scyllaCheckpointVersion
		receipt.CheckpointReleaseSHA256 = checkpointRelease(verifiedStage).ReleaseSHA256
		relations = append(relations, scyllaCheckpointRelations...)
	}
	receipt.RunnerHistorySHA256, receipt.Rows, ordered, err = bindMySQLReverseStageRows(relations, receipt.binding(), projection.Rows)
	if err != nil {
		return zero, err
	}
	if receipt.RetiredRunnerSessions > receipt.Rows["runners"] {
		return zero, errors.New("ScyllaDB reconciliation has more retired sessions than dormant Runner identities")
	}
	if found {
		receipt.CompletedAt = stored.CompletedAt
		got, err := json.Marshal(stored)
		if err != nil {
			return zero, err
		}
		want, err := json.Marshal(receipt)
		if err != nil || !bytes.Equal(got, want) {
			return zero, errors.New("ScyllaDB reconciliation receipt differs from the archive-proved Runner history")
		}
		if err := checkScyllaMySQLCandidateStageFence(ctx, tx, intent.Candidate, staging, false, true, intent.Source.Format); err != nil {
			return zero, err
		}
		if !staging && projection.ReadVerified != nil {
			digest, err := mysqlReverseReceiptSHA256(receipt)
			if err != nil {
				return zero, err
			}
			if err := projection.ReadVerified(digest); err != nil {
				return zero, err
			}
			if err := checkScyllaMySQLCandidateStageFence(ctx, tx, intent.Candidate, false, false, true, intent.Source.Format); err != nil {
				return zero, err
			}
		}
		return receipt, tx.Commit()
	}
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return zero, err
	}
	if err := commitScyllaMySQLReconciliation(ctx, tx, intent, source, stage, relations, ordered, &receipt); err != nil {
		return zero, err
	}
	return receipt, nil
}

func commitScyllaMySQLReconciliation(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReverseCandidateIntent,
	source ScyllaMySQLReverseCandidateSource, stage ScyllaMySQLReverseCandidateReceipt, relations []mysqlReverseRelation,
	ordered []MySQLReverseStageRow, receipt *ScyllaMySQLReconciliationReceipt,
) error {
	committed := false
	err := source(ctx, func(input ScyllaMySQLReverseCandidateInput, recheck func(context.Context) error) error {
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
		if committed || recheck == nil || input.Proof != stage.Source || stage.NativeSnapshotSHA256 != input.NativeSnapshotSHA256 ||
			stage.OriginalSQLSHA256 != input.OriginalSQLSHA256 || stage.ReportApprovalSHA256 != input.ReportApprovalSHA256 ||
			stage.OriginalMySQLServerSHA256 != mysqlReverseHash(input.OriginalServerUUID) {
			return errors.New("ScyllaDB reconciliation could not pin the exact original MySQL and sealed ScyllaDB sources")
		}
		for _, row := range ordered {
			if err := insertMySQLReverseRow(ctx, tx, relations, row); err != nil {
				return err
			}
		}
		receipt.CompletedAt = time.Now().UTC().Truncate(time.Microsecond)
		raw, err := json.Marshal(*receipt)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+scyllaMySQLReconciliationJournal+" (slot,receipt) VALUES (1,CAST(? AS JSON))", string(raw)); err != nil {
			return err
		}
		stored, _, found, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
		if err != nil {
			return err
		}
		serialized, err := json.Marshal(stored)
		if err != nil || !found || !bytes.Equal(raw, serialized) {
			return errors.New("ScyllaDB reconciliation could not preserve its exact immutable receipt")
		}
		if err := verifyScyllaMySQLCandidateContent(ctx, tx, intent, stage); err != nil {
			return err
		}
		if err := checkScyllaMySQLCandidateStageFence(ctx, tx, intent.Candidate, true, true, true, intent.Source.Format); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit ScyllaDB reconciliation; replay the exact intent to reconcile the outcome: %v", sanitizeMySQLReverseCandidateError(err))
		}
		committed = true
		return nil
	})
	if err != nil {
		return err
	}
	if !committed {
		return errors.New("ScyllaDB reconciliation did not commit while both exact sources were pinned")
	}
	return nil
}

func readScyllaMySQLReconciliationReceipt(ctx context.Context, tx *sql.Tx) (ScyllaMySQLReconciliationReceipt, bool, bool, error) {
	var receipt ScyllaMySQLReconciliationReceipt
	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`, scyllaMySQLReconciliationJournal).Scan(&installed); err != nil || !installed {
		return receipt, installed, false, err
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReconciliationJournal); err != nil {
		return receipt, installed, false, err
	}
	var raw json.RawMessage
	found, err := readMySQLReverseJournalReceipt(ctx, tx, scyllaMySQLReconciliationJournal, &raw)
	if err != nil || !found {
		return receipt, installed, found, err
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&receipt); err != nil {
		return receipt, installed, false, errors.New("ScyllaDB reconciliation has an invalid journal receipt")
	}
	return receipt, installed, true, nil
}

func (receipt ScyllaMySQLReconciliationReceipt) binding() []string {
	binding := []string{scyllaMySQLReconciliationKind, receipt.CandidateIdentitySHA256, receipt.VerifiedStageSHA256,
		receipt.NativeSnapshotSHA256, receipt.Source.SourceSHA256, receipt.Source.NativeEvidenceSHA256, receipt.HistoryCatalogSHA256,
		receipt.ReleaseSHA256, receipt.PlanSHA256, strconv.Itoa(receipt.RetiredRunnerSessions)}
	if receipt.Version == 2 {
		binding = append(binding, "checkpoint-history-v2", strconv.Itoa(receipt.CheckpointVersion), receipt.CheckpointReleaseSHA256)
	}
	return binding
}

func verifyScyllaMySQLReconciliationHistory(ctx context.Context, tx *sql.Tx, stage ScyllaMySQLReverseCandidateReceipt,
	receipt ScyllaMySQLReconciliationReceipt,
) error {
	stageSHA, err := mysqlReverseReceiptSHA256(stage)
	if err != nil || receipt.Kind != scyllaMySQLReconciliationKind || (receipt.Version != 1 && receipt.Version != 2) || receipt.CompletedAt.IsZero() ||
		receipt.VerifiedStageSHA256 != stageSHA || receipt.CandidateIdentitySHA256 != stage.CandidateIdentitySHA256 ||
		receipt.Source != stage.Source || receipt.NativeSnapshotSHA256 != stage.NativeSnapshotSHA256 ||
		!migrationDigestPattern.MatchString(receipt.PlanSHA256) || !migrationDigestPattern.MatchString(receipt.RunnerHistorySHA256) ||
		receipt.RetiredRunnerSessions < 0 || receipt.RetiredRunnerSessions > receipt.Rows["runners"] ||
		receipt.ReleaseSHA256 != mysqlReverseHash(migrations.ExecutionMySQLScyllaReconciliationRelease) {
		return errors.New("ScyllaDB reconciliation receipt differs from the exact verified offline candidate stage")
	}
	catalog, err := readScyllaMySQLRunnerHistoryCatalog(ctx, tx, stage, false)
	if err != nil {
		return err
	}
	catalogSHA, err := mysqlReverseReceiptSHA256(catalog)
	if err != nil || catalog.Kind == "" || catalogSHA != receipt.HistoryCatalogSHA256 {
		return errors.New("ScyllaDB reconciliation receipt differs from the exact Runner history SQL release")
	}
	relations := scyllaMySQLRunnerHistoryRelations()
	if receipt.Version == 2 {
		if receipt.CheckpointVersion != scyllaCheckpointVersion || receipt.CheckpointReleaseSHA256 != checkpointRelease(stageSHA).ReleaseSHA256 ||
			receipt.Rows[ScyllaCheckpointHistory] <= receipt.Rows[ScyllaCheckpointCurrent] || receipt.Rows[ScyllaCheckpointChunks] < receipt.Rows[ScyllaCheckpointHistory] {
			return errors.New("ScyllaDB checkpoint history has incomplete attempt, chunk or release evidence")
		}
		if err := checkCheckpointCatalog(ctx, tx, stageSHA, false); err != nil {
			return err
		}
		relations = append(relations, scyllaCheckpointRelations...)
	} else if receipt.CheckpointVersion != 0 || receipt.CheckpointReleaseSHA256 != "" {
		return errors.New("unexpected checkpoint release in legacy ScyllaDB reconciliation")
	}
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return err
	}
	digest, counts, err := digestMySQLReverseBoundRows(ctx, tx, relations, receipt.binding())
	if err != nil {
		return err
	}
	if digest != receipt.RunnerHistorySHA256 || !maps.Equal(counts, receipt.Rows) {
		return errors.New("ScyllaDB reconciliation readback differs from the immutable Runner history receipt")
	}
	if receipt.Version == 2 {
		return verifyCheckpointReadback(ctx, tx, receipt.Rows)
	}
	return nil
}
