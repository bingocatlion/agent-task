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
	"time"

	"agentflow/migrations"
)

const scyllaMySQLReturnJournal = "execution_scylladb_reverse_handoff"
const scyllaMySQLReturnKind = "scylladb-mysql-reverse-handoff"
const scyllaMySQLReturnScope = "isolated-settled-project-worker"

type ScyllaMySQLReturnIntent struct {
	Stage                        ScyllaMySQLReverseCandidateIntent
	VerifiedStageSHA256          string
	VerifiedReconciliationSHA256 string
	OperatorAccount              string
	RuntimeAccount               string
	ScyllaAuditor                string
}

func (intent ScyllaMySQLReturnIntent) Validate() error {
	if err := intent.Stage.validateReconciliation(); err != nil {
		return err
	}
	if intent.Stage.Source.Format == ScyllaMySQLReverseReportFormat {
		return errors.New("ScyllaDB report return authorization requires the staged Insight history in format 5")
	}
	candidate := intent.Stage.Candidate
	seen := make(map[string]bool)
	for _, account := range []string{candidate.WriterAccount, candidate.ReaderAccount, intent.OperatorAccount, intent.RuntimeAccount} {
		if !mysqlReverseCandidateAccount(account) || seen[account] {
			return errors.New("ScyllaDB reverse handoff requires distinct exact MySQL staging, verification, operator and runtime accounts")
		}
		seen[account] = true
	}
	if intent.ScyllaAuditor == "" || !migrationDigestPattern.MatchString(intent.VerifiedStageSHA256) ||
		!migrationDigestPattern.MatchString(intent.VerifiedReconciliationSHA256) {
		return errors.New("ScyllaDB reverse handoff requires the exact source auditor and independently verified stage and reconciliation receipts")
	}
	return nil
}

// ScyllaMySQLReturnBinding is committed on the sealed Scylla source before a
// MySQL terminal decision is allowed. It names exactly one destination and
// the two independently verified candidate receipts.
type ScyllaMySQLReturnBinding struct {
	Source                       ScyllaMySQLReverseSourceProof `json:"source"`
	CandidateServerUUID          string                        `json:"candidateServerUuid"`
	CandidateDatabase            string                        `json:"candidateDatabase"`
	CandidateIdentitySHA256      string                        `json:"candidateIdentitySha256"`
	VerifiedStageSHA256          string                        `json:"verifiedStageSha256"`
	VerifiedReconciliationSHA256 string                        `json:"verifiedReconciliationSha256"`
	StageWriterAccount           string                        `json:"stageWriterAccount"`
	StageReaderAccount           string                        `json:"stageReaderAccount"`
	OperatorAccount              string                        `json:"operatorAccount"`
	RuntimeAccount               string                        `json:"runtimeAccount"`
	ScyllaAuditor                string                        `json:"scyllaAuditor"`
}

func (intent ScyllaMySQLReturnIntent) Binding() ScyllaMySQLReturnBinding {
	target := intent.Stage.Candidate
	return ScyllaMySQLReturnBinding{
		Source: intent.Stage.Source, CandidateServerUUID: target.ServerUUID, CandidateDatabase: target.Database,
		CandidateIdentitySHA256: mysqlReverseCandidateIdentity(target), VerifiedStageSHA256: intent.VerifiedStageSHA256,
		VerifiedReconciliationSHA256: intent.VerifiedReconciliationSHA256, StageWriterAccount: target.WriterAccount,
		StageReaderAccount: target.ReaderAccount, OperatorAccount: intent.OperatorAccount, RuntimeAccount: intent.RuntimeAccount,
		ScyllaAuditor: intent.ScyllaAuditor,
	}
}

type ScyllaMySQLReturnReceipt struct {
	Kind                      string                   `json:"kind"`
	Version                   int                      `json:"version"`
	Scope                     string                   `json:"scope"`
	State                     string                   `json:"state"`
	Binding                   ScyllaMySQLReturnBinding `json:"binding"`
	SourceBindingSHA256       string                   `json:"sourceBindingSha256"`
	OriginalMySQLServerSHA256 string                   `json:"originalMySqlServerSha256"`
	NativeSnapshotSHA256      string                   `json:"nativeSnapshotSha256"`
	ReleaseSHA256             string                   `json:"releaseSha256"`
	DecidedAt                 time.Time                `json:"decidedAt"`
	RuntimeWriterAuthorized   bool                     `json:"runtimeWriterAuthorized"`
}

// ScyllaMySQLReturnSource invokes the consumer with an independently read
// durable source binding and a final recheck while original MySQL is pinned.
type ScyllaMySQLReturnSource func(context.Context,
	func(ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error,
) error

func DecideScyllaMySQLReturn(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent,
	authorize bool, source ScyllaMySQLReturnSource,
) (ScyllaMySQLReturnReceipt, error) {
	state := "aborted"
	if authorize {
		state = "authorized"
	}
	receipt, err := processScyllaMySQLReturn(ctx, db, intent, state, source)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func VerifyScyllaMySQLReturn(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent) (ScyllaMySQLReturnReceipt, error) {
	receipt, err := processScyllaMySQLReturn(ctx, db, intent, "", nil)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func processScyllaMySQLReturn(ctx context.Context, db *sql.DB, intent ScyllaMySQLReturnIntent, state string,
	source ScyllaMySQLReturnSource,
) (ScyllaMySQLReturnReceipt, error) {
	var zero ScyllaMySQLReturnReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	if db == nil {
		return zero, errors.New("ScyllaDB reverse handoff requires the isolated MySQL candidate")
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer unlock()
	if err := checkScyllaMySQLReturnAccount(ctx, conn, intent, state != ""); err != nil {
		return zero, err
	}
	if err := checkLegacyScyllaMySQLReturnMarker(ctx, conn); err != nil {
		return zero, err
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return zero, err
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: state == ""})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaMySQLReturnJournal); err != nil {
		return zero, err
	}
	decision, exists, err := readScyllaMySQLReturnReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if exists && (!validScyllaMySQLReturnReceipt(decision) || decision.Binding != intent.Binding() ||
		state != "" && state != decision.State) {
		return zero, errors.New("ScyllaDB reverse MySQL target already has a different immutable handoff decision")
	}
	if exists && state != "" {
		// Replays stay source-free. They do not grant a new authorization.
		if err := checkScyllaMySQLReturnAccount(ctx, tx, intent, true); err != nil {
			return zero, err
		}
		return decision, tx.Commit()
	}
	stage, err := verifyScyllaMySQLReturnTarget(ctx, tx, intent, true)
	if err != nil {
		return zero, err
	}
	if exists {
		if decision.OriginalMySQLServerSHA256 != stage.OriginalMySQLServerSHA256 || decision.NativeSnapshotSHA256 != stage.NativeSnapshotSHA256 {
			return zero, errors.New("ScyllaDB reverse handoff decision differs from the verified original sources")
		}
		return decision, tx.Commit()
	}
	if state == "" || source == nil {
		return zero, errors.New("ScyllaDB reverse handoff requires a terminal decision or both demonstrably closed sources")
	}
	committed := false
	err = source(ctx, func(input ScyllaMySQLReverseCandidateInput, bindingSHA string, recheck func(context.Context) error) error {
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
		if committed || recheck == nil || !migrationDigestPattern.MatchString(bindingSHA) ||
			input.Proof != stage.Source || input.NativeSnapshotSHA256 != stage.NativeSnapshotSHA256 ||
			input.OriginalSQLSHA256 != stage.OriginalSQLSHA256 || input.ReportApprovalSHA256 != stage.ReportApprovalSHA256 ||
			mysqlReverseHash(input.OriginalServerUUID) != stage.OriginalMySQLServerSHA256 {
			return errors.New("ScyllaDB reverse handoff requires the exact pinned original MySQL, sealed source snapshot and bound destination")
		}
		decision = ScyllaMySQLReturnReceipt{
			Kind: scyllaMySQLReturnKind, Version: 1, Scope: scyllaMySQLReturnScope, State: state, Binding: intent.Binding(),
			SourceBindingSHA256: bindingSHA, OriginalMySQLServerSHA256: stage.OriginalMySQLServerSHA256,
			NativeSnapshotSHA256: stage.NativeSnapshotSHA256, ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaReturnRelease),
			DecidedAt: time.Now().UTC().Truncate(time.Microsecond), RuntimeWriterAuthorized: state == "authorized",
		}
		if err := insertScyllaMySQLReturnReceipt(ctx, tx, decision); err != nil {
			return err
		}
		if _, err := verifyScyllaMySQLReturnTarget(ctx, tx, intent, true); err != nil {
			return err
		}
		history, _, found, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
		if err != nil || !found || !scyllaMySQLReturnMatchesHistory(decision, stage, history) {
			return errors.New("ScyllaDB reverse handoff decision does not match its verified offline history")
		}
		if err := checkScyllaMySQLReturnAccount(ctx, tx, intent, true); err != nil {
			return err
		}
		if err := checkLegacyScyllaMySQLReturnMarker(ctx, tx); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit ScyllaDB reverse handoff; replay the exact decision to reconcile: %v", sanitizeMySQLReverseCandidateError(err))
		}
		committed = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !committed {
		return zero, errors.New("ScyllaDB reverse handoff did not complete while both sources were closed")
	}
	return decision, nil
}

func verifyScyllaMySQLReturnTarget(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReturnIntent,
	allowDecision bool,
) (ScyllaMySQLReverseCandidateReceipt, error) {
	var zero ScyllaMySQLReverseCandidateReceipt
	if err := checkScyllaMySQLReverseCatalogForIntent(ctx, tx, intent.Stage); err != nil {
		return zero, err
	}
	stage, found, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	stageSHA, err := mysqlReverseReceiptSHA256(stage)
	if err != nil || !found || stageSHA != intent.VerifiedStageSHA256 {
		return zero, errors.New("ScyllaDB reverse handoff differs from the independently verified stage receipt")
	}
	if err := verifyScyllaMySQLCandidateContentWithReturn(ctx, tx, intent.Stage, stage, allowDecision); err != nil {
		return zero, err
	}
	reconciliation, _, found, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	reconciliationSHA, err := mysqlReverseReceiptSHA256(reconciliation)
	if err != nil || !found || reconciliationSHA != intent.VerifiedReconciliationSHA256 {
		return zero, errors.New("ScyllaDB reverse handoff differs from the independently verified reconciliation receipt")
	}
	if reconciliation.Version != 1 || reconciliation.CheckpointVersion != 0 || reconciliation.CheckpointReleaseSHA256 != "" {
		return zero, errors.New("ScyllaDB checkpoint history remains offline until workspace restore is supported")
	}
	if stage.CompletedAt.After(reconciliation.CompletedAt) {
		return zero, errors.New("ScyllaDB reverse handoff reconciliation predates its exact stage")
	}
	// Full candidate readback already verifies the source, catalog, archive
	// and reconstructed rows. Confirm the completed history uses only the
	// dedicated Runner relations and owns no worker session or pending work.
	for _, table := range []string{"runners", "runner_tasks", "runner_task_events"} {
		if _, ok := reconciliation.Rows[table]; !ok {
			return zero, errors.New("ScyllaDB reverse handoff requires complete reconciled Runner relations")
		}
	}
	var open bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM runners WHERE status <> 'offline' OR
		COALESCE(session_token_hash,'') <> '' OR session_expires_at IS NOT NULL)
		OR EXISTS (SELECT 1 FROM runner_tasks WHERE status NOT IN ('success','failed','canceled') OR
		COALESCE(lease_owner,'') <> '' OR lease_until IS NOT NULL)`).Scan(&open); err != nil || open {
		return zero, errors.New("ScyllaDB reverse handoff found active Runner or task authority in the candidate")
	}
	return stage, nil
}

func readScyllaMySQLReturnReceipt(ctx context.Context, conn mysqlReverseQueries) (ScyllaMySQLReturnReceipt, bool, error) {
	var receipt ScyllaMySQLReturnReceipt
	found, err := readStrictMongoMySQLReverseReceipt(ctx, conn, scyllaMySQLReturnJournal, &receipt)
	return receipt, found, err
}

func insertScyllaMySQLReturnReceipt(ctx context.Context, tx *sql.Tx, receipt ScyllaMySQLReturnReceipt) error {
	raw, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO "+scyllaMySQLReturnJournal+" (slot,receipt) VALUES (1,CAST(? AS JSON))", string(raw)); err != nil {
		return err
	}
	stored, found, err := readScyllaMySQLReturnReceipt(ctx, tx)
	if err != nil {
		return err
	}
	readback, err := json.Marshal(stored)
	if err != nil || !found || !bytes.Equal(raw, readback) {
		return errors.New("ScyllaDB reverse MySQL candidate did not preserve its exact handoff receipt")
	}
	return nil
}

func validScyllaMySQLReturnReceipt(receipt ScyllaMySQLReturnReceipt) bool {
	binding := receipt.Binding
	intent := ScyllaMySQLReturnIntent{Stage: ScyllaMySQLReverseCandidateIntent{Source: binding.Source,
		Candidate: MySQLReverseCandidate{ServerUUID: binding.CandidateServerUUID, Database: binding.CandidateDatabase,
			WriterAccount: binding.StageWriterAccount, ReaderAccount: binding.StageReaderAccount}},
		VerifiedStageSHA256: binding.VerifiedStageSHA256, VerifiedReconciliationSHA256: binding.VerifiedReconciliationSHA256,
		OperatorAccount: binding.OperatorAccount, RuntimeAccount: binding.RuntimeAccount, ScyllaAuditor: binding.ScyllaAuditor}
	return receipt.Kind == scyllaMySQLReturnKind && receipt.Version == 1 && receipt.Scope == scyllaMySQLReturnScope &&
		receipt.ReleaseSHA256 == mysqlReverseHash(migrations.ExecutionMySQLScyllaReturnRelease) &&
		!receipt.DecidedAt.IsZero() && (receipt.State == "authorized" && receipt.RuntimeWriterAuthorized ||
		receipt.State == "aborted" && !receipt.RuntimeWriterAuthorized) &&
		intent.Validate() == nil && intent.Binding() == binding && migrationDigestPattern.MatchString(receipt.SourceBindingSHA256) &&
		migrationDigestPattern.MatchString(receipt.OriginalMySQLServerSHA256) && migrationDigestPattern.MatchString(receipt.NativeSnapshotSHA256)
}

func scyllaMySQLReturnMatchesHistory(receipt ScyllaMySQLReturnReceipt, stage ScyllaMySQLReverseCandidateReceipt,
	history ScyllaMySQLReconciliationReceipt,
) bool {
	binding := receipt.Binding
	if binding.Source.Format != 0 && binding.Source.Format != ScyllaMySQLReverseNativeIssueFormat && binding.Source.Format != ScyllaMySQLReverseInsightFormat {
		return false
	}
	stageSHA, err := mysqlReverseReceiptSHA256(stage)
	historySHA, historyErr := mysqlReverseReceiptSHA256(history)
	return err == nil && historyErr == nil && stage.Kind == scyllaMySQLReverseStageKind && stage.Version == binding.Source.receiptVersion() &&
		history.Kind == scyllaMySQLReconciliationKind && history.Version == 1 && history.CheckpointVersion == 0 && history.CheckpointReleaseSHA256 == "" && stage.RequiresReconciliation &&
		stage.SQLReleaseSHA256 == scyllaMySQLReverseReleaseSHA() && scyllaMySQLCandidateNativeReleaseMatches(stage) &&
		history.ReleaseSHA256 == mysqlReverseHash(migrations.ExecutionMySQLScyllaReconciliationRelease) &&
		binding.VerifiedStageSHA256 == stageSHA && binding.VerifiedReconciliationSHA256 == historySHA &&
		stage.CandidateIdentitySHA256 == binding.CandidateIdentitySHA256 && history.CandidateIdentitySHA256 == binding.CandidateIdentitySHA256 &&
		stage.Source == binding.Source && history.Source == binding.Source &&
		receipt.OriginalMySQLServerSHA256 == stage.OriginalMySQLServerSHA256 &&
		receipt.NativeSnapshotSHA256 == stage.NativeSnapshotSHA256 && receipt.NativeSnapshotSHA256 == history.NativeSnapshotSHA256 &&
		history.VerifiedStageSHA256 == stageSHA && maps.Equal(history.Rows, map[string]int{
		"runners": history.Rows["runners"], "runner_tasks": history.Rows["runner_tasks"], "runner_task_events": history.Rows["runner_task_events"],
	}) && !receipt.DecidedAt.Before(history.CompletedAt)
}
