// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/domain"
	"agentflow/migrations"
)

const (
	recoveryGrantTable   = "execution_scylladb_recovery_grant"
	recoveryReceiptTable = "execution_scylladb_recovery_receipt"
)

var errRecovery = errors.New("SQL 061 requires an exact locked recovery operation, authenticated account and sealed sources")

// RecoveryTransaction is valid only during the authenticated source callback.
// The grant and result each have a single immutable slot, owned by different
// accounts. Losing a connection never releases the slot to another operation.
type RecoveryTransaction struct {
	tx      *sql.Tx
	binding string
	intent  ScyllaMySQLReturnIntent
	stage   ScyllaMySQLReverseCandidateReceipt
	scyllaRecoveryMode
	check                 func(context.Context) error
	checkDecisionJournals func(context.Context) error
	complete              bool
}

type scyllaRecoveryMode struct {
	issuer           bool
	readOnly         bool
	baseline         *ScyllaMySQLActivationBaselineIntent
	ordinary         *ScyllaMySQLOrdinaryReturnIntent
	firstWrite       *scyllaFirstWriteOperation
	runtimeAuthority *ScyllaMySQLRuntimeAuthorityIntent
}

func recoveryAccount(ctx context.Context, q mysqlReverseQueries, i ScyllaMySQLReturnIntent, issuer bool) error {
	c := i.Stage.Candidate
	account, other, table := i.RuntimeAccount, i.OperatorAccount, recoveryReceiptTable
	if issuer {
		account, other, table = i.OperatorAccount, i.RuntimeAccount, recoveryGrantTable
	}
	insert := false
	if err := checkScyllaMySQLCandidateScope(ctx, q, c, account, true, func(_, priv, obj string) bool {
		match := obj == quoteMySQLReverseName(c.Database)+"."+quoteMySQLReverseName(table) && (priv == "INSERT" || priv == "SELECT, INSERT")
		insert = insert || match
		return match
	}); err != nil {
		return err
	}
	if !insert {
		return errRecovery
	}
	for _, locked := range []string{other, c.WriterAccount, c.ReaderAccount} {
		if err := checkMySQLReverseRuntimeAccountLocked(ctx, q, locked); err != nil {
			return err
		}
	}
	return nil
}

type ScyllaRecoveryInspection func(*RecoveryTransaction, *sql.Tx, ScyllaMySQLReverseCandidateReceipt, []ScyllaMySQLNativeRow) error

func WithScyllaRecovery(ctx context.Context, db *sql.DB, i ScyllaMySQLReturnIntent, issuer bool, source ScyllaMySQLReturnSource, use ScyllaRecoveryInspection) error {
	return withScyllaRecovery(ctx, db, i, scyllaRecoveryMode{issuer: issuer}, source, use)
}

// InspectCommittedScyllaRecovery holds a global read lock on the persistently
// frozen candidate while checking both source fences and the committed result.
func InspectCommittedScyllaRecovery(ctx context.Context, db *sql.DB, i ScyllaMySQLReturnIntent, source ScyllaMySQLReturnSource, use ScyllaRecoveryInspection) error {
	return sanitizeMySQLReverseCandidateError(withScyllaRecovery(ctx, db, i, scyllaRecoveryMode{readOnly: true}, source, use))
}

func withScyllaRecovery(ctx context.Context, db *sql.DB, i ScyllaMySQLReturnIntent, mode scyllaRecoveryMode, source ScyllaMySQLReturnSource, use ScyllaRecoveryInspection) error {
	if db == nil || source == nil || use == nil || i.Validate() != nil {
		return errRecovery
	}
	conn, unlock, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return err
	}
	defer unlock()
	checkAccount := func(ctx context.Context, q mysqlReverseQueries) error {
		if mode.runtimeAuthority != nil {
			return checkScyllaMySQLRuntimeAuthorityAccounts(ctx, q, *mode.firstWrite, !mode.readOnly)
		}
		if mode.firstWrite != nil {
			return checkScyllaMySQLFirstWriteGrantAccounts(ctx, q, *mode.firstWrite, !mode.readOnly)
		}
		if mode.ordinary != nil {
			return checkScyllaMySQLOrdinaryReturnAccount(ctx, q, *mode.ordinary, !mode.readOnly)
		}
		if mode.baseline != nil {
			return checkScyllaMySQLBaselineAccount(ctx, q, *mode.baseline, !mode.readOnly)
		}
		if mode.readOnly {
			return checkScyllaMySQLFrozenReader(ctx, q, i)
		}
		return recoveryAccount(ctx, q, i, mode.issuer)
	}
	if err := checkAccount(ctx, conn); err != nil {
		return err
	}
	if mode.readOnly {
		if err := lockScyllaMySQLCandidateSnapshot(ctx, conn); err != nil {
			return err
		}
		defer releaseScyllaMySQLCandidateSnapshot(conn)
	}
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return err
	}
	isolation := sql.LevelRepeatableRead
	if mode.ordinary != nil && !mode.readOnly {
		// Recheck current grant tables immediately before committing the
		// decision, after the pinned source callback finishes its readback.
		isolation = sql.LevelReadCommitted
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: mode.readOnly})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, table := range []string{recoveryGrantTable, recoveryReceiptTable} {
		if err := checkMySQLReverseJournalTable(ctx, tx, table); err != nil {
			return err
		}
	}
	if mode.baseline != nil {
		if err := checkScyllaMySQLActivationCatalog(ctx, tx, scyllaMySQLActivationBaselineTable); err != nil {
			return err
		}
	}
	if mode.ordinary != nil {
		if err := checkScyllaMySQLActivationCatalog(ctx, tx, scyllaMySQLOrdinaryReturnTable); err != nil {
			return err
		}
	}
	if mode.firstWrite != nil {
		if err := checkScyllaMySQLActivationCatalog(ctx, tx, scyllaMySQLFirstWriteTable); err != nil {
			return err
		}
	}
	if mode.runtimeAuthority != nil {
		for _, journal := range []string{scyllaMySQLRuntimeAuthorityTable, scyllaMySQLRuntimeFirstDispatchTable} {
			if err := checkScyllaMySQLActivationCatalog(ctx, tx, journal); err != nil {
				return err
			}
		}
	}
	if err := checkScyllaMySQLReverseCatalogForIntent(ctx, tx, i.Stage); err != nil {
		return err
	}
	stage, ok, err := readScyllaMySQLCandidateReceipt(ctx, tx)
	if err != nil || !ok {
		return errRecovery
	}
	digest, err := mysqlReverseReceiptSHA256(stage)
	if err != nil || digest != i.VerifiedStageSHA256 {
		return errRecovery
	}
	checkpointJournals := []string{recoveryGrantTable, recoveryReceiptTable}
	if mode.readOnly || mode.baseline != nil {
		checkpointJournals = append(checkpointJournals, scyllaMySQLActivationBaselineTable)
	}
	if mode.readOnly || mode.ordinary != nil {
		checkpointJournals = append(checkpointJournals, scyllaMySQLOrdinaryReturnTable)
	}
	if mode.readOnly || mode.firstWrite != nil {
		checkpointJournals = append(checkpointJournals, scyllaMySQLFirstWriteTable)
	}
	if mode.runtimeAuthority != nil {
		checkpointJournals = append(checkpointJournals, scyllaMySQLRuntimeAuthorityTable, scyllaMySQLRuntimeFirstDispatchTable)
	}
	if err := verifyScyllaCandidateInventoryMode(ctx, tx, i.Stage, stage, false, checkpointJournals...); err != nil {
		return err
	}
	history, _, ok, err := readScyllaMySQLReconciliationReceipt(ctx, tx)
	if err != nil || !ok || history.Version != 2 {
		return errRecovery
	}
	digest, err = mysqlReverseReceiptSHA256(history)
	if err != nil || digest != i.VerifiedReconciliationSHA256 {
		return errRecovery
	}
	var native []ScyllaMySQLNativeRow
	hash, count, err := visitScyllaMySQLArchive(ctx, tx, func(row ScyllaMySQLNativeRow) error { native = append(native, row); return nil })
	if err != nil || hash != stage.Source.NativeEvidenceSHA256 || count != stage.NativeRows {
		return errRecovery
	}
	committed := false
	err = source(ctx, func(input ScyllaMySQLReverseCandidateInput, binding string, recheck func(context.Context) error) error {
		if committed || recheck == nil || !migrationDigestPattern.MatchString(binding) || input.Proof != stage.Source || input.NativeSnapshotSHA256 != stage.NativeSnapshotSHA256 || mysqlReverseHash(input.OriginalServerUUID) != stage.OriginalMySQLServerSHA256 {
			return errRecovery
		}
		t := &RecoveryTransaction{tx: tx, scyllaRecoveryMode: mode, binding: binding, intent: i, stage: stage}
		t.check = func(ctx context.Context) error {
			if err := recheck(ctx); err != nil {
				return err
			}
			return checkAccount(ctx, tx)
		}
		if err := t.check(ctx); err != nil {
			return err
		}
		if err := use(t, tx, stage, native); err != nil {
			return err
		}
		if !t.complete {
			return errRecovery
		}
		if mode.ordinary != nil && !mode.readOnly {
			if err := verifyScyllaCandidateInventoryMode(ctx, tx, i.Stage, stage, false, checkpointJournals...); err != nil {
				return err
			}
		}
		if t.checkDecisionJournals != nil {
			if err := t.checkDecisionJournals(ctx); err != nil {
				return err
			}
		}
		if err := t.check(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		committed = true
		return nil
	})
	if err != nil {
		return err
	}
	if !committed {
		return errRecovery
	}
	return nil
}

type RecoveryDecision struct {
	Grant                              domain.RunnerRecoveryGrant
	SourceBindingSHA256, ReleaseSHA256 string
}

func (t *RecoveryTransaction) Authorize(ctx context.Context, h domain.RunnerRecoveryHead, session string, until int64) (RecoveryDecision, error) {
	var zero, stored RecoveryDecision
	if !h.Valid() || h.ProjectID != t.intent.Stage.Source.ProjectID || h.StageSHA256 != t.intent.VerifiedStageSHA256 || h.HistorySHA256 != t.intent.VerifiedReconciliationSHA256 || !domain.ValidRunnerWorkspaceIdentity(session) || h.ResponsibleUserID != h.RunnerOwnerID {
		return zero, errRecovery
	}
	var eligible bool
	if err := t.tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM projects p JOIN users u ON u.id=?
 LEFT JOIN project_members m ON m.project_id=p.id AND m.user_id=u.id WHERE p.id=? AND
 (p.owner_user_id=u.id OR m.role IN ('member','maintainer','')))
 AND NOT EXISTS(SELECT 1 FROM runners WHERE status<>'offline' OR COALESCE(session_token_hash,'')<>'' OR session_expires_at IS NOT NULL)
 AND NOT EXISTS(SELECT 1 FROM runner_tasks WHERE status NOT IN ('success','failed','canceled') OR COALESCE(lease_owner,'')<>'' OR lease_until IS NOT NULL)`, h.RunnerOwnerID, h.ProjectID).Scan(&eligible); err != nil || !eligible {
		return zero, errRecovery
	}
	found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, recoveryGrantTable, &stored)
	if err != nil {
		return zero, err
	}
	release := mysqlReverseHash(migrations.ExecutionMySQLScyllaRecoveryRelease)
	g := domain.RunnerRecoveryGrant{Head: h, SessionSHA256: session, UntilMS: until}
	g.OperationSHA256 = mysqlReverseHash("mantis/sql061/v1/" + t.binding + "/" + release + "/" + g.Scope())
	want := RecoveryDecision{g, t.binding, release}
	if !found {
		now := time.Now()
		if !t.issuer || until <= now.UnixMilli() || until > now.Add(15*time.Minute).UnixMilli() {
			return zero, errRecovery
		}
		if err := t.insert(ctx, recoveryGrantTable, want); err != nil {
			return zero, err
		}
		found, err = readStrictMongoMySQLReverseReceipt(ctx, t.tx, recoveryGrantTable, &stored)
	}
	if err != nil || !found || stored != want {
		return zero, errRecovery
	}
	t.complete = t.issuer
	return stored, nil
}

func (t *RecoveryTransaction) insert(ctx context.Context, table string, value any) error {
	b, err := json.Marshal(value)
	if err != nil {
		return err
	}
	_, err = t.tx.ExecContext(ctx, "INSERT INTO "+quoteMySQLReverseName(table)+" (slot,receipt) VALUES (1,?)", b)
	return err
}

func (t *RecoveryTransaction) WithRunnerRecovery(ctx context.Context, g domain.RunnerRecoveryGrant, use func(context.Context) error) error {
	if t.issuer || t.readOnly || t.baseline != nil || t.complete || use == nil || time.Now().UnixMilli() >= g.UntilMS {
		return errRecovery
	}
	d, err := t.Authorize(ctx, g.Head, g.SessionSHA256, g.UntilMS)
	if err != nil || d.Grant != g {
		return errRecovery
	}
	var result domain.SignedRunnerRecovery
	if found, err := readMySQLReverseJournalReceipt(ctx, t.tx, recoveryReceiptTable, &result); err != nil || found {
		return errRecovery
	}
	if err := t.check(ctx); err != nil {
		return err
	}
	lease, cancel := context.WithDeadline(ctx, time.UnixMilli(g.UntilMS))
	defer cancel()
	return use(lease)
}

func (t *RecoveryTransaction) CheckPublication(ctx context.Context) error { return t.check(ctx) }

func (t *RecoveryTransaction) Record(ctx context.Context, g domain.RunnerRecoveryGrant, r domain.SignedRunnerRecovery) error {
	if t.issuer || t.readOnly || t.baseline != nil || !r.ValidFor(g) {
		return errRecovery
	}
	d, err := t.Authorize(ctx, g.Head, g.SessionSHA256, g.UntilMS)
	if err != nil || d.Grant != g {
		return errRecovery
	}
	var stored domain.SignedRunnerRecovery
	found, err := readMySQLReverseJournalReceipt(ctx, t.tx, recoveryReceiptTable, &stored)
	if err != nil {
		return err
	}
	if !found {
		if err := t.insert(ctx, recoveryReceiptTable, r); err != nil {
			return err
		}
		found, err = readMySQLReverseJournalReceipt(ctx, t.tx, recoveryReceiptTable, &stored)
	}
	if err != nil || !found || stored != r {
		return errRecovery
	}
	t.complete = true
	return nil
}

type ScyllaRecoveryVerificationReport struct {
	Kind                    string                      `json:"kind"`
	Version                 int                         `json:"version"`
	Binding                 ScyllaMySQLReturnBinding    `json:"binding"`
	Decision                RecoveryDecision            `json:"decision"`
	Receipt                 domain.SignedRunnerRecovery `json:"receipt"`
	RuntimeWriterAuthorized bool                        `json:"runtimeWriterAuthorized"`
}

func (t *RecoveryTransaction) verifyRecoveryReport(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaRecoveryVerificationReport, error) {
	decision, receipt, err := t.readCommitted(ctx, head, session)
	if err != nil {
		return ScyllaRecoveryVerificationReport{}, err
	}
	return ScyllaRecoveryVerificationReport{
		Kind: "scylladb-mysql-runner-recovery-verification", Version: 1,
		Binding: t.intent.Binding(), Decision: decision, Receipt: receipt,
	}, nil
}

// ReadVerificationReport preserves the SQL 061 verifier's canonical output,
// which SQL 062 binds verbatim including its trailing newline.
func (t *RecoveryTransaction) ReadVerificationReport(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaRecoveryVerificationReport, error) {
	if !t.readOnly || t.baseline != nil {
		return ScyllaRecoveryVerificationReport{}, errRecovery
	}
	report, err := t.verifyRecoveryReport(ctx, head, session)
	if err != nil {
		return ScyllaRecoveryVerificationReport{}, err
	}
	t.complete = true
	return report, nil
}

// readCommitted validates the exact independently reconstructed grant and its
// published signature. A past deadline does not invalidate a committed result.
func (t *RecoveryTransaction) readCommitted(ctx context.Context, h domain.RunnerRecoveryHead, session string) (RecoveryDecision, domain.SignedRunnerRecovery, error) {
	var stored RecoveryDecision
	var result domain.SignedRunnerRecovery
	if (!t.readOnly && t.baseline == nil) || t.complete {
		return stored, result, errRecovery
	}
	found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, recoveryGrantTable, &stored)
	if err != nil || !found || stored.Grant.UntilMS <= 0 {
		return RecoveryDecision{}, result, errRecovery
	}
	decision, err := t.Authorize(ctx, h, session, stored.Grant.UntilMS)
	if err != nil || decision != stored {
		return RecoveryDecision{}, result, errRecovery
	}
	found, err = readStrictMongoMySQLReverseReceipt(ctx, t.tx, recoveryReceiptTable, &result)
	if err != nil || !found || !result.ValidFor(decision.Grant) {
		return RecoveryDecision{}, domain.SignedRunnerRecovery{}, errRecovery
	}
	return decision, result, nil
}
