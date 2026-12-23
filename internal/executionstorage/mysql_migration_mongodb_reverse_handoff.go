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
)

const (
	mongoMySQLReverseHandoffJournal = "execution_mongodb_reverse_handoff"
	mongoMySQLReverseHandoffKind    = "mongodb-mysql-reverse-handoff"
)

type MongoMySQLReverseHandoffIntent struct {
	Stage                      MongoMySQLReverseCandidateIntent
	OperatorAccount            string
	RuntimeAccount             string
	VerifiedStageSHA256        string
	NativeFamilyReadbackSHA256 string
}

func (intent MongoMySQLReverseHandoffIntent) Validate() error {
	if err := intent.Stage.Validate(); err != nil {
		return err
	}
	if intent.Stage.Source.Format == MongoMySQLReverseNativeFamilyFormat {
		if !migrationDigestPattern.MatchString(intent.NativeFamilyReadbackSHA256) {
			return errors.New("MongoDB fenced native family return has no MySQL runtime write authority without an exact ordinary SQL readback SHA-256")
		}
	} else if intent.NativeFamilyReadbackSHA256 != "" {
		return errors.New("MongoDB reverse handoff accepts a native-family readback only for a v6 stage")
	}
	candidate := intent.Stage.Candidate
	accounts := []string{candidate.WriterAccount, candidate.ReaderAccount, intent.OperatorAccount, intent.RuntimeAccount}
	seen := make(map[string]bool, len(accounts))
	for _, account := range accounts {
		if !mysqlReverseCandidateAccount(account) || seen[account] {
			return errors.New("MongoDB reverse MySQL handoff requires distinct exact stage, verifier, operator and runtime accounts")
		}
		seen[account] = true
	}
	if !migrationDigestPattern.MatchString(intent.VerifiedStageSHA256) {
		return errors.New("MongoDB reverse MySQL handoff requires the independently verified staging receipt SHA-256")
	}
	return nil
}

type MongoMySQLReverseHandoffReceipt struct {
	Kind                       string                       `json:"kind"`
	Version                    int                          `json:"version"`
	State                      string                       `json:"state"`
	Scope                      string                       `json:"scope"`
	Source                     MongoMySQLReverseSourceProof `json:"source"`
	MongoSnapshotSHA256        string                       `json:"mongoSnapshotSha256"`
	OriginalMySQLServerSHA256  string                       `json:"originalMySqlServerSha256"`
	CandidateIdentitySHA256    string                       `json:"candidateIdentitySha256"`
	VerifiedStageSHA256        string                       `json:"verifiedStageSha256"`
	NativeFamilyReadbackSHA256 string                       `json:"nativeFamilyReadbackSha256,omitempty"`
	StageWriterAccount         string                       `json:"stageWriterAccount"`
	StageReaderAccount         string                       `json:"stageReaderAccount"`
	OperatorAccount            string                       `json:"operatorAccount"`
	RuntimeAccount             string                       `json:"runtimeAccount"`
	DecidedAt                  time.Time                    `json:"decidedAt"`
	RuntimeWriterAuthorized    bool                         `json:"runtimeWriterAuthorized"`
}

const (
	mongoMySQLReverseHandoffScope      = "isolated-settled-project-worker"
	mongoMySQLNativeFamilyHandoffScope = "isolated-native-family-project-worker"
)

type MongoMySQLNativeFamilyHandoffReadback func(context.Context, *sql.Tx, MongoMySQLReverseCandidateReceipt) (string, error)

// DecideMongoMySQLReverseHandoff commits one terminal decision while the old
// databases are still fenced. It never modifies any account, MongoDB block or
// MySQL maintenance setting. Aborting leaves all writers disabled.
func DecideMongoMySQLReverseHandoff(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseHandoffIntent,
	authorize bool, source MongoMySQLReverseCandidateSource,
) (MongoMySQLReverseHandoffReceipt, error) {
	state := "aborted"
	if authorize {
		state = "authorized"
	}
	receipt, err := processMongoMySQLReverseHandoff(ctx, candidate, intent, state, source, nil)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

// VerifyMongoMySQLReverseHandoff reads the exact terminal decision and its
// still-offline MySQL staging data using the independent candidate reader.
func VerifyMongoMySQLReverseHandoff(ctx context.Context, candidate *sql.DB,
	intent MongoMySQLReverseHandoffIntent,
) (MongoMySQLReverseHandoffReceipt, error) {
	receipt, err := processMongoMySQLReverseHandoff(ctx, candidate, intent, "", nil, nil)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

// DecideMongoMySQLNativeFamilyHandoff records the exact v6 handoff while all
// runtime accounts outside the operation remain locked. Starting an execution
// process requires separate runtime authorization and grant checks.
func DecideMongoMySQLNativeFamilyHandoff(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseHandoffIntent,
	authorize bool, source MongoMySQLReverseCandidateSource, readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLReverseHandoffReceipt, error) {
	if readback == nil {
		return MongoMySQLReverseHandoffReceipt{}, errors.New("MongoDB v6 handoff requires its dedicated ordinary SQL readback verifier")
	}
	state := "aborted"
	if authorize {
		state = "authorized"
	}
	receipt, err := processMongoMySQLReverseHandoff(ctx, candidate, intent, state, source, readback)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func VerifyMongoMySQLNativeFamilyHandoff(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseHandoffIntent,
	readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLReverseHandoffReceipt, error) {
	if readback == nil {
		return MongoMySQLReverseHandoffReceipt{}, errors.New("MongoDB v6 handoff requires its dedicated ordinary SQL readback verifier")
	}
	receipt, err := processMongoMySQLReverseHandoff(ctx, candidate, intent, "", nil, readback)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func processMongoMySQLReverseHandoff(ctx context.Context, candidate *sql.DB, intent MongoMySQLReverseHandoffIntent,
	state string, source MongoMySQLReverseCandidateSource, readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLReverseHandoffReceipt, error) {
	var zero MongoMySQLReverseHandoffReceipt
	if err := intent.Validate(); err != nil {
		return zero, err
	}
	nativeFamily := intent.Stage.Source.Format == MongoMySQLReverseNativeFamilyFormat
	if nativeFamily != (readback != nil) {
		return zero, errors.New("MongoDB v6 handoff requires its dedicated ordinary SQL readback verifier")
	}
	if candidate == nil {
		return zero, errors.New("MongoDB reverse handoff requires its isolated MySQL candidate connection")
	}
	conn, release, err := lockMySQL(ctx, candidate, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	if err := checkMongoMySQLHandoffAccount(ctx, conn, intent, state != ""); err != nil {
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
		return zero, errors.New("MongoDB reverse handoff requires the complete initialized MySQL release catalog")
	}
	readOnly := state == ""
	isolation := sql.LevelReadCommitted
	if readOnly {
		isolation = sql.LevelRepeatableRead
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: isolation, ReadOnly: readOnly})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseJournalTable(ctx, tx, mongoMySQLReverseHandoffJournal); err != nil {
		return zero, err
	}
	decision, found, err := readMongoMySQLReverseHandoffReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if found {
		if err := checkMongoMySQLHandoffReplay(intent, decision, state); err != nil {
			return zero, err
		}
		var staged MongoMySQLReverseCandidateReceipt
		if readOnly {
			staged, err = verifyMongoMySQLHandoffStage(ctx, tx, intent, readback)
			if err != nil {
				return zero, err
			}
		} else {
			var stageFound bool
			staged, stageFound, err = readMongoMySQLReverseCandidateReceipt(ctx, tx)
			if err != nil {
				return zero, err
			}
			if !stageFound {
				return zero, errors.New("MongoDB reverse handoff requires a committed MySQL candidate stage")
			}
		}
		if !mongoMySQLDecisionMatchesStage(decision, staged) {
			return zero, errors.New("MongoDB reverse MySQL handoff differs from the exact candidate stage")
		}
		if !readOnly && staged.Source.Format == MongoMySQLReverseNativeIssueFormat {
			nativeCatalog, err := inspectMongoMySQLReturnIssueCatalog(ctx, tx)
			if err != nil {
				return zero, err
			}
			if err := matchMongoMySQLReturnIssueCatalog(nativeCatalog, staged.Source.Format); err != nil {
				return zero, err
			}
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		return decision, nil
	}
	if readOnly || source == nil {
		return zero, errors.New("MongoDB reverse MySQL handoff requires a committed decision or both fenced source connections")
	}
	staged, err := verifyMongoMySQLHandoffStage(ctx, tx, intent, readback)
	if err != nil {
		return zero, err
	}
	committed := false
	err = source(ctx, func(input MongoMySQLReverseCandidateInput, recheck func(context.Context) error) error {
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()
		if committed || recheck == nil {
			return errors.New("MongoDB reverse handoff requires one source proof with a final fence recheck")
		}
		if input.Proof != staged.Source || mysqlReverseHash(input.OriginalServerUUID) != staged.OriginalMySQLServerSHA256 ||
			input.MongoSnapshotSHA256 != staged.MongoSnapshotSHA256 || !maps.Equal(input.Counts, staged.Counts) {
			return errors.New("MongoDB reverse handoff source no longer matches the verified MySQL stage")
		}
		candidate := intent.Stage.Candidate
		decision = MongoMySQLReverseHandoffReceipt{Kind: mongoMySQLReverseHandoffKind, Version: staged.Version, State: state,
			Scope: mongoMySQLReverseHandoffScope, Source: staged.Source, MongoSnapshotSHA256: staged.MongoSnapshotSHA256,
			OriginalMySQLServerSHA256: staged.OriginalMySQLServerSHA256, CandidateIdentitySHA256: staged.CandidateIdentitySHA256,
			VerifiedStageSHA256: intent.VerifiedStageSHA256, StageWriterAccount: candidate.WriterAccount, StageReaderAccount: candidate.ReaderAccount,
			OperatorAccount: intent.OperatorAccount, RuntimeAccount: intent.RuntimeAccount, RuntimeWriterAuthorized: state == "authorized",
			DecidedAt: time.Now().UTC().Truncate(time.Microsecond)}
		if nativeFamily {
			decision.Scope = mongoMySQLNativeFamilyHandoffScope
			decision.NativeFamilyReadbackSHA256 = intent.NativeFamilyReadbackSHA256
		}
		if err := insertMongoMySQLHandoffDecision(ctx, tx, decision); err != nil {
			return err
		}
		if _, err := verifyMongoMySQLHandoffStage(ctx, tx, intent, readback); err != nil {
			return err
		}
		if err := checkMongoMySQLHandoffAccount(ctx, tx, intent, true); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("commit MongoDB reverse MySQL handoff; retry the exact decision to reconcile: %v", sanitizeMySQLReverseCandidateError(err))
		}
		committed = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !committed {
		return zero, errors.New("MongoDB reverse source did not complete the candidate handoff")
	}
	return decision, nil
}

func checkMongoMySQLHandoffAccount(ctx context.Context, conn mysqlReverseQueries, intent MongoMySQLReverseHandoffIntent, operator bool) error {
	candidate := intent.Stage.Candidate
	account := candidate.ReaderAccount
	if operator {
		account = intent.OperatorAccount
	}
	err := checkMongoMySQLCandidateScope(ctx, conn, candidate, account, operator, func(grant, privileges, object string) bool {
		if mongoMySQLCandidateGrant(grant, privileges, object, candidate.Database, false) {
			return true
		}
		return operator && object == quoteMySQLReverseName(candidate.Database)+"."+quoteMySQLReverseName(mongoMySQLReverseHandoffJournal) &&
			(privileges == "INSERT" || privileges == "SELECT, INSERT" || privileges == "INSERT, SELECT")
	})
	if err != nil {
		return err
	}
	return checkMySQLReverseRuntimeAccountLocked(ctx, conn, intent.RuntimeAccount)
}

func verifyMongoMySQLHandoffStage(ctx context.Context, tx *sql.Tx,
	intent MongoMySQLReverseHandoffIntent, readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLReverseCandidateReceipt, error) {
	var zero MongoMySQLReverseCandidateReceipt
	if err := checkMySQLReverseJournalTable(ctx, tx, mongoMySQLReverseCandidateJournal); err != nil {
		return zero, err
	}
	staged, found, err := readMongoMySQLReverseCandidateReceipt(ctx, tx)
	if err != nil {
		return zero, err
	}
	if !found {
		return zero, errors.New("MongoDB reverse handoff requires a committed MySQL candidate stage")
	}
	if staged.Source.offlineFamily() && staged.Source.Format != MongoMySQLReverseNativeFamilyFormat {
		return zero, errors.New("MongoDB offline settled family return has no MySQL runtime write authority")
	}
	digest, err := mysqlReverseReceiptSHA256(staged)
	if err != nil || digest != intent.VerifiedStageSHA256 {
		return zero, errors.New("MongoDB reverse handoff differs from the independently verified stage receipt SHA-256")
	}
	if err := verifyMongoMySQLCandidateReceipt(ctx, tx, intent.Stage, staged); err != nil {
		return zero, err
	}
	if readback != nil {
		digest, err := readback(ctx, tx, staged)
		if err != nil {
			return zero, err
		}
		if digest != intent.NativeFamilyReadbackSHA256 {
			return zero, errors.New("MongoDB native family handoff differs from the independently verified ordinary SQL readback")
		}
	}
	return staged, nil
}

func insertMongoMySQLHandoffDecision(ctx context.Context, tx *sql.Tx, decision MongoMySQLReverseHandoffReceipt) error {
	packed, err := json.Marshal(decision)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO `+quoteMySQLReverseName(mongoMySQLReverseHandoffJournal)+`
		(slot, receipt) VALUES (1, CAST(? AS JSON))`, string(packed)); err != nil {
		return err
	}
	stored, found, err := readMongoMySQLReverseHandoffReceipt(ctx, tx)
	if err != nil {
		return err
	}
	body, err := json.Marshal(stored)
	if err != nil || !found || !bytes.Equal(body, packed) {
		return errors.New("MongoDB reverse MySQL candidate did not preserve the exact handoff decision")
	}
	return nil
}

func readMongoMySQLReverseHandoffReceipt(ctx context.Context, conn mysqlReverseQueries) (MongoMySQLReverseHandoffReceipt, bool, error) {
	var receipt MongoMySQLReverseHandoffReceipt
	found, err := readStrictMongoMySQLReverseReceipt(ctx, conn, mongoMySQLReverseHandoffJournal, &receipt)
	return receipt, found, err
}

func validMongoMySQLReverseHandoffReceipt(receipt MongoMySQLReverseHandoffReceipt) bool {
	validScope := receipt.Scope == mongoMySQLReverseHandoffScope && receipt.NativeFamilyReadbackSHA256 == ""
	if receipt.Source.Format == MongoMySQLReverseNativeFamilyFormat {
		validScope = receipt.Scope == mongoMySQLNativeFamilyHandoffScope && migrationDigestPattern.MatchString(receipt.NativeFamilyReadbackSHA256)
	}
	return receipt.Kind == mongoMySQLReverseHandoffKind && receipt.Version == receipt.Source.receiptVersion() && validScope &&
		(receipt.State == "authorized" && receipt.RuntimeWriterAuthorized || receipt.State == "aborted" && !receipt.RuntimeWriterAuthorized) &&
		!receipt.DecidedAt.IsZero() && receipt.Source.validate() == nil && migrationDigestPattern.MatchString(receipt.VerifiedStageSHA256) &&
		migrationDigestPattern.MatchString(receipt.MongoSnapshotSHA256) && migrationDigestPattern.MatchString(receipt.OriginalMySQLServerSHA256) &&
		migrationDigestPattern.MatchString(receipt.CandidateIdentitySHA256)
}

func checkMongoMySQLHandoffReplay(intent MongoMySQLReverseHandoffIntent, receipt MongoMySQLReverseHandoffReceipt, state string) error {
	candidate := intent.Stage.Candidate
	if !validMongoMySQLReverseHandoffReceipt(receipt) || !receipt.Source.matchesIntent(intent.Stage.Source) ||
		receipt.CandidateIdentitySHA256 != mysqlReverseCandidateIdentity(candidate) || receipt.VerifiedStageSHA256 != intent.VerifiedStageSHA256 ||
		receipt.NativeFamilyReadbackSHA256 != intent.NativeFamilyReadbackSHA256 ||
		receipt.OperatorAccount != intent.OperatorAccount || receipt.RuntimeAccount != intent.RuntimeAccount ||
		receipt.StageWriterAccount != candidate.WriterAccount || receipt.StageReaderAccount != candidate.ReaderAccount {
		return errors.New("MongoDB reverse MySQL candidate already has a different handoff decision")
	}
	if state == "aborted" && receipt.RuntimeWriterAuthorized {
		return errors.New("MongoDB reverse MySQL candidate was authorized to write; a return requires reconciliation of candidate writes")
	}
	if state != "" && receipt.State != state {
		return errors.New("MongoDB reverse MySQL candidate handoff was aborted")
	}
	return nil
}

func mongoMySQLDecisionMatchesStage(decision MongoMySQLReverseHandoffReceipt, stage MongoMySQLReverseCandidateReceipt) bool {
	digest, err := mysqlReverseReceiptSHA256(stage)
	return err == nil && (!stage.Source.offlineFamily() || stage.Source.Format == MongoMySQLReverseNativeFamilyFormat) &&
		validMongoMySQLStageReceiptFormat(stage) && decision.Version == stage.Version &&
		decision.VerifiedStageSHA256 == digest && decision.Source == stage.Source &&
		decision.MongoSnapshotSHA256 == stage.MongoSnapshotSHA256 && decision.OriginalMySQLServerSHA256 == stage.OriginalMySQLServerSHA256 &&
		decision.CandidateIdentitySHA256 == stage.CandidateIdentitySHA256
}
