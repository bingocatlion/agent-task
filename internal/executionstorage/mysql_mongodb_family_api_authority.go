// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"
)

const MongoMySQLNativeFamilyAPIAuthorityTable = "execution_mongodb_family_api_authority"

const MongoMySQLNativeFamilyAPIAuthorityDDL = `CREATE TABLE execution_mongodb_family_api_authority (
	slot TINYINT UNSIGNED NOT NULL PRIMARY KEY CHECK (slot = 1),
	receipt JSON NOT NULL
) ENGINE=InnoDB`

const mongoMySQLNativeFamilyAPIAuthorityKind = "mongodb-mysql-native-family-api-authority"

var ErrMongoMySQLNativeFamilyAPIAuthority = errors.New("MongoDB native family MySQL API requires the exact project, account and Worker authorization")

type MongoMySQLNativeFamilyAPIAuthorityIntent struct {
	Handoff                   MongoMySQLReverseHandoffIntent
	WorkerAuthorizationSHA256 string
	APIAccount                string
}

type MongoMySQLNativeFamilyAPIAuthority struct {
	Kind                      string    `json:"kind"`
	Version                   int       `json:"version"`
	ProjectID                 string    `json:"projectId"`
	CandidateIdentitySHA256   string    `json:"candidateIdentitySha256"`
	VerifiedStageSHA256       string    `json:"verifiedStageSha256"`
	WorkerAuthorizationSHA256 string    `json:"workerAuthorizationSha256"`
	APIAccount                string    `json:"apiAccount"`
	AuthorizedAt              time.Time `json:"authorizedAt"`
}

func (i MongoMySQLNativeFamilyAPIAuthorityIntent) validate() error {
	if err := i.Handoff.Validate(); err != nil {
		return err
	}
	candidate := i.Handoff.Stage.Candidate
	if i.Handoff.Stage.Source.Format != MongoMySQLReverseNativeFamilyFormat ||
		!migrationDigestPattern.MatchString(i.WorkerAuthorizationSHA256) || !mysqlReverseCandidateAccount(i.APIAccount) ||
		slices.Contains([]string{candidate.WriterAccount, candidate.ReaderAccount, i.Handoff.OperatorAccount, i.Handoff.RuntimeAccount}, i.APIAccount) {
		return ErrMongoMySQLNativeFamilyAPIAuthority
	}
	return nil
}

// AuthorizeMongoMySQLNativeFamilyAPI adds an independent API decision while
// the API and Worker accounts remain locked. Exact replay reads the
// committed record using the same operator, without reopening either source.
func AuthorizeMongoMySQLNativeFamilyAPI(ctx context.Context, db *sql.DB, i MongoMySQLNativeFamilyAPIAuthorityIntent,
	source MongoMySQLReverseCandidateSource, readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLNativeFamilyAPIAuthority, error) {
	return inspectMongoMySQLNativeFamilyAPIAuthority(ctx, db, i, true, source, readback)
}

// VerifyMongoMySQLNativeFamilyAPI uses the separate MySQL stage reader to
// verify the Worker decision, destination readback and new API authorization.
func VerifyMongoMySQLNativeFamilyAPI(ctx context.Context, db *sql.DB, i MongoMySQLNativeFamilyAPIAuthorityIntent,
	readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLNativeFamilyAPIAuthority, error) {
	return inspectMongoMySQLNativeFamilyAPIAuthority(ctx, db, i, false, nil, readback)
}

func inspectMongoMySQLNativeFamilyAPIAuthority(ctx context.Context, db *sql.DB, i MongoMySQLNativeFamilyAPIAuthorityIntent,
	authorize bool, source MongoMySQLReverseCandidateSource, readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLNativeFamilyAPIAuthority, error) {
	var zero MongoMySQLNativeFamilyAPIAuthority
	if err := i.validate(); err != nil {
		return zero, err
	}
	if db == nil || readback == nil {
		return zero, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	receipt, err := runMongoMySQLNativeFamilyAPIAuthority(ctx, db, i, authorize, source, readback)
	return receipt, sanitizeMySQLReverseCandidateError(err)
}

func runMongoMySQLNativeFamilyAPIAuthority(ctx context.Context, db *sql.DB, i MongoMySQLNativeFamilyAPIAuthorityIntent,
	authorize bool, source MongoMySQLReverseCandidateSource, readback MongoMySQLNativeFamilyHandoffReadback,
) (MongoMySQLNativeFamilyAPIAuthority, error) {
	var zero MongoMySQLNativeFamilyAPIAuthority
	conn, release, err := lockMySQL(ctx, db, 0)
	if err != nil {
		return zero, err
	}
	defer release()
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: !authorize})
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	if err := checkMongoMySQLNativeFamilyAPIOperator(ctx, tx, i, authorize); err != nil {
		return zero, err
	}
	for _, journal := range []string{MongoMySQLNativeFamilyAPIAuthorityTable, mongoMySQLReverseHandoffJournal} {
		if err := checkMySQLReverseJournalTable(ctx, tx, journal); err != nil {
			return zero, err
		}
	}
	worker, found, err := readMongoMySQLReverseHandoffReceipt(ctx, tx)
	if err != nil || !found || checkMongoMySQLHandoffReplay(i.Handoff, worker, "authorized") != nil {
		return zero, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	digest, err := mysqlReverseReceiptSHA256(worker)
	if err != nil || digest != i.WorkerAuthorizationSHA256 {
		return zero, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	stage, err := verifyMongoMySQLHandoffStage(ctx, tx, i.Handoff, readback)
	if err != nil {
		return zero, err
	}
	if !mongoMySQLDecisionMatchesStage(worker, stage) {
		return zero, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	want := MongoMySQLNativeFamilyAPIAuthority{Kind: mongoMySQLNativeFamilyAPIAuthorityKind, Version: 1,
		ProjectID: worker.Source.ProjectID, CandidateIdentitySHA256: worker.CandidateIdentitySHA256,
		VerifiedStageSHA256: worker.VerifiedStageSHA256, WorkerAuthorizationSHA256: digest, APIAccount: i.APIAccount}
	var current MongoMySQLNativeFamilyAPIAuthority
	found, err = readStrictMongoMySQLReverseReceipt(ctx, tx, MongoMySQLNativeFamilyAPIAuthorityTable, &current)
	if err != nil {
		return zero, err
	}
	if found {
		want.AuthorizedAt = current.AuthorizedAt
		if want.AuthorizedAt.IsZero() || current != want {
			return zero, ErrMongoMySQLNativeFamilyAPIAuthority
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		return current, nil
	}
	if !authorize || source == nil {
		return zero, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	committed := false
	err = source(ctx, func(input MongoMySQLReverseCandidateInput, recheck func(context.Context) error) error {
		if committed || recheck == nil || input.Proof != stage.Source || input.MongoSnapshotSHA256 != stage.MongoSnapshotSHA256 ||
			mysqlReverseHash(input.OriginalServerUUID) != stage.OriginalMySQLServerSHA256 || !maps.Equal(input.Counts, stage.Counts) {
			return ErrMongoMySQLNativeFamilyAPIAuthority
		}
		want.AuthorizedAt = time.Now().UTC().Truncate(time.Microsecond)
		packed, err := json.Marshal(want)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO `+MongoMySQLNativeFamilyAPIAuthorityTable+
			` (slot, receipt) VALUES (1, CAST(? AS JSON))`, string(packed)); err != nil {
			return err
		}
		found, err := readStrictMongoMySQLReverseReceipt(ctx, tx, MongoMySQLNativeFamilyAPIAuthorityTable, &current)
		if err != nil || !found || current != want {
			return ErrMongoMySQLNativeFamilyAPIAuthority
		}
		if err := checkMongoMySQLNativeFamilyAPIOperator(ctx, tx, i, true); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		committed = true
		return nil
	})
	if err != nil {
		return zero, err
	}
	if !committed {
		return zero, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	return current, nil
}

// An API receipt is outside the stage's business row projection. Recognize
// that one journal only after validating its shape and binding to this stage.
func auditMongoMySQLNativeFamilyAPIAuthority(ctx context.Context, tx *sql.Tx, stage MongoMySQLReverseCandidateReceipt) (bool, error) {
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM information_schema.TABLES
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`, MongoMySQLNativeFamilyAPIAuthorityTable).Scan(&exists); err != nil || !exists {
		return false, err
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, MongoMySQLNativeFamilyAPIAuthorityTable); err != nil {
		return false, err
	}
	var api MongoMySQLNativeFamilyAPIAuthority
	found, err := readStrictMongoMySQLReverseReceipt(ctx, tx, MongoMySQLNativeFamilyAPIAuthorityTable, &api)
	if err != nil || !found {
		return true, err
	}
	worker, found, err := readMongoMySQLReverseHandoffReceipt(ctx, tx)
	if err != nil || !found || !validMongoMySQLReverseHandoffReceipt(worker) || !worker.RuntimeWriterAuthorized ||
		!mongoMySQLDecisionMatchesStage(worker, stage) {
		return false, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	digest, err := mysqlReverseReceiptSHA256(worker)
	if err != nil || !validMongoMySQLNativeFamilyAPIBinding(api, worker, digest) {
		return false, ErrMongoMySQLNativeFamilyAPIAuthority
	}
	return true, nil
}

func validMongoMySQLNativeFamilyAPIBinding(api MongoMySQLNativeFamilyAPIAuthority, worker MongoMySQLReverseHandoffReceipt, digest string) bool {
	return api.Kind == mongoMySQLNativeFamilyAPIAuthorityKind && api.Version == 1 &&
		api.ProjectID == worker.Source.ProjectID && api.CandidateIdentitySHA256 == worker.CandidateIdentitySHA256 &&
		api.VerifiedStageSHA256 == worker.VerifiedStageSHA256 && api.WorkerAuthorizationSHA256 == digest &&
		!api.AuthorizedAt.IsZero() && !api.AuthorizedAt.Before(worker.DecidedAt) && mysqlReverseCandidateAccount(api.APIAccount) &&
		!slices.Contains([]string{worker.RuntimeAccount, worker.OperatorAccount, worker.StageWriterAccount, worker.StageReaderAccount}, api.APIAccount)
}

func checkMongoMySQLNativeFamilyAPIOperator(ctx context.Context, q mysqlReverseQueries,
	i MongoMySQLNativeFamilyAPIAuthorityIntent, authorize bool,
) error {
	candidate := i.Handoff.Stage.Candidate
	account := candidate.ReaderAccount
	if authorize {
		account = i.Handoff.OperatorAccount
	}
	journalInsert := false
	err := checkMongoMySQLCandidateScope(ctx, q, candidate, account, authorize, func(grant, privileges, object string) bool {
		if mongoMySQLCandidateGrant(grant, privileges, object, candidate.Database, false) {
			return true
		}
		if !authorize || privileges != "INSERT" && privileges != "SELECT, INSERT" {
			return false
		}
		prefix := quoteMySQLReverseName(candidate.Database) + "."
		if object == prefix+quoteMySQLReverseName(MongoMySQLNativeFamilyAPIAuthorityTable) {
			journalInsert = true
			return true
		}
		return object == prefix+quoteMySQLReverseName(mongoMySQLReverseHandoffJournal)
	})
	if err != nil {
		return err
	}
	if authorize && !journalInsert {
		return ErrMongoMySQLNativeFamilyAPIAuthority
	}
	for _, peer := range []string{i.Handoff.RuntimeAccount, i.APIAccount} {
		if err := checkMySQLReverseRuntimeAccountLocked(ctx, q, peer); err != nil {
			return err
		}
	}
	return nil
}
