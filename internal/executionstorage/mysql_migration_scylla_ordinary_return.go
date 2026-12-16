// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"agentflow/internal/domain"
	"agentflow/migrations"
)

const scyllaMySQLOrdinaryReturnTable = "execution_scylladb_ordinary_return_decision"

var errOrdinaryReturn = errors.New("SQL 063 requires the exact verified SQL 062 baseline, scoped decision journal and separate locked API and Worker accounts without grants")

// ErrScyllaMySQLOrdinaryReturnFenced identifies a startup refusal on a
// candidate whose baseline or prepared decision lacks live writer authority.
var ErrScyllaMySQLOrdinaryReturnFenced = errors.New("ScyllaDB ordinary MySQL return is fenced pending separately verified runtime activation")

type ScyllaMySQLOrdinaryReturnIntent struct {
	Baseline               ScyllaMySQLActivationBaselineIntent
	VerifiedBaselineSHA256 string
	ProspectiveAPI         string
}

func (i ScyllaMySQLOrdinaryReturnIntent) Validate() error {
	if err := i.Baseline.Validate(); err != nil {
		return err
	}
	if !migrationDigestPattern.MatchString(i.VerifiedBaselineSHA256) || !mysqlReverseCandidateAccount(i.ProspectiveAPI) {
		return errOrdinaryReturn
	}
	returnIntent := i.Baseline.Return
	candidate := returnIntent.Stage.Candidate
	api, _, _ := strings.Cut(i.ProspectiveAPI, "@")
	worker, _, _ := strings.Cut(i.Baseline.ProspectiveRuntime, "@")
	for _, account := range []string{candidate.WriterAccount, candidate.ReaderAccount, returnIntent.OperatorAccount, returnIntent.RuntimeAccount} {
		name, _, _ := strings.Cut(account, "@")
		if api == name || worker == name {
			return errOrdinaryReturn
		}
	}
	if api == worker {
		return errOrdinaryReturn
	}
	return nil
}

type ScyllaMySQLOrdinaryReturnDecision struct {
	Kind                    string                        `json:"kind"`
	Version                 int                           `json:"version"`
	State                   string                        `json:"state"`
	Baseline                ScyllaMySQLActivationBaseline `json:"baseline"`
	VerifiedBaselineSHA256  string                        `json:"verifiedBaselineSha256"`
	ProspectiveAPI          string                        `json:"prospectiveApi"`
	ReleaseSHA256           string                        `json:"releaseSha256"`
	RuntimeWriterAuthorized bool                          `json:"runtimeWriterAuthorized"`
}

// ProcessScyllaMySQLOrdinaryReturnDecision prepares exact authority for a
// future first-write release, or verifies it with the independent reader.
// It leaves both runtime principals locked and has no API or Worker startup
// authority by itself.
func ProcessScyllaMySQLOrdinaryReturnDecision(ctx context.Context, db *sql.DB, i ScyllaMySQLOrdinaryReturnIntent,
	write bool, source ScyllaMySQLReturnSource, use ScyllaRecoveryInspection,
) error {
	if err := i.Validate(); err != nil {
		return err
	}
	mode := scyllaRecoveryMode{readOnly: !write, baseline: &i.Baseline, ordinary: &i}
	return sanitizeMySQLReverseCandidateError(withScyllaRecovery(ctx, db, i.Baseline.Return, mode, source, use))
}

func checkScyllaMySQLOrdinaryReturnAccount(ctx context.Context, q mysqlReverseQueries, i ScyllaMySQLOrdinaryReturnIntent, write bool) error {
	var err error
	if write {
		err = checkScyllaMySQLActivationAppendAccount(ctx, q, i.Baseline, scyllaMySQLOrdinaryReturnTable, scyllaOrdinaryReturnMetadataGrant)
	} else {
		err = checkScyllaMySQLFrozenReaderScope(ctx, q, i.Baseline.Return, scyllaOrdinaryReturnMetadataGrant)
	}
	if err != nil {
		return err
	}
	for _, account := range []string{i.ProspectiveAPI, i.Baseline.ProspectiveRuntime} {
		if err := checkScyllaMySQLInertAccount(ctx, q, account); err != nil {
			return err
		}
	}
	return nil
}

func makeScyllaMySQLOrdinaryReturnDecision(i ScyllaMySQLOrdinaryReturnIntent, baseline ScyllaMySQLActivationBaseline) (ScyllaMySQLOrdinaryReturnDecision, error) {
	if err := i.Validate(); err != nil {
		return ScyllaMySQLOrdinaryReturnDecision{}, err
	}
	digest, err := mysqlReverseReceiptSHA256(baseline)
	if err != nil || digest != i.VerifiedBaselineSHA256 || baseline.RuntimeWriterAuthorized ||
		baseline.Kind != "scylladb-mysql-activation-baseline" || baseline.Version != 1 ||
		baseline.ReleaseSHA256 != mysqlReverseHash(migrations.ExecutionMySQLScyllaActivationBaselineRelease) ||
		baseline.Binding != i.Baseline.Return.Binding() || baseline.ProspectiveRuntime != i.Baseline.ProspectiveRuntime ||
		baseline.VerifiedRecoverySHA256 != i.Baseline.VerifiedRecoverySHA256 {
		return ScyllaMySQLOrdinaryReturnDecision{}, errOrdinaryReturn
	}
	for _, proof := range []string{baseline.RecoveryOperationSHA256, baseline.SourceBindingSHA256, baseline.OriginalMySQLSHA256, baseline.NativeSnapshotSHA256} {
		if !migrationDigestPattern.MatchString(proof) {
			return ScyllaMySQLOrdinaryReturnDecision{}, errOrdinaryReturn
		}
	}
	return ScyllaMySQLOrdinaryReturnDecision{
		Kind: "scylladb-mysql-ordinary-return-decision", Version: 1, State: "prepared",
		Baseline: baseline, VerifiedBaselineSHA256: digest, ProspectiveAPI: i.ProspectiveAPI,
		ReleaseSHA256: mysqlReverseHash(migrations.ExecutionMySQLScyllaOrdinaryReturnRelease),
	}, nil
}

func (t *RecoveryTransaction) RecordOrdinaryReturnDecision(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaMySQLOrdinaryReturnDecision, error) {
	var zero, stored ScyllaMySQLOrdinaryReturnDecision
	if t.ordinary == nil || t.firstWrite != nil {
		return zero, errOrdinaryReturn
	}
	want, err := t.ordinaryReturnDecision(ctx, head, session)
	if err != nil {
		return zero, err
	}
	found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLOrdinaryReturnTable, &stored)
	if err != nil {
		return zero, err
	}
	if !found && !t.readOnly {
		if err := t.check(ctx); err != nil {
			return zero, err
		}
		if err := t.insert(ctx, scyllaMySQLOrdinaryReturnTable, want); err != nil {
			return zero, err
		}
		found, err = readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLOrdinaryReturnTable, &stored)
	}
	if err != nil {
		return zero, err
	}
	if !found || stored != want {
		return zero, errOrdinaryReturn
	}
	t.checkDecisionJournals = func(ctx context.Context) error {
		return checkScyllaMySQLOrdinaryReturnJournals(ctx, t.tx, want)
	}
	t.complete = true
	return stored, nil
}

func (t *RecoveryTransaction) ordinaryReturnDecision(ctx context.Context, head domain.RunnerRecoveryHead, session string) (ScyllaMySQLOrdinaryReturnDecision, error) {
	baseline, err := t.activationBaseline(ctx, head, session)
	if err != nil {
		return ScyllaMySQLOrdinaryReturnDecision{}, err
	}
	var stored ScyllaMySQLActivationBaseline
	found, err := readStrictMongoMySQLReverseReceipt(ctx, t.tx, scyllaMySQLActivationBaselineTable, &stored)
	if err != nil {
		return ScyllaMySQLOrdinaryReturnDecision{}, err
	}
	if !found || stored != baseline {
		return ScyllaMySQLOrdinaryReturnDecision{}, errOrdinaryReturn
	}
	return makeScyllaMySQLOrdinaryReturnDecision(*t.ordinary, baseline)
}

func checkScyllaMySQLOrdinaryReturnJournals(ctx context.Context, tx *sql.Tx, want ScyllaMySQLOrdinaryReturnDecision) error {
	var baseline ScyllaMySQLActivationBaseline
	found, err := readStrictMongoMySQLReverseReceipt(ctx, tx, scyllaMySQLActivationBaselineTable, &baseline)
	if err != nil {
		return err
	}
	if !found || baseline != want.Baseline {
		return errOrdinaryReturn
	}
	var decision ScyllaMySQLOrdinaryReturnDecision
	found, err = readStrictMongoMySQLReverseReceipt(ctx, tx, scyllaMySQLOrdinaryReturnTable, &decision)
	if err != nil {
		return err
	}
	if !found || decision != want {
		return errOrdinaryReturn
	}
	return nil
}

func checkLegacyScyllaMySQLReturnMarker(ctx context.Context, q mysqlReverseQueries) error {
	var marked bool
	if err := q.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME IN (?, ?, ?))`,
		scyllaMySQLActivationBaselineTable, scyllaMySQLOrdinaryReturnTable, scyllaMySQLFirstWriteTable).Scan(&marked); err != nil {
		return err
	}
	if marked {
		return ErrScyllaMySQLOrdinaryReturnFenced
	}
	return nil
}
