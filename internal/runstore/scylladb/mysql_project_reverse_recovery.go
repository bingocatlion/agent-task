// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"io"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

// BindRecoveryDestination shares the unique source LWT with the return path,
// but substitutes the independent verified SQL060 head for 056 readiness.
func BindRecoveryDestination(ctx context.Context, candidate MySQLScyllaCandidate, password string, original, destination *sql.DB, handoff MySQLScyllaHandoffIntent, i executionstorage.ScyllaMySQLReturnIntent, registration RecoveryRegistration) (MySQLScyllaReturnSourceBinding, error) {
	if registration.Scope.RunnerOwnerID != registration.Scope.ResponsibleUserID {
		return MySQLScyllaReturnSourceBinding{}, ErrFixedNativeApprovalScope
	}
	return bindMySQLScyllaDestination(ctx, candidate, password, original, destination, handoff, i, &registration)
}

type HostRecovery func(context.Context, domain.RunnerRecoveryGrant, *executionstorage.RecoveryTransaction, io.Reader) (domain.SignedRunnerRecovery, error)

type RecoveryReport struct {
	Decision executionstorage.RecoveryDecision
	Receipt  *domain.SignedRunnerRecovery `json:",omitempty"`
}

func RecoverMySQLCheckpoint(ctx context.Context, db *sql.DB, i executionstorage.ScyllaMySQLReturnIntent, source executionstorage.ScyllaMySQLReturnSource, scope ScyllaMySQLCheckpointScope, session string, until int64, issuer bool, host HostRecovery) (RecoveryReport, error) {
	var report RecoveryReport
	if issuer != (host == nil) {
		return report, ErrFixedNativeApprovalScope
	}
	err := executionstorage.WithScyllaRecovery(ctx, db, i, issuer, source, func(t *executionstorage.RecoveryTransaction, tx *sql.Tx, stage executionstorage.ScyllaMySQLReverseCandidateReceipt, native []executionstorage.ScyllaMySQLNativeRow) error {
		_, archive, err := inspectScyllaMySQLReconciliation(ctx, tx, stage, native, i.VerifiedStageSHA256)
		if err != nil {
			return err
		}
		head := domain.RunnerRecoveryHead{StageSHA256: i.VerifiedStageSHA256, HistorySHA256: i.VerifiedReconciliationSHA256}
		selectHead := &checkpointSelection{scope: scope, head: &head, digest: head.HistorySHA256}
		selectHead.use = func(reader runstore.WorkspaceCheckpointReader) error {
			return runstore.ReadWorkspaceCheckpoint(ctx, reader, scope.RunID, func(src io.Reader) error {
				if issuer {
					n, err := io.Copy(io.Discard, src)
					if err != nil || n != head.Size {
						return ErrCheckpointArchiveConflict
					}
				}
				decision, err := t.Authorize(ctx, head, session, until)
				if err != nil {
					return err
				}
				report.Decision = decision
				if issuer {
					return nil
				}
				result, err := host(ctx, decision.Grant, t, src)
				if err != nil {
					return err
				}
				if err := t.Record(ctx, decision.Grant, result); err != nil {
					return err
				}
				report.Receipt = &result
				return nil
			})
		}
		return archive.readCurrentCheckpoints(ctx, tx, head.HistorySHA256, selectHead)
	})
	if err != nil {
		return RecoveryReport{}, err
	}
	return report, nil
}

type RecoveryRegistration struct {
	Scope         ScyllaMySQLCheckpointScope
	SessionSHA256 string
}

func (r RecoveryRegistration) digest() (string, error) {
	if !validMySQLHistorySHA256(r.SessionSHA256) {
		return "", ErrFixedNativeApprovalScope
	}
	return hashMySQLScyllaReport(r)
}
func (r RecoveryRegistration) WithSource(ctx context.Context, candidate MySQLScyllaCandidate, password string, original *sql.DB, handoff MySQLScyllaHandoffIntent, intent executionstorage.ScyllaMySQLReturnIntent, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error {
	return withReturnSource(ctx, candidate, password, original, handoff, intent, &r, consume)
}
