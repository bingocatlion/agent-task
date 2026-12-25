// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

type MySQLScyllaWorkerActivationReceipt struct {
	Kind                   string                                `json:"kind"`
	Version                int                                   `json:"version"`
	Decision               MySQLScyllaWorkerRecommissionDecision `json:"decision"`
	VerifiedDecisionSHA256 string                                `json:"verifiedDecisionSha256"`
	WorkerLoginVerified    bool                                  `json:"workerLoginVerified"`
}

// VerifyMySQLScyllaWorkerActivation verifies the initial Worker admission
// while the restored project and both MySQL writer fences are pinned.
func VerifyMySQLScyllaWorkerActivation(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword, workerPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, intent MySQLScyllaWorkerRecommissionIntent,
	decisionRole, verifiedDecisionSHA256 string,
) (MySQLScyllaWorkerActivationReceipt, error) {
	if err := validateScyllaWorkerActivation(auditorPassword, workerPassword, original, returned, verifiedDecisionSHA256); err != nil {
		return MySQLScyllaWorkerActivationReceipt{}, err
	}
	target, err := openScyllaWorkerActivationTarget(ctx, candidate, auditorPassword, workerPassword, handoff, intent, decisionRole)
	if err != nil {
		return MySQLScyllaWorkerActivationReceipt{}, err
	}
	defer target.admin.Close()
	defer target.recommission.worker.Close()
	return target.verifyScyllaWorkerActivation(ctx, original, returned, handoff, intent, verifiedDecisionSHA256, nil, nil)
}

func validateScyllaWorkerActivation(auditorPassword, workerPassword string, original, returned *sql.DB, decisionSHA256 string) error {
	if auditorPassword == "" || workerPassword == "" || auditorPassword == workerPassword || original == nil || returned == nil ||
		!validMySQLHistorySHA256(decisionSHA256) {
		return errors.New("ScyllaDB Worker activation requires distinct credentials, both frozen MySQL stores and the independently verified decision SHA-256")
	}
	return nil
}

func openScyllaWorkerActivationTarget(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword, workerPassword string,
	handoff MySQLScyllaHandoffIntent, intent MySQLScyllaWorkerRecommissionIntent, decisionRole string,
) (*mySQLScyllaTarget, error) {
	cfg := candidate.Administrator
	cfg.Username, cfg.Password = intent.Restore.Return.ScyllaAuditor, auditorPassword
	target, err := openWorkerRecommissionTarget(ctx, candidate, cfg, handoff, intent, false)
	if err != nil {
		return nil, err
	}
	if err := target.checkRecommissionDecisionRoleName(decisionRole, intent.NextWorkerRole); err != nil {
		target.admin.Close()
		return nil, err
	}
	state := target.recommission
	state.decisionRole = decisionRole
	cfg.Username, cfg.Password = intent.NextWorkerRole, workerPassword
	state.worker, err = OpenConnection(ctx, cfg)
	if err != nil {
		target.admin.Close()
		return nil, err
	}
	return target, nil
}

func (target *mySQLScyllaTarget) verifyScyllaWorkerActivation(ctx context.Context, original, returned *sql.DB,
	handoff MySQLScyllaHandoffIntent, intent MySQLScyllaWorkerRecommissionIntent, verifiedDecisionSHA256 string,
	workload *MySQLScyllaRecommissionWorkload, publish func(context.Context, *scyllaRecommissionBaseline) error,
) (MySQLScyllaWorkerActivationReceipt, error) {
	var zero, result MySQLScyllaWorkerActivationReceipt
	baseline, err := newScyllaRecommissionBaseline()
	if err != nil {
		return zero, err
	}
	baseline.format = target.restoreCatalog.sourceFormat
	err = target.withRestoreOriginalBaseline(ctx, original, handoff, intent.Restore,
		func(originalUUID string, source []executionstorage.MySQLReverseStageRow, recheckSource func(context.Context) error) error {
			return executionstorage.WithScyllaMySQLRecommissionHistoryEvidence(ctx, returned, intent.Restore.Return,
				intent.Restore.AuthorizationSHA256, intent.Restore.AuditSHA256, originalUUID, source, baseline.capture,
				func(evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheckReturned func(context.Context) error) error {
					recheck := func(ctx context.Context) error {
						if err := recheckSource(ctx); err != nil {
							return err
						}
						return recheckReturned(ctx)
					}
					if err := recheck(ctx); err != nil {
						return err
					}
					if err := target.checkRoleInventory(ctx); err != nil {
						return err
					}
					plan, err := target.readWorkerActivationPlan(ctx, handoff, intent, evidence, baseline, workload)
					if err != nil {
						return err
					}
					decision := target.recommission.decision(plan, intent.VerifiedPlanSHA256)
					digest, err := hashMySQLScyllaReport(decision)
					if err != nil || digest != verifiedDecisionSHA256 {
						return errors.New("ScyllaDB Worker activation decision differs from the independently verified SHA-256")
					}
					if err := target.confirmWorkerRecommissionDecision(ctx, decision, recheck); err != nil {
						return err
					}
					if publish != nil {
						if err := publish(ctx, baseline); err != nil {
							return err
						}
						if err := recheck(ctx); err != nil {
							return err
						}
					}
					result = MySQLScyllaWorkerActivationReceipt{Kind: "scylladb-mysql-worker-activation-verified", Version: 1,
						Decision: decision, VerifiedDecisionSHA256: digest, WorkerLoginVerified: true}
					return nil
				})
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (target *mySQLScyllaTarget) readWorkerActivationPlan(ctx context.Context, handoff MySQLScyllaHandoffIntent,
	intent MySQLScyllaWorkerRecommissionIntent, evidence executionstorage.ScyllaMySQLRestoreProjectEvidence,
	baseline *scyllaRecommissionBaseline, workload *MySQLScyllaRecommissionWorkload,
) (MySQLScyllaWorkerRecommissionPlan, error) {
	var zero MySQLScyllaWorkerRecommissionPlan
	if err := target.checkRestoreBinding(intent.Restore, evidence.Audit); err != nil {
		return zero, err
	}
	prepared, err := target.readRestoreRecord(ctx, scyllaRestorePrepareScope)
	if err != nil {
		return zero, err
	}
	committed, err := target.readRestoreRecord(ctx, scyllaRestoreCommitScope)
	var stored MySQLScyllaProjectRestoreReceipt
	if err != nil || !bytes.Equal(prepared, committed) || json.Unmarshal(committed, &stored) != nil || stored.RestoredAt.IsZero() {
		return zero, errors.New("ScyllaDB Worker activation requires the exact prepared and committed restore record")
	}
	receipt, image, err := target.buildProjectRestoreReceipt(intent.Restore, evidence, stored.RestoredAt)
	if err != nil {
		return zero, err
	}
	raw, err := json.Marshal(receipt)
	if err != nil || !bytes.Equal(raw, committed) {
		return zero, errors.New("ScyllaDB Worker activation restore evidence differs from its committed record")
	}
	plan, err := bindMySQLScyllaWorkerRecommission(handoff, receipt, intent.NextWorkerRole, intent.VerifiedRestoreSHA256)
	if err != nil {
		return zero, err
	}
	digest, err := hashMySQLScyllaReport(plan)
	if err != nil || digest != intent.VerifiedPlanSHA256 {
		return zero, errors.New("ScyllaDB Worker activation plan differs from the independently verified SHA-256")
	}
	target.restoreRecords = map[string][]byte{scyllaRestorePrepareScope: prepared, scyllaRestoreCommitScope: committed}
	if err := target.verifyWorkerActivationBaseline(ctx, baseline, handoff.Stage.ProjectID, receipt.NativeSnapshotSHA256, image, workload); err != nil {
		return zero, err
	}
	return plan, nil
}

func (target *mySQLScyllaTarget) verifyWorkerActivationBaseline(ctx context.Context, baseline *scyllaRecommissionBaseline,
	project, snapshot string, image scyllaRestoreProjectImage, workload *MySQLScyllaRecommissionWorkload,
) error {
	tables := baseline.tables
	names := make([]string, 0, len(tables))
	ids := make(map[string]gocql.UUID, len(tables))
	keyspace := target.candidate.Administrator.Keyspace
	for _, table := range tables {
		id, err := target.handoffTableID(ctx, keyspace, table.name)
		if err != nil {
			return err
		}
		ids[table.name] = id
		names = append(names, table.name)
	}
	if err := baseline.seal(keyspace, ids, snapshot, image); err != nil {
		return err
	}
	if err := target.checkProjectRestoreSnapshotOffline(ctx, project, names); err != nil {
		return err
	}
	var previous reverseSourceSnapshot
	for i := range 2 {
		current, err := target.scanWorkerActivationHistory(ctx, project, baseline, workload)
		if err != nil {
			return err
		}
		if i != 0 && previous != current {
			return errors.New("ScyllaDB Worker activation history changed between readback scans")
		}
		previous = current
	}
	if err := target.checkProjectRestoreSnapshotOffline(ctx, project, names); err != nil {
		return err
	}
	baseline.tableIDs, baseline.liveSnapshot = ids, previous
	return nil
}
