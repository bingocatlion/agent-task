// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

// StartMySQLScyllaRecommissionedWorker opens only the restricted Worker
// repositories and publishes the first heartbeat inside both MySQL fences.
// The caller owns the returned stores and removes its heartbeat on shutdown.
func StartMySQLScyllaRecommissionedWorker(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, workerPassword string, original, returned *sql.DB, verifiedDecisionSHA256 string,
	instance runstore.Instance, heartbeatTTL time.Duration, workload *MySQLScyllaRecommissionWorkload,
) (MySQLScyllaRecommissionWorkerStores, error) {
	var zero, stores MySQLScyllaRecommissionWorkerStores
	if err := validateScyllaWorkerActivation(auditorPassword, workerPassword, original, returned, verifiedDecisionSHA256); err != nil {
		return zero, err
	}
	if workload != nil {
		if err := workload.Validate(); err != nil {
			return zero, err
		}
		approved := *workload
		workload = &approved
	}
	if candidate.Administrator.Password != "" || instance.Role != "worker" || instance.ControlURL != "" ||
		!validWorkerClaimOwner(instance.InstanceID) || heartbeatTTL <= 0 {
		return zero, errors.New("ScyllaDB recommissioned Worker requires bounded credentials and a dedicated heartbeat identity")
	}
	if err := candidate.validateIdentity(); err != nil {
		return zero, err
	}
	if !mySQLStageRolePattern.MatchString(auditorRole) {
		return zero, errors.New("ScyllaDB recommissioned Worker requires its exact source auditor role")
	}
	decision, handoff, intent, err := loadScyllaRecommissionStartup(ctx, candidate, auditorRole, auditorPassword, verifiedDecisionSHA256)
	if err != nil {
		return zero, err
	}
	target, err := openScyllaWorkerActivationTarget(ctx, candidate, auditorPassword, workerPassword, handoff, intent, decision.DecisionRole)
	if err != nil {
		return zero, err
	}
	defer target.admin.Close()
	started := false
	defer func() {
		if !started {
			target.recommission.worker.Close()
		}
	}()
	attemptedHeartbeat := false
	_, err = target.verifyScyllaWorkerActivation(ctx, original, returned, handoff, intent, verifiedDecisionSHA256, workload,
		func(ctx context.Context, _ *scyllaRecommissionBaseline) error {
			var err error
			stores, err = target.newRecommissionWorkerStores()
			if err != nil {
				return err
			}
			attemptedHeartbeat = true
			stores.FirstHeartbeatAt = time.Now()
			if workload != nil {
				stores.PinnedRunID = workload.RunID
				stores.Claims.guards.pinnedRunID = workload.RunID
			}
			return stores.Instances.HeartbeatInstance(ctx, instance, heartbeatTTL)
		})
	if err != nil {
		if attemptedHeartbeat {
			err = errors.Join(err, stores.Instances.DeleteEngineInstance(instance.InstanceID))
		}
		return zero, err
	}
	started = true
	return stores, nil
}

func loadScyllaRecommissionStartup(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword, verifiedDecisionSHA256 string,
) (MySQLScyllaWorkerRecommissionDecision, MySQLScyllaHandoffIntent, MySQLScyllaWorkerRecommissionIntent, error) {
	var decision MySQLScyllaWorkerRecommissionDecision
	var handoff MySQLScyllaHandoffIntent
	var intent MySQLScyllaWorkerRecommissionIntent
	cfg := candidate.Administrator
	cfg.Username, cfg.Password = auditorRole, auditorPassword
	auditor, err := OpenConnection(ctx, cfg)
	if err != nil {
		return decision, handoff, intent, err
	}
	defer auditor.Close()
	target := mySQLScyllaTarget{candidate: candidate, admin: auditor,
		runs: versionedRunsRepo(auditor, cfg.Keyspace, catalogMySQLIssueDispatchVersion)}
	raw, err := target.readRecommissionRecord(ctx)
	if err != nil {
		return decision, handoff, intent, err
	}
	decision, err = decodeScyllaRecommissionStartupDecision(raw, auditorRole, verifiedDecisionSHA256)
	if err != nil {
		return decision, handoff, intent, err
	}
	plan := decision.Plan
	restored := plan.Restore
	binding := restored.Binding
	raw, err = target.readReverseSourceRecord(ctx)
	if err != nil {
		return decision, handoff, intent, errors.New("ScyllaDB recommissioned Worker requires the immutable reverse source fence")
	}
	sourceFormat, sourceCatalog := scyllaReturnBindingSnapshotVersions(binding.Source.Format)
	fence, err := decodeReverseSourceFence(raw, time.Time{}, binding.Source.FenceSHA256)
	if err != nil || sourceCatalog != catalogMySQLIssueDispatchVersion || fence.Keyspace != cfg.Keyspace ||
		fence.Version != sourceFormat || fence.CatalogVersion != sourceCatalog ||
		fence.Handoff.Stage.ReportHistory != (sourceFormat == executionstorage.ScyllaMySQLReverseReportFormat) ||
		fence.Handoff.VerifiedStageSHA256 != plan.ForwardVerifiedStageSHA256 || fence.Handoff.RuntimeRole != plan.RetiredWorkerRole {
		return decision, handoff, intent, errors.New("ScyllaDB recommissioned Worker decision does not bind the exact native source fence")
	}
	handoff = fence.Handoff
	returned := executionstorage.ScyllaMySQLReturnIntent{
		Stage: executionstorage.ScyllaMySQLReverseCandidateIntent{Source: binding.Source,
			Candidate: executionstorage.MySQLReverseCandidate{ServerUUID: binding.CandidateServerUUID, Database: binding.CandidateDatabase,
				WriterAccount: binding.StageWriterAccount, ReaderAccount: binding.StageReaderAccount}},
		VerifiedStageSHA256: binding.VerifiedStageSHA256, VerifiedReconciliationSHA256: binding.VerifiedReconciliationSHA256,
		OperatorAccount: binding.OperatorAccount, RuntimeAccount: binding.RuntimeAccount, ScyllaAuditor: binding.ScyllaAuditor,
	}
	if returned.Binding() != binding {
		return decision, handoff, intent, errors.New("ScyllaDB recommissioned Worker could not reconstruct its exact MySQL return binding")
	}
	intent = MySQLScyllaWorkerRecommissionIntent{
		Restore: MySQLScyllaProjectRestoreIntent{Return: returned, AuthorizationSHA256: restored.AuthorizationSHA256,
			AuditSHA256: restored.AuditSHA256, Restorer: restored.Restorer},
		NextWorkerRole: plan.NextWorkerRole, VerifiedRestoreSHA256: plan.VerifiedRestoreSHA256,
		VerifiedPlanSHA256: decision.Catalog.PlanSHA256,
	}
	return decision, handoff, intent, nil
}

func decodeScyllaRecommissionStartupDecision(raw []byte, auditorRole, authorizedSHA256 string) (MySQLScyllaWorkerRecommissionDecision, error) {
	var zero, decision MySQLScyllaWorkerRecommissionDecision
	if len(raw) == 0 || len(raw) > maxRunGraphBytes || json.Unmarshal(raw, &decision) != nil ||
		decision.Kind != "scylladb-mysql-worker-recommission-authorized" || decision.Version != 1 || !decision.RuntimeWriterAuthorized ||
		decision.Catalog.Version != scyllaProjectRecommissionCatalogVersion || decision.Plan.Restore.Binding.ScyllaAuditor != auditorRole {
		return zero, errors.New("ScyllaDB recommissioned Worker requires the recorded v28 authorization and its exact auditor")
	}
	encoded, err := json.Marshal(decision)
	if err != nil || !bytes.Equal(raw, encoded) || artifactDigest(append(encoded, '\n')) != authorizedSHA256 {
		return zero, errors.New("ScyllaDB recommissioned Worker authorization differs from the independently verified SHA-256")
	}
	return decision, nil
}
