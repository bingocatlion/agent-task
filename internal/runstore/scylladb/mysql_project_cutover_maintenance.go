// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

type scyllaCutoverMaintenance struct {
	phase        scyllaCutoverRolePhase
	decisionRole string
	writer       *gocql.Session
}

type MySQLScyllaCutoverIntent struct {
	VerifiedDecisionSHA256 string
	VerifiedPlanSHA256     string
	APIRole                string
	WorkerRole             string
	Workload               *MySQLScyllaRecommissionWorkload
}

type MySQLScyllaCutoverInstallReceipt struct {
	Kind                    string                     `json:"kind"`
	Version                 int                        `json:"version"`
	Release                 executionstorage.Migration `json:"release"`
	JournalID               gocql.UUID                 `json:"journalId"`
	VerifiedPlanSHA256      string                     `json:"verifiedPlanSha256"`
	RuntimeWriterAuthorized bool                       `json:"runtimeWriterAuthorized"`
}

// InstallMySQLScyllaCutoverCatalog installs only the journal and records its
// physical identity while both MySQL write fences and the verified plan hold.
func InstallMySQLScyllaCutoverCatalog(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword string,
	original, returned *sql.DB, intent MySQLScyllaCutoverIntent,
) (MySQLScyllaCutoverInstallReceipt, error) {
	var result MySQLScyllaCutoverInstallReceipt
	err := withMySQLScyllaCutoverEvidence(ctx, candidate, auditorRole, auditorPassword, original, returned, intent,
		scyllaCutoverInstall, "", "", func(ctx context.Context, target *mySQLScyllaTarget, _ *gocql.Session, _ MySQLScyllaCutoverPlan, recheck func(context.Context) error) error {
			catalog, err := target.installProjectCutoverCatalog(ctx, *target.cutoverCatalog, intent.VerifiedPlanSHA256,
				func(ctx context.Context, current scyllaProjectCutoverCatalog) error {
					target.cutoverCatalog = &current
					return recheck(ctx)
				})
			if err != nil {
				return err
			}
			result = catalog.cutoverInstallReceipt(intent.VerifiedPlanSHA256)
			return nil
		})
	if err != nil {
		return MySQLScyllaCutoverInstallReceipt{}, err
	}
	return result, nil
}

func (catalog scyllaProjectCutoverCatalog) cutoverInstallReceipt(planSHA256 string) MySQLScyllaCutoverInstallReceipt {
	return MySQLScyllaCutoverInstallReceipt{Kind: "scylladb-mysql-cutover-catalog", Version: 1,
		Release: catalog.release, JournalID: catalog.tableID, VerifiedPlanSHA256: planSHA256}
}

func withMySQLScyllaCutoverEvidence(ctx context.Context, candidate MySQLScyllaCandidate, auditorRole, auditorPassword string,
	original, returned *sql.DB, intent MySQLScyllaCutoverIntent, phase scyllaCutoverRolePhase, decisionRole, decisionPassword string,
	apply func(context.Context, *mySQLScyllaTarget, *gocql.Session, MySQLScyllaCutoverPlan, func(context.Context) error) error,
) error {
	if original == nil || returned == nil || original == returned || auditorPassword == "" ||
		!mySQLStageRolePattern.MatchString(auditorRole) || !validMySQLHistorySHA256(intent.VerifiedDecisionSHA256) ||
		!validMySQLHistorySHA256(intent.VerifiedPlanSHA256) {
		return errors.New("ScyllaDB runtime cutover requires both frozen MySQL stores, its auditor and independently verified decision and plan digests")
	}
	if err := candidate.validateIdentity(); err != nil {
		return err
	}
	if intent.Workload != nil {
		workload := *intent.Workload
		if err := workload.Validate(); err != nil {
			return err
		}
		intent.Workload = &workload
	}
	if phase == scyllaCutoverInstall && (candidate.Administrator.Password == "" || candidate.Administrator.Password == auditorPassword) ||
		phase != scyllaCutoverInstall && candidate.Administrator.Password != "" ||
		phase == scyllaCutoverDecide && (decisionPassword == "" || decisionPassword == auditorPassword) ||
		phase != scyllaCutoverDecide && decisionPassword != "" {
		return errors.New("ScyllaDB runtime cutover requires separate credentials for the current maintenance phase")
	}
	decision, handoff, activation, err := loadScyllaRecommissionStartup(ctx, candidate, auditorRole, auditorPassword, intent.VerifiedDecisionSHA256)
	if err != nil {
		return err
	}
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, activation.Restore.Return); err != nil {
		return err
	}
	cfg := candidate.Administrator
	if phase != scyllaCutoverInstall {
		cfg.Username, cfg.Password = auditorRole, auditorPassword
	}
	session, err := OpenConnection(ctx, cfg)
	if err != nil {
		return err
	}
	defer session.Close()
	sourceFormat, _ := scyllaReturnBindingSnapshotVersions(activation.Restore.Return.Stage.Source.Format)
	target := &mySQLScyllaTarget{candidate: candidate, admin: session, identity: handoff.Stage.TargetIdentitySHA256,
		runs:         versionedRunsRepo(session, cfg.Keyspace, catalogMySQLIssueDispatchVersion),
		handoff:      &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true, returnAuditor: auditorRole, returnRestorer: activation.Restore.Restorer},
		recommission: &scyllaWorkerRecommission{decisionRole: decision.DecisionRole, nextWorkerRole: activation.NextWorkerRole, sourceFormat: sourceFormat}}
	catalog, err := target.loadProjectCutoverCatalogForInstall(ctx)
	if err != nil {
		return err
	}
	if phase != scyllaCutoverInstall && catalog.record.state != catalogApplied ||
		catalog.record.version != 0 && catalog.record.batch != intent.VerifiedPlanSHA256 {
		return errors.New("ScyllaDB runtime cutover requires the journal installed for its exact verified plan")
	}
	target.cutoverCatalog, target.recommission.catalog = &catalog, catalog.recommission
	target.restoreCatalog = &target.recommission.catalog.restore
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, activation.Restore.Return, true); err != nil {
		return err
	}
	if err := target.checkCutoverRoleNames(intent.APIRole, intent.WorkerRole); err != nil {
		return err
	}
	var writer *gocql.Session
	if phase != scyllaCutoverInstall {
		if err := target.checkRecommissionRoleNames(decision.DecisionRole, activation.NextWorkerRole, decisionRole, intent.APIRole, intent.WorkerRole); err != nil {
			return errors.New("ScyllaDB runtime cutover requires distinct maintenance, decision and planned runtime roles")
		}
	}
	if phase == scyllaCutoverDecide {
		cfg.Username, cfg.Password = decisionRole, decisionPassword
		writer, err = OpenConnection(ctx, cfg)
		if err != nil {
			return err
		}
		defer writer.Close()
	}
	target.cutoverMaintenance = &scyllaCutoverMaintenance{phase: phase, decisionRole: decisionRole, writer: writer}
	return target.withVerifiedCutoverPlan(ctx, original, returned, handoff, activation, decision, intent,
		func(ctx context.Context, plan MySQLScyllaCutoverPlan, recheck func(context.Context) error) error {
			return apply(ctx, target, writer, plan, recheck)
		})
}

func (target *mySQLScyllaTarget) withVerifiedCutoverPlan(ctx context.Context, original, returned *sql.DB, handoff MySQLScyllaHandoffIntent,
	activation MySQLScyllaWorkerRecommissionIntent, decision MySQLScyllaWorkerRecommissionDecision, intent MySQLScyllaCutoverIntent,
	apply func(context.Context, MySQLScyllaCutoverPlan, func(context.Context) error) error,
) error {
	baseline, err := newScyllaRecommissionBaseline()
	if err != nil {
		return err
	}
	baseline.format = target.restoreCatalog.sourceFormat
	return target.withRestoreOriginalBaseline(ctx, original, handoff, activation.Restore,
		func(originalUUID string, source []executionstorage.MySQLReverseStageRow, recheckSource func(context.Context) error) error {
			return executionstorage.WithScyllaMySQLRecommissionHistoryEvidence(ctx, returned, activation.Restore.Return,
				activation.Restore.AuthorizationSHA256, activation.Restore.AuditSHA256, originalUUID, source, baseline.capture,
				func(evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheckReturned func(context.Context) error) error {
					recheckFences := func(ctx context.Context) error {
						if err := recheckSource(ctx); err != nil {
							return err
						}
						return recheckReturned(ctx)
					}
					if err := recheckFences(ctx); err != nil {
						return err
					}
					if err := target.checkRoleInventory(ctx); err != nil {
						return err
					}
					predecessor, err := target.readWorkerActivationPlan(ctx, handoff, activation, evidence, baseline, intent.Workload)
					if err != nil {
						return err
					}
					expected := target.recommission.decision(predecessor, activation.VerifiedPlanSHA256)
					if expected != decision {
						return errors.New("ScyllaDB runtime cutover could not reconstruct the verified v28 decision")
					}
					physical, err := target.readCutoverTables(ctx, baseline)
					if err != nil {
						return err
					}
					plan := bindMySQLScyllaCutoverPlan(decision, intent.VerifiedDecisionSHA256, intent.APIRole, intent.WorkerRole,
						intent.Workload, baseline.liveSnapshot, physical, target.cutoverCatalog.release)
					digest, err := hashMySQLScyllaReport(plan)
					if err != nil || digest != intent.VerifiedPlanSHA256 {
						return errors.New("ScyllaDB runtime cutover plan differs from the independently verified SHA-256")
					}
					recheck := func(ctx context.Context) error {
						if err := recheckFences(ctx); err != nil {
							return err
						}
						return target.recheckCutoverSnapshot(ctx, baseline, decision, plan, intent.Workload)
					}
					if err := recheck(ctx); err != nil {
						return err
					}
					if err := apply(ctx, plan, recheck); err != nil {
						return err
					}
					return recheckFences(ctx)
				})
		})
}

func (target *mySQLScyllaTarget) recheckCutoverSnapshot(ctx context.Context, baseline *scyllaRecommissionBaseline,
	decision MySQLScyllaWorkerRecommissionDecision, plan MySQLScyllaCutoverPlan, workload *MySQLScyllaRecommissionWorkload,
) error {
	if err := target.checkRoleInventory(ctx); err != nil {
		return err
	}
	names := make([]string, 0, len(baseline.tables))
	for _, table := range baseline.tables {
		names = append(names, table.name)
	}
	if err := target.checkProjectRestoreSnapshotOffline(ctx, plan.ProjectID, names); err != nil {
		return err
	}
	stored, err := target.readRecommissionRecord(ctx)
	if err != nil {
		return err
	}
	expected, err := json.Marshal(decision)
	if err != nil || !bytes.Equal(stored, expected) {
		return errors.New("ScyllaDB runtime cutover v28 decision changed during maintenance")
	}
	if err := target.checkRecommissionJournal(ctx, expected, false); err != nil {
		return err
	}
	observed, err := target.scanWorkerActivationHistory(ctx, plan.ProjectID, baseline, workload)
	if err != nil {
		return err
	}
	tables, err := target.readCutoverTables(ctx, baseline)
	if err != nil {
		return err
	}
	if observed != baseline.liveSnapshot || !slices.Equal(tables, plan.Tables) {
		return errors.New("ScyllaDB runtime cutover snapshot or table identities changed during maintenance")
	}
	return target.checkRoleInventory(ctx)
}
