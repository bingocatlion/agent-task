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

const scyllaRecommissionDecisionScope = "isolated-native-issue-worker-recommission"

type MySQLScyllaWorkerRecommissionIntent struct {
	Restore               MySQLScyllaProjectRestoreIntent
	NextWorkerRole        string
	VerifiedRestoreSHA256 string
	VerifiedPlanSHA256    string
}

type MySQLScyllaWorkerRecommissionCatalogReceipt struct {
	Kind       string     `json:"kind"`
	Version    int        `json:"version"`
	Release    string     `json:"releaseSha256"`
	JournalID  gocql.UUID `json:"journalId"`
	PlanSHA256 string     `json:"verifiedPlanSha256"`
}

type MySQLScyllaWorkerRecommissionDecision struct {
	Kind                    string                                      `json:"kind"`
	Version                 int                                         `json:"version"`
	Catalog                 MySQLScyllaWorkerRecommissionCatalogReceipt `json:"catalog"`
	Plan                    MySQLScyllaWorkerRecommissionPlan           `json:"plan"`
	DecisionRole            string                                      `json:"decisionRole"`
	RuntimeWriterAuthorized bool                                        `json:"runtimeWriterAuthorized"`
}

type scyllaWorkerRecommission struct {
	catalog        scyllaProjectRecommissionCatalog
	sourceFormat   int
	writer         *gocql.Session
	worker         *gocql.Session
	decisionRole   string
	nextWorkerRole string
}

// InstallMySQLScyllaWorkerRecommissionCatalog applies the separate authority
// journal while the completed restore and both MySQL writer fences are pinned.
func InstallMySQLScyllaWorkerRecommissionCatalog(ctx context.Context, candidate MySQLScyllaCandidate,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, intent MySQLScyllaWorkerRecommissionIntent,
) (MySQLScyllaWorkerRecommissionCatalogReceipt, error) {
	var zero MySQLScyllaWorkerRecommissionCatalogReceipt
	if candidate.Administrator.Password == "" || original == nil || returned == nil {
		return zero, errors.New("ScyllaDB Worker recommission catalog requires isolated administrator credentials and both frozen MySQL stores")
	}
	target, err := openWorkerRecommissionTarget(ctx, candidate, candidate.Administrator, handoff, intent, true)
	if err != nil {
		return zero, err
	}
	defer target.admin.Close()
	var catalog scyllaProjectRecommissionCatalog
	err = target.withScyllaProjectRestoreEvidence(ctx, original, returned, handoff, intent.Restore,
		func(evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheck func(context.Context) error) error {
			catalog, err = target.installProjectRecommissionCatalog(ctx, func(ctx context.Context, current scyllaProjectRecommissionCatalog) error {
				target.recommission.catalog = current
				target.restoreCatalog = &target.recommission.catalog.restore
				_, err := target.verifyWorkerRecommissionPlan(ctx, handoff, intent, evidence, recheck)
				return err
			})
			return err
		})
	if err != nil {
		return zero, err
	}
	return catalog.recommissionReceipt(intent.VerifiedPlanSHA256), nil
}

// DecideMySQLScyllaWorkerRecommission commits when decisionPassword is supplied.
// With no password it verifies the decision after the control writer is retired
// and before the new Worker role is enabled.
func DecideMySQLScyllaWorkerRecommission(ctx context.Context, candidate MySQLScyllaCandidate, auditorPassword string,
	original, returned *sql.DB, handoff MySQLScyllaHandoffIntent, intent MySQLScyllaWorkerRecommissionIntent,
	decisionRole, decisionPassword string,
) (MySQLScyllaWorkerRecommissionDecision, error) {
	var zero, result MySQLScyllaWorkerRecommissionDecision
	if auditorPassword == "" || original == nil || returned == nil {
		return zero, errors.New("ScyllaDB Worker recommission requires its auditor and both frozen MySQL stores")
	}
	cfg := candidate.Administrator
	cfg.Username, cfg.Password = intent.Restore.Return.ScyllaAuditor, auditorPassword
	target, err := openWorkerRecommissionTarget(ctx, candidate, cfg, handoff, intent, false)
	if err != nil {
		return zero, err
	}
	defer target.admin.Close()
	if err := target.checkRecommissionDecisionRoleName(decisionRole, intent.NextWorkerRole); err != nil {
		return zero, err
	}
	state := target.recommission
	state.decisionRole = decisionRole
	if decisionPassword != "" {
		cfg.Username, cfg.Password = decisionRole, decisionPassword
		state.writer, err = OpenConnection(ctx, cfg)
		if err != nil {
			return zero, err
		}
		defer state.writer.Close()
	}
	err = target.withScyllaProjectRestoreEvidence(ctx, original, returned, handoff, intent.Restore,
		func(evidence executionstorage.ScyllaMySQLRestoreProjectEvidence, recheck func(context.Context) error) error {
			if err := recheck(ctx); err != nil {
				return err
			}
			if err := target.checkRoleInventory(ctx); err != nil {
				return err
			}
			// Resolve a prior accepted attempt under the same fences before
			// checking the sealed keyspace for unfinished proposals.
			if _, err := target.readRecommissionRecord(ctx); err != nil {
				return err
			}
			plan, err := target.verifyWorkerRecommissionPlan(ctx, handoff, intent, evidence, recheck)
			if err != nil {
				return err
			}
			decision := state.decision(plan, intent.VerifiedPlanSHA256)
			if err := target.confirmWorkerRecommissionDecision(ctx, decision, recheck); err != nil {
				return err
			}
			result = decision
			return nil
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (state *scyllaWorkerRecommission) decision(plan MySQLScyllaWorkerRecommissionPlan, planSHA string) MySQLScyllaWorkerRecommissionDecision {
	return MySQLScyllaWorkerRecommissionDecision{
		Kind: "scylladb-mysql-worker-recommission-authorized", Version: 1,
		Catalog: state.catalog.recommissionReceipt(planSHA), Plan: plan,
		DecisionRole: state.decisionRole, RuntimeWriterAuthorized: true,
	}
}

func openWorkerRecommissionTarget(ctx context.Context, candidate MySQLScyllaCandidate, cfg ConnectionConfig,
	handoff MySQLScyllaHandoffIntent, intent MySQLScyllaWorkerRecommissionIntent, installing bool,
) (*mySQLScyllaTarget, error) {
	if err := validateScyllaWorkerRecommissionPlan(candidate, handoff, intent.Restore, intent.NextWorkerRole, intent.VerifiedRestoreSHA256); err != nil {
		return nil, err
	}
	if err := validateMySQLScyllaReturnIntent(candidate, handoff, intent.Restore.Return); err != nil {
		return nil, err
	}
	if !validScyllaProjectRestoreIntent(candidate, handoff, intent.Restore) || !validMySQLHistorySHA256(intent.VerifiedPlanSHA256) {
		return nil, errors.New("ScyllaDB Worker recommission requires the exact restore intent and independently verified plan SHA-256")
	}
	connection, err := OpenConnection(ctx, cfg)
	if err != nil {
		return nil, err
	}
	sourceFormat, _ := scyllaReturnBindingSnapshotVersions(intent.Restore.Return.Stage.Source.Format)
	target := &mySQLScyllaTarget{candidate: candidate, admin: connection, identity: handoff.Stage.TargetIdentitySHA256,
		runs: versionedRunsRepo(connection, cfg.Keyspace, catalogMySQLIssueDispatchVersion),
		handoff: &mySQLScyllaHandoffRoles{runtime: handoff.RuntimeRole, retiredRuntime: true,
			returnAuditor: intent.Restore.Return.ScyllaAuditor, returnRestorer: intent.Restore.Restorer, restoreInstalling: installing},
		recommission: &scyllaWorkerRecommission{nextWorkerRole: intent.NextWorkerRole, sourceFormat: sourceFormat}}
	catalog, err := target.loadProjectRecommissionCatalog(ctx, installing)
	if err != nil {
		connection.Close()
		return nil, err
	}
	target.recommission.catalog = catalog
	target.restoreCatalog = &target.recommission.catalog.restore
	if err := target.expectMySQLScyllaReturnBinding(ctx, handoff, intent.Restore.Return, true); err != nil {
		connection.Close()
		return nil, err
	}
	return target, nil
}

func (catalog scyllaProjectRecommissionCatalog) recommissionReceipt(planSHA string) MySQLScyllaWorkerRecommissionCatalogReceipt {
	return MySQLScyllaWorkerRecommissionCatalogReceipt{Kind: "scylladb-mysql-worker-recommission-catalog", Version: catalog.record.version,
		Release: catalog.record.digest, JournalID: catalog.tableID, PlanSHA256: planSHA}
}

func (target *mySQLScyllaTarget) verifyWorkerRecommissionPlan(ctx context.Context, handoff MySQLScyllaHandoffIntent,
	intent MySQLScyllaWorkerRecommissionIntent, evidence executionstorage.ScyllaMySQLRestoreProjectEvidence,
	recheck func(context.Context) error,
) (MySQLScyllaWorkerRecommissionPlan, error) {
	var zero MySQLScyllaWorkerRecommissionPlan
	receipt, err := target.restoreMySQLProject(ctx, nil, intent.Restore, evidence, func(ctx context.Context) error {
		if err := recheck(ctx); err != nil {
			return err
		}
		return target.checkRoleInventory(ctx)
	})
	if err != nil {
		return zero, err
	}
	plan, err := bindMySQLScyllaWorkerRecommission(handoff, receipt, intent.NextWorkerRole, intent.VerifiedRestoreSHA256)
	if err != nil {
		return zero, err
	}
	digest, err := hashMySQLScyllaReport(plan)
	if err != nil || digest != intent.VerifiedPlanSHA256 {
		return zero, errors.New("ScyllaDB Worker recommission plan differs from the approved SHA-256")
	}
	return plan, nil
}

func (target *mySQLScyllaTarget) confirmWorkerRecommissionDecision(ctx context.Context, decision MySQLScyllaWorkerRecommissionDecision,
	recheck func(context.Context) error,
) error {
	raw, err := json.Marshal(decision)
	if err != nil {
		return err
	}
	existing, err := target.readRecommissionRecord(ctx)
	if err != nil {
		return err
	}
	if len(existing) == 0 && target.recommission.writer != nil {
		if err := target.checkRecommissionJournal(ctx, raw, true); err != nil {
			return err
		}
		if err := recheck(ctx); err != nil {
			return err
		}
		if err := target.checkRoleInventory(ctx); err != nil {
			return err
		}
		db := catalogDB{session: target.recommission.writer, keyspace: target.candidate.Administrator.Keyspace}
		query := "INSERT INTO " + target.recommissionJournalTable() + " (scope,receipt) VALUES (?,?) IF NOT EXISTS"
		_, writeErr := db.catalogLWT(ctx, query, scyllaRecommissionDecisionScope, raw)
		check, cancel := context.WithTimeout(context.WithoutCancel(ctx), commandTimeout)
		defer cancel()
		existing, err = target.readRecommissionRecord(check)
		if err != nil || len(existing) == 0 && writeErr != nil {
			return ErrRunCommitUnknown
		}
	}
	if len(existing) == 0 || !bytes.Equal(existing, raw) {
		return errors.New("ScyllaDB Worker recommission requires its exact immutable terminal decision")
	}
	if err := target.checkRecommissionJournal(ctx, existing, false); err != nil {
		return err
	}
	current, err := target.loadProjectRecommissionCatalog(ctx, false)
	if err != nil || current != target.recommission.catalog {
		return errors.New("ScyllaDB Worker recommission catalog changed while confirming its terminal decision")
	}
	if err := recheck(ctx); err != nil {
		return err
	}
	return target.checkRoleInventory(ctx)
}

func (target *mySQLScyllaTarget) readRecommissionRecord(ctx context.Context) ([]byte, error) {
	var raw []byte
	err := target.runs.query(ctx, "SELECT receipt FROM "+target.recommissionJournalTable()+" WHERE scope=?", scyllaRecommissionDecisionScope).
		Consistency(gocql.LocalSerial).Scan(&raw)
	if errors.Is(err, gocql.ErrNotFound) {
		return nil, nil
	}
	if err != nil || len(raw) == 0 || len(raw) > maxRunGraphBytes {
		return nil, errors.New("ScyllaDB Worker recommission could not read its exact terminal decision")
	}
	return raw, nil
}

func (target *mySQLScyllaTarget) checkRecommissionJournal(ctx context.Context, expected []byte, allowEmpty bool) error {
	rows := target.runs.query(ctx, "SELECT scope,receipt,TTL(receipt) FROM "+target.recommissionJournalTable()+" LIMIT 2").
		Consistency(gocql.LocalQuorum).Iter()
	var scope string
	var raw []byte
	var ttl reverseSourceCell
	found := rows.Scan(&scope, &raw, &ttl)
	match := !found && allowEmpty || found && scope == scyllaRecommissionDecisionScope &&
		bytes.Equal(raw, expected) && ttl.data == nil && !rows.Scan(&scope, &raw, &ttl)
	if err := rows.Close(); err != nil || !match {
		return errors.New("ScyllaDB Worker recommission journal has missing, extra, changed or TTL-managed records")
	}
	return nil
}
