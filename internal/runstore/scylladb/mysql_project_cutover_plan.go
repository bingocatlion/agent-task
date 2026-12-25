// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// MySQLScyllaCutoverPlan binds an offline observation to the proposed ordinary
// API and Worker roles. It does not authorize a writer or change the catalog.
type MySQLScyllaCutoverPlan struct {
	Kind                        string                                      `json:"kind"`
	Version                     int                                         `json:"version"`
	VerifiedDecisionSHA256      string                                      `json:"verifiedDecisionSha256"`
	Catalog                     MySQLScyllaWorkerRecommissionCatalogReceipt `json:"catalog"`
	CutoverRelease              executionstorage.Migration                  `json:"cutoverRelease"`
	ProjectID                   string                                      `json:"projectId"`
	Keyspace                    string                                      `json:"keyspace"`
	OriginalMySQLIdentitySHA256 string                                      `json:"originalMySqlIdentitySha256"`
	ReturnedMySQLIdentitySHA256 string                                      `json:"returnedMySqlIdentitySha256"`
	ScyllaCandidateSHA256       string                                      `json:"scyllaCandidateSha256"`
	APIRole                     string                                      `json:"apiRole"`
	WorkerRole                  string                                      `json:"workerRole"`
	APIGrants                   MySQLScyllaCutoverRoleGrants                `json:"apiGrants"`
	WorkerGrants                MySQLScyllaCutoverRoleGrants                `json:"workerGrants"`
	WorkloadRunID               string                                      `json:"workloadRunId,omitempty"`
	WorkloadFingerprint         string                                      `json:"workloadFingerprint,omitempty"`
	NativeSnapshotSHA256        string                                      `json:"nativeSnapshotSha256"`
	Tables                      []MySQLScyllaCutoverTable                   `json:"tables"`
	RuntimeWriterAuthorized     bool                                        `json:"runtimeWriterAuthorized"`
}

type MySQLScyllaCutoverTable struct {
	Name string     `json:"name"`
	ID   gocql.UUID `json:"id"`
}

// PlanMySQLScyllaCutover reuses the v28 activation checks without publishing
// a heartbeat. Both proposed roles must still be absent, even as locked roles.
func PlanMySQLScyllaCutover(ctx context.Context, candidate MySQLScyllaCandidate,
	auditorRole, auditorPassword, workerPassword string, original, returned *sql.DB,
	verifiedDecisionSHA256, apiRole, workerRole string, workload *MySQLScyllaRecommissionWorkload,
) (MySQLScyllaCutoverPlan, error) {
	var zero, result MySQLScyllaCutoverPlan
	if err := validateScyllaWorkerActivation(auditorPassword, workerPassword, original, returned, verifiedDecisionSHA256); err != nil {
		return zero, err
	}
	if candidate.Administrator.Password != "" || !mySQLStageRolePattern.MatchString(auditorRole) {
		return zero, errors.New("ScyllaDB cutover planning requires only the bound auditor and commissioned Worker credentials")
	}
	if err := candidate.validateIdentity(); err != nil {
		return zero, err
	}
	if workload != nil {
		approved := *workload
		if err := approved.Validate(); err != nil {
			return zero, err
		}
		workload = &approved
	}
	decision, handoff, intent, err := loadScyllaRecommissionStartup(ctx, candidate, auditorRole, auditorPassword, verifiedDecisionSHA256)
	if err != nil {
		return zero, err
	}
	if handoff.Stage.ReportHistory {
		return zero, errors.New("ScyllaDB runtime cutover requires the native Issue history format")
	}
	target, err := openScyllaWorkerActivationTarget(ctx, candidate, auditorPassword, workerPassword, handoff, intent, decision.DecisionRole)
	if err != nil {
		return zero, err
	}
	defer target.admin.Close()
	defer target.recommission.worker.Close()
	if err := target.checkCutoverRoleNames(apiRole, workerRole); err != nil {
		return zero, err
	}
	_, err = target.verifyScyllaWorkerActivation(ctx, original, returned, handoff, intent, verifiedDecisionSHA256, workload,
		func(ctx context.Context, baseline *scyllaRecommissionBaseline) error {
			tables, err := target.readCutoverTables(ctx, baseline)
			if err != nil {
				return err
			}
			catalog, err := target.loadProjectCutoverCatalog(ctx)
			if err != nil {
				return err
			}
			release, err := catalog.plannedRelease(target.recommission.catalog)
			if err != nil {
				return err
			}
			names := make([]string, 0, len(baseline.tables))
			for _, table := range baseline.tables {
				names = append(names, table.name)
			}
			// Recheck the sealed inventory, journal identities and absence of
			// live engines after reading the physical table list under both locks.
			if err := target.checkProjectRestoreSnapshotOffline(ctx, handoff.Stage.ProjectID, names); err != nil {
				return err
			}
			if err := target.checkRoleInventory(ctx); err != nil {
				return err
			}
			finalTables, err := target.readCutoverTables(ctx, baseline)
			if err != nil {
				return err
			}
			if !slices.Equal(tables, finalTables) {
				return errors.New("ScyllaDB cutover physical table identities changed while planning")
			}
			result = bindMySQLScyllaCutoverPlan(decision, verifiedDecisionSHA256, apiRole, workerRole, workload, baseline.liveSnapshot, tables, release)
			return nil
		})
	if err != nil {
		return zero, err
	}
	return result, nil
}

func (target *mySQLScyllaTarget) checkCutoverRoleNames(apiRole, workerRole string) error {
	state := target.recommission
	if err := target.checkRecommissionRoleNames(state.decisionRole, state.nextWorkerRole, apiRole, workerRole); err != nil {
		return errors.New("ScyllaDB cutover requires fresh, distinct API and Worker roles separate from all prior roles")
	}
	return nil
}

func bindMySQLScyllaCutoverPlan(decision MySQLScyllaWorkerRecommissionDecision, verifiedDecisionSHA256, apiRole, workerRole string,
	workload *MySQLScyllaRecommissionWorkload, snapshot reverseSourceSnapshot, tables []MySQLScyllaCutoverTable, release executionstorage.Migration,
) MySQLScyllaCutoverPlan {
	binding := decision.Plan.Restore.Binding
	apiGrants, workerGrants := mysqlScyllaCutoverGrants(binding.Source.Keyspace)
	result := MySQLScyllaCutoverPlan{
		Kind: "scylladb-mysql-cutover-plan", Version: 1,
		VerifiedDecisionSHA256: verifiedDecisionSHA256, Catalog: decision.Catalog, CutoverRelease: release,
		ProjectID: binding.Source.ProjectID, Keyspace: binding.Source.Keyspace,
		OriginalMySQLIdentitySHA256: binding.Source.OriginalMySQLIdentitySHA256,
		ReturnedMySQLIdentitySHA256: binding.CandidateIdentitySHA256,
		ScyllaCandidateSHA256:       binding.Source.ScyllaCandidateSHA256,
		APIRole:                     apiRole, WorkerRole: workerRole, APIGrants: apiGrants, WorkerGrants: workerGrants,
		NativeSnapshotSHA256: snapshot.digest, Tables: tables,
		RuntimeWriterAuthorized: false,
	}
	if workload != nil {
		result.WorkloadRunID, result.WorkloadFingerprint = workload.RunID, workload.Fingerprint
	}
	return result
}

func (target *mySQLScyllaTarget) readCutoverTables(ctx context.Context, baseline *scyllaRecommissionBaseline) ([]MySQLScyllaCutoverTable, error) {
	current, err := target.cutoverTableInventory(ctx)
	if err != nil {
		return nil, err
	}
	return baseline.matchCutoverTables(target.recommission.catalog, current)
}

func (target *mySQLScyllaTarget) cutoverTableInventory(ctx context.Context) ([]MySQLScyllaCutoverTable, error) {
	const query = "SELECT table_name,id FROM system_schema.tables WHERE keyspace_name=?"
	rows := target.admin.QueryWithContext(ctx, query, target.candidate.Administrator.Keyspace).Consistency(gocql.One).Iter()
	var current []MySQLScyllaCutoverTable
	var row MySQLScyllaCutoverTable
	var cutoverID gocql.UUID
	for rows.Scan(&row.Name, &row.ID) {
		if row.Name == scyllaProjectCutoverTable && target.cutoverCatalog != nil {
			if cutoverID != (gocql.UUID{}) || row.ID == (gocql.UUID{}) || row.ID != target.cutoverCatalog.tableID {
				return nil, errors.Join(errors.New("ScyllaDB cutover found a different v29 journal table"), rows.Close())
			}
			cutoverID = row.ID
			continue
		}
		current = append(current, row)
	}
	if err := rows.Close(); err != nil {
		return nil, errors.New("ScyllaDB cutover could not read the physical table identities")
	}
	if target.cutoverCatalog != nil && cutoverID != target.cutoverCatalog.tableID {
		return nil, errors.New("ScyllaDB cutover could not verify the v29 journal identity")
	}
	return current, nil
}

// The live v26 projection excludes both journals. Bind their independently
// audited IDs too, and never depend on the schema query's iteration order.
func (b *scyllaRecommissionBaseline) matchCutoverTables(catalog scyllaProjectRecommissionCatalog, current []MySQLScyllaCutoverTable) ([]MySQLScyllaCutoverTable, error) {
	if !b.sealed || !validMySQLHistorySHA256(b.liveSnapshot.digest) || len(b.tableIDs) != len(b.tables) || len(current) != len(b.tables)+2 {
		return nil, errors.New("ScyllaDB cutover requires the complete verified native catalog and both journals")
	}
	expected := make(map[string]gocql.UUID, len(current))
	for _, table := range b.tables {
		expected[table.name] = b.tableIDs[table.name]
	}
	expected[scyllaProjectRestoreTable] = catalog.restore.tableID
	expected[scyllaProjectRecommissionTable] = catalog.tableID
	seen := make(map[gocql.UUID]bool, len(current))
	for _, table := range current {
		if table.ID == (gocql.UUID{}) || table.ID != expected[table.Name] || seen[table.ID] {
			return nil, errors.New("ScyllaDB cutover found a changed, unexpected or duplicate physical table identity")
		}
		seen[table.ID] = true
	}
	slices.SortFunc(current, func(a, b MySQLScyllaCutoverTable) int { return strings.Compare(a.Name, b.Name) })
	return current, nil
}
