// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"

	"github.com/gocql/gocql"
)

func (target *mySQLScyllaTarget) checkCutoverRuntimeRoles(ctx context.Context, runtime *gocql.Session,
	decision MySQLScyllaCutoverDecision, auditorRole, service string, catalogVersion int,
) error {
	state, plan := target.recommission, decision.Plan
	if state == nil || state.writer != nil || state.worker != nil || target.handoff == nil ||
		target.handoff.returnAuditor != auditorRole || target.admin == nil || runtime == nil || runtime == target.admin {
		return errors.New("ScyllaDB runtime cutover requires independent bound auditor and runtime sessions")
	}
	if err := target.checkRecommissionRoleNames(state.decisionRole, state.nextWorkerRole, decision.DecisionRole,
		plan.APIRole, plan.WorkerRole); err != nil {
		return err
	}
	keyspace := target.candidate.Administrator.Keyspace
	api, worker := mysqlScyllaCutoverGrants(keyspace)
	if !decision.RuntimeWriterAuthorized || plan.RuntimeWriterAuthorized || plan.Keyspace != keyspace ||
		plan.APIGrants.SelectKeyspace != keyspace || plan.WorkerGrants.SelectKeyspace != keyspace ||
		!slices.Equal(plan.APIGrants.ModifyTables, api.ModifyTables) || !slices.Equal(plan.WorkerGrants.ModifyTables, worker.ModifyTables) {
		return errors.New("ScyllaDB runtime cutover requires the authorized candidate and exact API and Worker grant plans")
	}
	var role string
	var expected MySQLScyllaCutoverRoleGrants
	switch service {
	case "api":
		role, expected = plan.APIRole, api
		if catalogVersion >= scyllaCutoverBusinessScopeVersion {
			expected.ModifyTables = append(expected.ModifyTables, businessDomainTable, businessDomainHistoryTable,
				businessDomainProjectCandidatesTable, businessReportProjectTable, businessReportIssueTable)
		}
		if catalogVersion >= scyllaCutoverInsightVersion {
			expected.ModifyTables = append(expected.ModifyTables, insightSourceTable, insightSourceHashTable,
				insightSourceProjectTable, insightProjectSourceTable)
		}
		if catalogVersion >= scyllaCutoverNativeReportVersion {
			expected.ModifyTables = append(expected.ModifyTables, nativeMRCandidateTable, businessReportRunTable)
		}
		if catalogVersion == scyllaCutoverRunFamilyVersion {
			expected.ModifyTables = append(expected.ModifyTables, workflowReferenceFenceTable, runFamilyTable)
		}
	case "worker":
		role, expected = plan.WorkerRole, worker
		if catalogVersion >= scyllaCutoverNativeReportVersion {
			expected.ModifyTables = append(expected.ModifyTables, nativeMRCandidateTable, businessReportRunTable,
				nativeMRObservationTable, nativeMRTrackerTable)
		}
		if catalogVersion == scyllaCutoverRunFamilyVersion {
			expected.ModifyTables = append(expected.ModifyTables, workflowReferenceFenceTable, runFamilyTable, runFamilyChildrenTable)
		}
	default:
		return errors.New("ScyllaDB runtime cutover supports only API and Worker sessions")
	}
	if err := target.checkReturnIngress(ctx); err != nil {
		return err
	}
	checkInventory := func() error {
		rows, err := target.admin.QueryWithContext(ctx, "LIST ROLES").Iter().SliceMap()
		if err != nil || !target.validCutoverRuntimeInventory(rows, decision) {
			return errors.New("ScyllaDB runtime cutover requires only the auditor and both authorized runtime logins")
		}
		return nil
	}
	if err := checkInventory(); err != nil {
		return err
	}
	if err := target.checkReturnAuditorGrants(ctx, auditorRole); err != nil {
		return err
	}
	// Each process inspects its own grants without giving the auditor access
	// to other roles' permissions or loading the peer service's credentials.
	quoted := `"` + role + `"`
	memberships, err := runtime.QueryWithContext(ctx, "LIST ROLES OF "+quoted).Iter().SliceMap()
	if err != nil || len(memberships) > 1 || len(memberships) == 1 && memberships[0]["role"] != role {
		return errors.New("ScyllaDB runtime cutover requires a runtime role without inheritance")
	}
	grants, err := runtime.QueryWithContext(ctx, "LIST ALL PERMISSIONS OF "+quoted).Iter().SliceMap()
	if err != nil || !validCutoverRuntimeGrants(grants, role, expected) {
		return errors.New("ScyllaDB runtime cutover requires only candidate SELECT and the exact service table MODIFY grants")
	}
	clients := target.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Consistency(gocql.One).Iter()
	var username string
	for clients.Scan(&username) {
		if !target.cutoverRuntimeClient(plan, username) {
			_ = clients.Close()
			return errors.New("ScyllaDB runtime cutover found an unrelated CQL client")
		}
	}
	if err := clients.Close(); err != nil {
		return errors.New("ScyllaDB runtime cutover cannot verify active CQL clients")
	}
	return checkInventory()
}

func (target *mySQLScyllaTarget) cutoverRuntimeClient(plan MySQLScyllaCutoverPlan, username string) bool {
	return username != "" && (username == target.handoff.returnAuditor || username == plan.APIRole || username == plan.WorkerRole)
}

// The sealed verification inventory persists after authorization, with
// exactly two additional logins. Both must exist even on a single restart.
func (target *mySQLScyllaTarget) validCutoverRuntimeInventory(rows []map[string]any, decision MySQLScyllaCutoverDecision) bool {
	required := map[string]bool{decision.Plan.APIRole: true, decision.Plan.WorkerRole: true}
	maintenance := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		name, _ := row["role"].(string)
		if required[name] {
			if row["super"] != false || row["login"] != true {
				return false
			}
			delete(required, name)
			continue
		}
		maintenance = append(maintenance, row)
	}
	return len(required) == 0 && target.validCutoverMaintenanceInventory(maintenance, scyllaCutoverVerify, decision.DecisionRole)
}

func validCutoverRuntimeGrants(rows []map[string]any, role string, expected MySQLScyllaCutoverRoleGrants) bool {
	want := map[string]string{"<keyspace " + expected.SelectKeyspace + ">": "SELECT"}
	for _, table := range expected.ModifyTables {
		want["<table "+expected.SelectKeyspace+"."+table+">"] = "MODIFY"
	}
	for _, row := range rows {
		resource, _ := row["resource"].(string)
		permission, found := want[resource]
		if !found || row["role"] != role || row["permission"] != permission {
			return false
		}
		delete(want, resource)
	}
	return len(want) == 0
}
