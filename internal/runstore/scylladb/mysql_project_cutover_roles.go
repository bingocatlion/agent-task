// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"github.com/gocql/gocql"
)

type scyllaCutoverRolePhase uint8

const (
	scyllaCutoverInstall scyllaCutoverRolePhase = iota + 1
	scyllaCutoverDecide
	scyllaCutoverVerify
)

// Installation uses the DBA connection. The other phases use the independent
// auditor and only the signing phase opens a second, journal-only connection.
func (target *mySQLScyllaTarget) checkCutoverMaintenanceRoles(ctx context.Context, phase scyllaCutoverRolePhase,
	decisionRole string, writer *gocql.Session,
) error {
	state := target.recommission
	if target.admin == nil || state == nil || state.writer != nil || state.worker != nil ||
		phase < scyllaCutoverInstall || phase > scyllaCutoverVerify ||
		(writer != nil) != (phase == scyllaCutoverDecide) || writer == target.admin {
		return errors.New("ScyllaDB runtime cutover requires its isolated maintenance sessions")
	}
	names := []string{state.decisionRole, state.nextWorkerRole}
	if phase != scyllaCutoverInstall || decisionRole != "" {
		names = append(names, decisionRole)
	}
	if err := target.checkRecommissionRoleNames(names...); err != nil {
		return errors.New("ScyllaDB runtime cutover requires a sealed restore and distinct maintenance roles")
	}
	if err := target.checkReturnIngress(ctx); err != nil {
		return err
	}
	checkInventory := func() error {
		rows, err := target.admin.QueryWithContext(ctx, "LIST ROLES").Iter().SliceMap()
		if err != nil || !target.validCutoverMaintenanceInventory(rows, phase, decisionRole) {
			return errors.New("ScyllaDB runtime cutover requires its exact maintenance role inventory")
		}
		return nil
	}
	if err := checkInventory(); err != nil {
		return err
	}
	if err := target.checkReturnAuditorGrants(ctx, target.handoff.returnAuditor); err != nil {
		return err
	}
	if writer != nil {
		// Inspect self grants on the dedicated session. The auditor needs no
		// permission to inspect other roles' grants.
		quoted := `"` + decisionRole + `"`
		memberships, err := writer.QueryWithContext(ctx, "LIST ROLES OF "+quoted).Iter().SliceMap()
		if err != nil || len(memberships) > 1 || len(memberships) == 1 && memberships[0]["role"] != decisionRole {
			return errors.New("ScyllaDB runtime cutover requires a decision role without inheritance")
		}
		grants, err := writer.QueryWithContext(ctx, "LIST ALL PERMISSIONS OF "+quoted).Iter().SliceMap()
		if err != nil || !target.validCutoverDecisionGrants(grants, decisionRole) {
			return errors.New("ScyllaDB runtime cutover requires only SELECT and MODIFY on the v29 decision journal")
		}
	}
	clients := target.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Consistency(gocql.One).Iter()
	var username string
	for clients.Scan(&username) {
		if !target.cutoverMaintenanceClient(phase, decisionRole, username) {
			_ = clients.Close()
			return errors.New("ScyllaDB runtime cutover requires every unrelated CQL client to drain")
		}
	}
	if err := clients.Close(); err != nil {
		return errors.New("ScyllaDB runtime cutover cannot verify CQL client closure")
	}
	return checkInventory()
}

func (target *mySQLScyllaTarget) cutoverMaintenanceClient(phase scyllaCutoverRolePhase, decisionRole, username string) bool {
	return username != "" && (username == target.handoff.returnAuditor ||
		phase == scyllaCutoverInstall && username == target.candidate.Administrator.Username ||
		phase == scyllaCutoverDecide && username == decisionRole)
}

func (target *mySQLScyllaTarget) validCutoverMaintenanceInventory(rows []map[string]any, phase scyllaCutoverRolePhase, decisionRole string) bool {
	h, state := target.handoff, target.recommission
	type flags struct{ super, login bool }
	want := map[string]flags{
		target.candidate.Administrator.Username: {true, phase == scyllaCutoverInstall},
		target.candidate.Stager:                 {}, target.candidate.Reader: {},
		h.runtime: {}, h.returnRestorer: {}, state.nextWorkerRole: {},
		h.returnAuditor: {false, true},
	}
	if phase == scyllaCutoverDecide || phase == scyllaCutoverVerify {
		want[decisionRole] = flags{false, phase == scyllaCutoverDecide}
	}
	for _, row := range rows {
		name, _ := row["role"].(string)
		expected, found := want[name]
		if !found || row["super"] != expected.super || row["login"] != expected.login {
			return false
		}
		delete(want, name)
	}
	// Retired logins may be dropped. The v28 decision role must stay absent,
	// as must both ordinary writers throughout these three offline phases.
	delete(want, h.runtime)
	delete(want, h.returnRestorer)
	delete(want, state.nextWorkerRole)
	if phase == scyllaCutoverVerify {
		delete(want, decisionRole)
	}
	return len(want) == 0
}

func (target *mySQLScyllaTarget) validCutoverDecisionGrants(rows []map[string]any, decisionRole string) bool {
	resource := "<table " + target.candidate.Administrator.Keyspace + "." + scyllaProjectCutoverTable + ">"
	want := map[string]bool{"SELECT": true, "MODIFY": true}
	for _, row := range rows {
		permission, _ := row["permission"].(string)
		if row["role"] != decisionRole || row["resource"] != resource || !want[permission] {
			return false
		}
		delete(want, permission)
	}
	return len(want) == 0
}
