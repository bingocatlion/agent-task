// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"

	"github.com/gocql/gocql"
)

func (target *mySQLScyllaTarget) checkRecommissionRoleNames(extra ...string) error {
	h := target.handoff
	if h == nil || !h.retiredRuntime || h.restorerWritable || h.restoreInstalling {
		return errors.New("ScyllaDB Worker recommission requires a sealed restore")
	}
	roles := append([]string{target.candidate.Administrator.Username, target.candidate.Stager, target.candidate.Reader,
		h.runtime, h.returnAuditor, h.returnRestorer}, extra...)
	for i, name := range roles {
		if !mySQLStageRolePattern.MatchString(name) || slices.Contains(roles[:i], name) {
			return errors.New("ScyllaDB Worker recommission requires distinct bound roles and fresh decision and Worker names")
		}
	}
	return nil
}

func (target *mySQLScyllaTarget) checkRecommissionDecisionRoleName(decisionRole, nextWorkerRole string) error {
	return target.checkRecommissionRoleNames(decisionRole, nextWorkerRole)
}

// Independent verification is auditor-only. Both the temporary decision
// role and the proposed Worker must be absent, even as locked roles.
func (target *mySQLScyllaTarget) checkRecommissionOfflineRoles(ctx context.Context, nextWorkerRole string) error {
	if err := target.checkRecommissionRoleNames(nextWorkerRole); err != nil {
		return err
	}
	return target.checkReturnAuditor(ctx)
}

func (target *mySQLScyllaTarget) checkRecommissionRoles(ctx context.Context, writer *gocql.Session, decisionRole, nextWorkerRole string) error {
	if err := target.checkRecommissionDecisionRoleName(decisionRole, nextWorkerRole); err != nil {
		return err
	}
	if writer == nil || writer == target.admin {
		return errors.New("ScyllaDB Worker recommission requires an independent decision session")
	}
	return target.checkRecommissionActiveRole(ctx, writer, decisionRole, "decision", target.validRecommissionGrants,
		"ScyllaDB Worker recommission requires only SELECT and MODIFY on the decision table")
}

// The temporary decision writer and the commissioned Worker are mutually
// exclusive. Both require the same sealed inventory and client isolation,
// but their self-reported grants are checked against different allowlists.
func (target *mySQLScyllaTarget) checkRecommissionActiveRole(ctx context.Context, writer *gocql.Session,
	activeRole, kind string, validGrants func([]map[string]any, string) bool, grantError string,
) error {
	if err := target.checkReturnIngress(ctx); err != nil {
		return err
	}
	checkInventory := func() error {
		rows, err := target.admin.QueryWithContext(ctx, "LIST ROLES").Iter().SliceMap()
		if err != nil || !target.validRecommissionInventory(rows, activeRole) {
			return errors.New("ScyllaDB Worker recommission requires the sealed inventory with only auditor and " + kind + " logins active")
		}
		return nil
	}
	if err := checkInventory(); err != nil {
		return err
	}
	auditor := target.handoff.returnAuditor
	if err := target.checkReturnAuditorGrants(ctx, auditor); err != nil {
		return err
	}
	// DESCRIBE on all roles is sufficient for inventory. Ask the writer for
	// its own grants, without adding permission-inspection rights to either login.
	quoted := `"` + activeRole + `"`
	memberships, err := writer.QueryWithContext(ctx, "LIST ROLES OF "+quoted).Iter().SliceMap()
	if err != nil || len(memberships) > 1 || len(memberships) == 1 && memberships[0]["role"] != activeRole {
		return errors.New("ScyllaDB Worker recommission cannot verify a " + kind + " role without inheritance")
	}
	grants, err := writer.QueryWithContext(ctx, "LIST ALL PERMISSIONS OF "+quoted).Iter().SliceMap()
	if err != nil || !validGrants(grants, activeRole) {
		return errors.New(grantError)
	}

	clients := target.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Consistency(gocql.One).Iter()
	var username string
	for clients.Scan(&username) {
		if username != auditor && username != activeRole {
			return errors.Join(errors.New("ScyllaDB Worker recommission requires every unrelated CQL client to drain"), clients.Close())
		}
	}
	if err := clients.Close(); err != nil {
		return errors.New("ScyllaDB Worker recommission cannot verify CQL client closure")
	}
	return checkInventory()
}

func (target *mySQLScyllaTarget) validRecommissionInventory(rows []map[string]any, activeRole string) bool {
	h := target.handoff
	type flags struct{ super, login bool }
	want := map[string]flags{
		target.candidate.Administrator.Username: {true, false},
		target.candidate.Stager:                 {}, target.candidate.Reader: {},
		h.runtime: {}, h.returnRestorer: {},
		h.returnAuditor: {false, true}, activeRole: {false, true},
	}
	for _, row := range rows {
		name, _ := row["role"].(string)
		expected, found := want[name]
		if !found || row["super"] != expected.super || row["login"] != expected.login {
			return false
		}
		delete(want, name)
	}
	// Only the retired Worker and the sealed restorer may already be dropped.
	delete(want, h.runtime)
	delete(want, h.returnRestorer)
	return len(want) == 0
}

func (target *mySQLScyllaTarget) validRecommissionGrants(rows []map[string]any, decisionRole string) bool {
	resource := "<table " + target.candidate.Administrator.Keyspace + "." + scyllaProjectRecommissionTable + ">"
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
