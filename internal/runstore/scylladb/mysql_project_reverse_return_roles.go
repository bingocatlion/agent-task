// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"github.com/gocql/gocql"
)

// The permitted auditor activity is limited to reading the sealed execution
// keyspace, inspecting login roles and inspecting offline native metadata.
func (target *mySQLScyllaTarget) checkReturnAuditor(ctx context.Context) error {
	auditor := target.handoff.returnAuditor
	if err := target.checkReturnIngress(ctx); err != nil {
		return err
	}
	if err := target.checkReturnClosedRoles(ctx, auditor); err != nil {
		return err
	}
	if err := target.checkReturnAuditorGrants(ctx, auditor); err != nil {
		return err
	}
	clients := target.admin.QueryWithContext(ctx, "SELECT username FROM system.clients").Consistency(gocql.One).Iter()
	var username string
	for clients.Scan(&username) {
		if username != auditor && !(target.handoff.restorerWritable && username == target.handoff.returnRestorer) &&
			!(target.handoff.restoreInstalling && username == target.candidate.Administrator.Username) {
			return errors.Join(errors.New("ScyllaDB reverse handoff requires every non-auditor CQL client, including the DBA, to drain"), clients.Close())
		}
	}
	if err := clients.Close(); err != nil {
		return errors.New("ScyllaDB reverse handoff cannot prove its CQL clients drained")
	}
	return target.checkReturnClosedRoles(ctx, auditor)
}

func (target *mySQLScyllaTarget) checkReturnIngress(ctx context.Context) error {
	for name, exact := range map[string]string{
		"maintenance_socket": `"ignore"`, "alternator_port": "0", "alternator_https_port": "0",
		"permissions_validity_in_ms": "0",
	} {
		var value string
		if err := target.admin.QueryWithContext(ctx, "SELECT value FROM system.config WHERE name=?", name).
			Consistency(gocql.One).Scan(&value); err != nil || value != exact {
			return errors.New("ScyllaDB reverse handoff requires the maintenance socket, alternate data APIs and permission cache disabled")
		}
	}
	return nil
}

func (target *mySQLScyllaTarget) checkReturnClosedRoles(ctx context.Context, auditor string) error {
	candidate := target.candidate
	type flags struct{ super, login bool }
	roles := map[string]flags{
		candidate.Administrator.Username: {true, target.handoff.restoreInstalling}, candidate.Stager: {false, false}, candidate.Reader: {false, false},
		target.handoff.runtime: {false, false}, auditor: {false, true},
	}
	if role := target.handoff.returnRestorer; role != "" {
		roles[role] = flags{false, target.handoff.restorerWritable}
	}
	rows := target.admin.QueryWithContext(ctx, "LIST ROLES").Iter()
	for row := map[string]any{}; rows.MapScan(row); row = map[string]any{} {
		name, _ := row["role"].(string)
		super, validSuper := row["super"].(bool)
		login, validLogin := row["login"].(bool)
		want, found := roles[name]
		if !found || !validSuper || !validLogin || super != want.super || login != want.login {
			return errors.Join(errors.New("ScyllaDB reverse handoff requires the exact role inventory and all non-auditor logins disabled"), rows.Close())
		}
		delete(roles, name)
	}
	delete(roles, target.handoff.runtime) // The sealed Worker role may already be dropped.
	if !target.handoff.restorerWritable {
		delete(roles, target.handoff.returnRestorer) // The restore login may be locked or dropped after application.
	}
	if err := rows.Close(); err != nil || len(roles) != 0 {
		return errors.New("ScyllaDB reverse handoff could not prove the complete durable role closure")
	}
	return nil
}

func (target *mySQLScyllaTarget) checkReturnAuditorGrants(ctx context.Context, auditor string) error {
	role := `"` + auditor + `"`
	memberships := target.admin.QueryWithContext(ctx, "LIST ROLES OF "+role).Iter()
	for row := map[string]any{}; memberships.MapScan(row); row = map[string]any{} {
		if name, _ := row["role"].(string); name != auditor {
			return errors.Join(errors.New("ScyllaDB reverse handoff auditor inherits a role"), memberships.Close())
		}
	}
	if err := memberships.Close(); err != nil {
		return errors.New("ScyllaDB reverse handoff could not verify auditor role inheritance")
	}

	want := map[string]string{"<all roles>": "DESCRIBE", "<keyspace " + target.candidate.Administrator.Keyspace + ">": "SELECT"}
	metadata := map[string]bool{"<table system.config>": true, "<table system.clients>": true,
		"<table system.batchlog>": true, "<table system.paxos>": true}
	rows := target.admin.QueryWithContext(ctx, "LIST ALL PERMISSIONS OF "+role).Iter()
	for row := map[string]any{}; rows.MapScan(row); row = map[string]any{} {
		grantee, _ := row["role"].(string)
		resource, _ := row["resource"].(string)
		permission, _ := row["permission"].(string)
		expected, required := want[resource]
		if grantee != auditor || !(required && permission == expected || permission == "SELECT" && metadata[resource]) {
			return errors.Join(errors.New("ScyllaDB reverse handoff auditor has privileges outside its exact read-only scope"), rows.Close())
		}
		delete(want, resource)
		delete(metadata, resource)
	}
	if err := rows.Close(); err != nil || len(want) != 0 {
		return errors.New("ScyllaDB reverse handoff could not verify the auditor's exact read-only grants")
	}
	return nil
}
