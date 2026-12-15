// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"github.com/gocql/gocql"
)

func (target *mySQLScyllaTarget) checkRecommissionRuntimeRoles(ctx context.Context, worker *gocql.Session, workerRole string) error {
	state := target.recommission
	if state == nil || state.writer != nil || state.nextWorkerRole != workerRole {
		return errors.New("ScyllaDB Worker recommission requires the exact planned Worker and a retired decision session")
	}
	if err := target.checkRecommissionDecisionRoleName(state.decisionRole, workerRole); err != nil {
		return err
	}
	if target.admin == nil || worker == nil || worker == target.admin {
		return errors.New("ScyllaDB Worker recommission requires independent auditor and Worker sessions")
	}
	return target.checkRecommissionActiveRole(ctx, worker, workerRole, "Worker", target.validRecommissionRuntimeGrants,
		"ScyllaDB Worker recommission requires only candidate SELECT and the exact Worker table MODIFY grants")
}

// A keyspace SELECT and one MODIFY per existing handoff Worker relation
// exhaust the grant set. Neither journal nor any migration fence is writable.
func (target *mySQLScyllaTarget) validRecommissionRuntimeGrants(rows []map[string]any, workerRole string) bool {
	keyspace := target.candidate.Administrator.Keyspace
	want := map[string]string{"<keyspace " + keyspace + ">": "SELECT"}
	for _, table := range MySQLScyllaWorkerGrantTables() {
		want["<table "+keyspace+"."+table+">"] = "MODIFY"
	}
	for _, row := range rows {
		resource, _ := row["resource"].(string)
		permission, exists := want[resource]
		if !exists || row["role"] != workerRole || row["permission"] != permission {
			return false
		}
		delete(want, resource)
	}
	return len(want) == 0
}
