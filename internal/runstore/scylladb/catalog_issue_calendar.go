// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"

	"github.com/gocql/gocql"
)

func (db catalogDB) requireExecutionOffline(ctx context.Context, feature string) error {
	ctx, stop := context.WithTimeout(ctx, commandTimeout)
	defer stop()
	statement := `SELECT instance_id,role FROM ` + qualifiedTable(db.keyspace, engineInstanceTable) + ` WHERE bucket=?`
	for bucket := range engineInstanceBuckets {
		rows := db.session.QueryWithContext(ctx, statement, bucket).Consistency(gocql.LocalQuorum).PageSize(64).Iter()
		var id, role string
		for rows.Scan(&id, &role) {
			if !validWorkerClaimOwner(id) || instanceBucket(id) != bucket || role != "worker" && role != "api" && role != "all" {
				return errors.Join(fmt.Errorf("invalid ScyllaDB execution instance during %s preflight", feature), rows.Close())
			}
			return errors.Join(fmt.Errorf("stop all ScyllaDB execution API and Worker processes before upgrading the %s catalog: registered %s is still active", feature, role), rows.Close())
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("verify ScyllaDB execution instances are offline: %w", err)
		}
	}
	return nil
}
