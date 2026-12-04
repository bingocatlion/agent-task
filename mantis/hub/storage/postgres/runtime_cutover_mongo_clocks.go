// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"mantis.local/mantis/hub/storage"
)

const mongoClockFloorRelation = "mongo_project_clock_floors"

func mongoStageProjectClocks(image storage.RuntimeArchive) (mongoStageProjection, error) {
	var clocks [][]any
	for _, row := range image.Projects {
		if row.LeaseClock.IsZero() {
			continue
		}
		if !identifier.MatchString(row.Project.ID) {
			return mongoStageProjection{}, errors.New("MongoDB project clock requires a valid project ID")
		}
		clocks = append(clocks, []any{image.Tenant, row.Project.ID, row.LeaseClock.UTC()})
	}
	count := int64(len(clocks))
	table := scyllaStageTable(mongoClockFloorRelation, "project_id observed_at", clocks)
	return mongoStageProjection{batches: []mongoStageBatch{{table, count}}, oldDeferred: map[string]int64{"projects.lease_clock": count}}, nil
}

// Require the database clock used by native PostgreSQL leases to have reached
// every imported observation. The migration does not change lease durations.
func requireMongoTargetClock(ctx context.Context, db catalog, tenant string) error {
	var reached bool
	if err := db.QueryRow(ctx, `SELECT COALESCE(max(observed_at) <= clock_timestamp(), true)
		FROM mantis.mongo_project_clock_floors WHERE tenant_id=$1`, tenant).Scan(&reached); err != nil {
		return err
	}
	if !reached {
		return claimFault("TARGET_CLOCK_BEHIND", "The PostgreSQL clock has not reached the source project's last lease observation.")
	}
	return nil
}

func checkMongoProjectClockCatalog(ctx context.Context, db catalog) error {
	var columns, constraints bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=3 FROM pg_attribute WHERE attrelid='mantis.mongo_project_clock_floors'::regclass
			AND NOT attisdropped AND attnotnull AND ((attname IN ('tenant_id','project_id') AND atttypid='text'::regtype)
			OR (attname='observed_at' AND atttypid='timestamptz'::regtype))),
		(SELECT count(*)=3 FROM pg_constraint WHERE conrelid='mantis.mongo_project_clock_floors'::regclass AND convalidated AND (
			(contype='p' AND pg_get_constraintdef(oid)='PRIMARY KEY (tenant_id, project_id)')
			OR (contype='f' AND conname='mongo_clock_project_fk' AND confrelid='mantis.projects'::regclass AND
				pg_get_constraintdef(oid)='FOREIGN KEY (tenant_id, project_id) REFERENCES mantis.projects(tenant_id, id)')
			OR (contype='c' AND conname='mongo_clock_observation_finite' AND pg_get_constraintdef(oid)='CHECK (isfinite(observed_at))')))`).Scan(&columns, &constraints)
	if err != nil {
		return err
	}
	if !columns || !constraints {
		return errors.New("PostgreSQL MongoDB project clock floors differ from the migration catalog")
	}
	return checkCutoverTarget(ctx, db)
}
