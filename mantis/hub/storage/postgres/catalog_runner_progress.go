// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkRunnerProgressObservation(ctx context.Context, db catalog) error {
	var column, constraint bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('mantis.runner_dispatch_outbox')
			AND attname='progress_observation_id' AND atttypid='bytea'::regtype
			AND NOT attisdropped AND NOT attnotnull AND NOT atthasdef),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass('mantis.runner_dispatch_outbox')
			AND conname='runner_progress_observation_size' AND contype='c' AND convalidated
			AND pg_get_expr(conbin,conrelid)='(octet_length(progress_observation_id) = 32)')`).Scan(&column, &constraint)
	if err != nil {
		return err
	}
	if !column || !constraint {
		return errors.New("PostgreSQL Runner progress observation differs from the migration catalog")
	}
	return nil
}
