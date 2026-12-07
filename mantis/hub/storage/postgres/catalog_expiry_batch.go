// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

func checkExpiryBatchCatalog(ctx context.Context, db catalog) error {
	var column, index bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('mantis.project_events')
			AND attname='expiry_batch' AND atttypid='text'::regtype
			AND NOT attisdropped AND NOT attnotnull AND NOT atthasdef),
		EXISTS(SELECT 1 FROM pg_index i WHERE i.indrelid=to_regclass('mantis.project_events')
			AND i.indexrelid=to_regclass('mantis.project_events_expiry_batch')
			AND i.indisvalid AND i.indisunique AND i.indnatts=3
			AND pg_get_indexdef(i.indexrelid,1,true)='tenant_id'
			AND pg_get_indexdef(i.indexrelid,2,true)='project_id'
			AND pg_get_indexdef(i.indexrelid,3,true)='expiry_batch'
			AND pg_get_expr(i.indpred,i.indrelid)='(expiry_batch IS NOT NULL)')`).Scan(&column, &index)
	if err != nil {
		return err
	}
	if !column || !index {
		return errors.New("PostgreSQL expiry batch witness differs from the migration catalog")
	}
	return nil
}
