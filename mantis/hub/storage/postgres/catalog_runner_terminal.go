// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
)

// checkRunnerTerminalEvidence verifies the digest schema and compatibility with historical rows.
func checkRunnerTerminalEvidence(ctx context.Context, db catalog) error {
	var column, constraint bool
	err := db.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM pg_attribute WHERE attrelid=to_regclass('mantis.runner_dispatches')
			AND attname='result_evidence_sha256' AND atttypid='bytea'::regtype
			AND NOT attisdropped AND NOT attnotnull AND NOT atthasdef),
		EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=to_regclass('mantis.runner_dispatches')
			AND conname='runner_terminal_evidence_digest' AND contype='c' AND convalidated
			AND pg_get_expr(conbin,conrelid)='(octet_length(result_evidence_sha256) = 32)')`).Scan(&column, &constraint)
	if err != nil {
		return err
	}
	if !column || !constraint {
		return errors.New("PostgreSQL Runner terminal evidence differs from the migration catalog")
	}
	return nil
}
