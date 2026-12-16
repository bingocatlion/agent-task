// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"io"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func CommitOrVerifyMySQLActivationBaseline(ctx context.Context, db *sql.DB, i executionstorage.ScyllaMySQLActivationBaselineIntent,
	write bool, source executionstorage.ScyllaMySQLReturnSource, scope ScyllaMySQLCheckpointScope, session string,
) (executionstorage.ScyllaMySQLActivationBaseline, error) {
	var report executionstorage.ScyllaMySQLActivationBaseline
	err := executionstorage.ProcessScyllaMySQLActivationBaseline(ctx, db, i, write, source, func(t *executionstorage.RecoveryTransaction,
		tx *sql.Tx, stage executionstorage.ScyllaMySQLReverseCandidateReceipt, native []executionstorage.ScyllaMySQLNativeRow,
	) error {
		return withRecoveryHead(ctx, tx, stage, native, i.Return, scope, func(head domain.RunnerRecoveryHead, src io.Reader) error {
			if err := consumeRecoveryArchive(src, head.Size); err != nil {
				return err
			}
			var err error
			report, err = t.RecordActivationBaseline(ctx, head, session)
			return err
		})
	})
	if err != nil {
		return executionstorage.ScyllaMySQLActivationBaseline{}, err
	}
	return report, nil
}
