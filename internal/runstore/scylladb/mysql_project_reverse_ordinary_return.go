// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"io"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func CommitOrVerifyMySQLOrdinaryReturnDecision(ctx context.Context, db *sql.DB, i executionstorage.ScyllaMySQLOrdinaryReturnIntent,
	write bool, source executionstorage.ScyllaMySQLReturnSource, scope ScyllaMySQLCheckpointScope, session string,
) (executionstorage.ScyllaMySQLOrdinaryReturnDecision, error) {
	var report executionstorage.ScyllaMySQLOrdinaryReturnDecision
	err := executionstorage.ProcessScyllaMySQLOrdinaryReturnDecision(ctx, db, i, write, source, func(t *executionstorage.RecoveryTransaction,
		tx *sql.Tx, stage executionstorage.ScyllaMySQLReverseCandidateReceipt, native []executionstorage.ScyllaMySQLNativeRow,
	) error {
		return withRecoveryHead(ctx, tx, stage, native, i.Baseline.Return, scope, func(head domain.RunnerRecoveryHead, archive io.Reader) error {
			if err := consumeRecoveryArchive(archive, head.Size); err != nil {
				return err
			}
			var err error
			report, err = t.RecordOrdinaryReturnDecision(ctx, head, session)
			return err
		})
	})
	if err != nil {
		return executionstorage.ScyllaMySQLOrdinaryReturnDecision{}, err
	}
	return report, nil
}
