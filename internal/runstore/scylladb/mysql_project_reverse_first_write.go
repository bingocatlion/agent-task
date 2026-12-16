// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"io"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func CommitOrVerifyMySQLFirstWriteGrantRelease(ctx context.Context, db *sql.DB, i executionstorage.ScyllaMySQLFirstWriteGrantIntent,
	write bool, source executionstorage.ScyllaMySQLReturnSource, scope ScyllaMySQLCheckpointScope, session string,
) (executionstorage.ScyllaMySQLFirstWriteGrantRelease, error) {
	var report executionstorage.ScyllaMySQLFirstWriteGrantRelease
	err := executionstorage.ProcessScyllaMySQLFirstWriteGrantRelease(ctx, db, i, write, source, func(t *executionstorage.RecoveryTransaction,
		tx *sql.Tx, stage executionstorage.ScyllaMySQLReverseCandidateReceipt, native []executionstorage.ScyllaMySQLNativeRow,
	) error {
		return withRecoveryHead(ctx, tx, stage, native, i.Ordinary.Baseline.Return, scope, func(head domain.RunnerRecoveryHead, archive io.Reader) error {
			if err := consumeRecoveryArchive(archive, head.Size); err != nil {
				return err
			}
			var err error
			report, err = t.RecordFirstWriteGrantRelease(ctx, head, session)
			return err
		})
	})
	if err != nil {
		return executionstorage.ScyllaMySQLFirstWriteGrantRelease{}, err
	}
	return report, nil
}

func CommitOrVerifyMySQLRuntimeAuthority(ctx context.Context, db *sql.DB, i executionstorage.ScyllaMySQLRuntimeAuthorityIntent,
	write bool, source executionstorage.ScyllaMySQLReturnSource, scope ScyllaMySQLCheckpointScope, session string,
) (executionstorage.ScyllaMySQLRuntimeAuthority, error) {
	var report executionstorage.ScyllaMySQLRuntimeAuthority
	err := executionstorage.ProcessScyllaMySQLRuntimeAuthority(ctx, db, i, write, source, func(t *executionstorage.RecoveryTransaction,
		tx *sql.Tx, stage executionstorage.ScyllaMySQLReverseCandidateReceipt, native []executionstorage.ScyllaMySQLNativeRow,
	) error {
		return withRecoveryHead(ctx, tx, stage, native, i.Grants.Ordinary.Baseline.Return, scope, func(head domain.RunnerRecoveryHead, archive io.Reader) error {
			if err := consumeRecoveryArchive(archive, head.Size); err != nil {
				return err
			}
			var err error
			report, err = t.RecordRuntimeAuthority(ctx, head, session)
			return err
		})
	})
	if err != nil {
		return executionstorage.ScyllaMySQLRuntimeAuthority{}, err
	}
	return report, nil
}
