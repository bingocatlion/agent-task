// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
)

type scyllaMySQLCandidateInspector func(context.Context, *sql.Tx, ScyllaMySQLReverseCandidateReceipt) error

// InspectScyllaMySQLReverseCandidate retains the independent reader's pinned
// read-only snapshot while a reconciliation preflight inspects the exact
// staged rows and native archive. The callback receives no operation grant.
func InspectScyllaMySQLReverseCandidate(ctx context.Context, db *sql.DB, intent ScyllaMySQLReverseCandidateIntent,
	verifiedStageSHA256 string, inspect func(context.Context, *sql.Tx, ScyllaMySQLReverseCandidateReceipt, []ScyllaMySQLNativeRow) error,
) error {
	if err := intent.validateLegacyReconciliation(); err != nil {
		return err
	}
	if !migrationDigestPattern.MatchString(verifiedStageSHA256) || inspect == nil {
		return errors.New("ScyllaDB reverse reconciliation preflight requires the exact independently verified stage receipt SHA-256")
	}
	_, err := processScyllaMySQLReverseCandidate(ctx, db, intent, nil, false,
		func(ctx context.Context, tx *sql.Tx, receipt ScyllaMySQLReverseCandidateReceipt) error {
			if digest, err := mysqlReverseReceiptSHA256(receipt); err != nil || digest != verifiedStageSHA256 {
				return errors.New("ScyllaDB reverse reconciliation stage receipt differs from its supplied SHA-256")
			}
			records := make([]ScyllaMySQLNativeRow, 0, receipt.NativeRows)
			digest, count, err := visitScyllaMySQLArchive(ctx, tx, func(row ScyllaMySQLNativeRow) error {
				records = append(records, row)
				return nil
			})
			if err != nil {
				return err
			}
			if digest != intent.Source.NativeEvidenceSHA256 || count != receipt.NativeRows {
				return errors.New("ScyllaDB reverse reconciliation native archive changed from its exact staged readback")
			}
			return inspect(ctx, tx, receipt, records)
		})
	return sanitizeMySQLReverseCandidateError(err)
}
