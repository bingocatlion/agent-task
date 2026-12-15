// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"database/sql"
	"errors"
	"slices"
)

type ScyllaMySQLRestoreProjectEvidence struct {
	Audit         ScyllaMySQLPostWriteAudit
	NativeProject ScyllaMySQLNativeRow
}

// WithScyllaMySQLRestoreProjectEvidence pins the frozen writer candidate for
// the destination operation. The original MySQL baseline must come from its
// independently pinned session. The 053 native archive supplies the project
// before-image and the 056 readback supplies the exact authorized delta.
func WithScyllaMySQLRestoreProjectEvidence(ctx context.Context, candidate *sql.DB, intent ScyllaMySQLReturnIntent,
	authorization, auditSHA, originalUUID string, original []MySQLReverseStageRow,
	consume func(ScyllaMySQLRestoreProjectEvidence, func(context.Context) error) error,
) error {
	if err := intent.Validate(); err != nil {
		return err
	}
	if intent.Stage.Source.Format != 0 {
		return errors.New("ScyllaDB project restore requires the legacy v25 source seal")
	}
	if candidate == nil || consume == nil || !migrationDigestPattern.MatchString(authorization) ||
		!migrationDigestPattern.MatchString(auditSHA) || !mysqlReverseServerUUID.MatchString(originalUUID) ||
		intent.Stage.Candidate.ServerUUID == originalUUID {
		return errors.New("ScyllaDB project restore requires the exact authorized and independently audited frozen MySQL stores")
	}
	conn, unlock, err := lockMySQL(ctx, candidate, 0)
	if err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	defer unlock()
	if err := checkScyllaMySQLPostWriteFence(ctx, conn, intent); err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	if err := lockScyllaMySQLPostWriteSnapshot(ctx, conn); err != nil {
		return err
	}
	defer releaseScyllaMySQLPostWriteSnapshot(conn)
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	defer tx.Rollback()
	evidence, err := readScyllaMySQLRestoreProjectEvidence(ctx, tx, intent, authorization, auditSHA, originalUUID, original)
	if err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	recheck := func(ctx context.Context) error {
		return checkScyllaMySQLPostWriteFence(ctx, tx, intent)
	}
	if err := consume(evidence, recheck); err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	if err := recheck(ctx); err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	return sanitizeMySQLReverseCandidateError(tx.Commit())
}

func readScyllaMySQLRestoreProjectEvidence(ctx context.Context, tx *sql.Tx, intent ScyllaMySQLReturnIntent,
	authorization, auditSHA, originalUUID string, original []MySQLReverseStageRow,
) (ScyllaMySQLRestoreProjectEvidence, error) {
	var evidence ScyllaMySQLRestoreProjectEvidence
	receipt, stage, history, err := readScyllaMySQLPostWriteEvidence(ctx, tx, intent, authorization)
	if err != nil {
		return evidence, err
	}
	if receipt.OriginalMySQLServerSHA256 != mysqlReverseHash(originalUUID) {
		return evidence, errors.New("ScyllaDB project restore original MySQL differs from its exact pinned server")
	}
	name, err := scyllaMySQLPostWriteBaselineProjectName(original, stage.Source.ProjectID)
	if err != nil {
		return evidence, err
	}
	rows, err := readMySQLReverseBaseline(ctx, tx)
	if err != nil {
		return evidence, err
	}
	// Only this cell is allowed to differ from 053. The same audit checks
	// the complete normalized digest before accepting the post-write data.
	for _, row := range rows {
		if row.Table == "projects" && row.Values[slices.Index(row.Columns, "id")] == stage.Source.ProjectID {
			column := slices.Index(row.Columns, "name")
			row.Values[column] = nil
			if name.Valid {
				row.Values[column] = name.String
			}
		}
	}
	evidence.Audit, err = inspectScyllaMySQLPostWrite(ctx, tx, rows, receipt, stage, history, authorization)
	if err != nil {
		return evidence, err
	}
	if evidence.Audit.AuditSHA256 != auditSHA || !evidence.Audit.ProjectNameChanged || evidence.Audit.CandidateProjectName == nil {
		return evidence, errors.New("ScyllaDB project restore requires the exact independently audited non-NULL project name delta")
	}
	digest, count, err := visitScyllaMySQLArchive(ctx, tx, func(row ScyllaMySQLNativeRow) error {
		if row.Table == "mantis_execution_projects" {
			if evidence.NativeProject.Table != "" {
				return errors.New("ScyllaDB project restore archive contains more than one project")
			}
			evidence.NativeProject = row
		}
		return nil
	})
	if err != nil || digest != stage.Source.NativeEvidenceSHA256 || count != stage.NativeRows || evidence.NativeProject.Table == "" {
		return evidence, errors.New("ScyllaDB project restore lacks the exact committed native project backup")
	}
	return evidence, nil
}
