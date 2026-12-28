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
	// ReadRetainedHistory is available while the audited predecessor transaction is pinned.
	ReadRetainedHistory func(context.Context) (ScyllaMySQLRetainedExecutionHistory, error) `json:"-"`
}

// WithScyllaMySQLRestoreProjectEvidence pins the frozen writer candidate for
// the destination operation. The original MySQL baseline must come from its
// independently pinned session. The 053 native archive supplies the project
// before-image and the 056 readback supplies the exact authorized delta.
func WithScyllaMySQLRestoreProjectEvidence(ctx context.Context, candidate *sql.DB, intent ScyllaMySQLReturnIntent,
	authorization, auditSHA, originalUUID string, original []MySQLReverseStageRow,
	consume func(ScyllaMySQLRestoreProjectEvidence, func(context.Context) error) error,
) error {
	return withScyllaMySQLRestoreProjectEvidence(ctx, candidate, intent, authorization, auditSHA, originalUUID, original, nil, consume)
}

// WithScyllaMySQLRecommissionHistoryEvidence additionally streams the 053 archive
// in position order under the same candidate fence. The caller must keep the
// original baseline pinned. Rows are provisional and read-only. Accumulate only
// in memory in visit and defer external effects to consume, which runs only
// after the complete archive digest, count and project have been verified.
func WithScyllaMySQLRecommissionHistoryEvidence(ctx context.Context, candidate *sql.DB, intent ScyllaMySQLReturnIntent,
	authorization, auditSHA, originalUUID string, original []MySQLReverseStageRow, visit func(ScyllaMySQLNativeRow) error,
	consume func(ScyllaMySQLRestoreProjectEvidence, func(context.Context) error) error,
) error {
	if visit == nil {
		return errors.New("ScyllaDB Worker recommission requires a native history visitor")
	}
	return withScyllaMySQLRestoreProjectEvidence(ctx, candidate, intent, authorization, auditSHA, originalUUID, original, visit, consume)
}

func withScyllaMySQLRestoreProjectEvidence(ctx context.Context, candidate *sql.DB, intent ScyllaMySQLReturnIntent,
	authorization, auditSHA, originalUUID string, original []MySQLReverseStageRow, visit func(ScyllaMySQLNativeRow) error,
	consume func(ScyllaMySQLRestoreProjectEvidence, func(context.Context) error) error,
) error {
	if err := intent.Validate(); err != nil {
		return err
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
	if err := checkScyllaMySQLFrozenReader(ctx, conn, intent); err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	if err := lockScyllaMySQLCandidateSnapshot(ctx, conn); err != nil {
		return err
	}
	defer releaseScyllaMySQLCandidateSnapshot(conn)
	if err := checkScyllaMySQLBaseRelease(ctx, conn); err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	defer tx.Rollback()
	evidence, err := readScyllaMySQLRestoreProjectEvidence(ctx, tx, intent, authorization, auditSHA, originalUUID, original, visit)
	if err != nil {
		return sanitizeMySQLReverseCandidateError(err)
	}
	recheck := func(ctx context.Context) error {
		return checkScyllaMySQLFrozenReader(ctx, tx, intent)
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
	authorization, auditSHA, originalUUID string, original []MySQLReverseStageRow, visit func(ScyllaMySQLNativeRow) error,
) (ScyllaMySQLRestoreProjectEvidence, error) {
	var evidence ScyllaMySQLRestoreProjectEvidence
	receipt, stage, history, err := readScyllaMySQLPostWriteEvidence(ctx, tx, intent, authorization)
	if err != nil {
		return evidence, err
	}
	if receipt.OriginalMySQLServerSHA256 != mysqlReverseHash(originalUUID) {
		return evidence, errors.New("ScyllaDB project restore original MySQL differs from its exact pinned server")
	}
	rows, err := reconstructScyllaMySQLRestoreBaseline(stage.Source, original, func(relation mysqlReverseRelation) ([]MySQLReverseStageRow, error) {
		return readMySQLReverseBaselineRelation(ctx, tx, relation)
	})
	if err != nil {
		return evidence, err
	}
	evidence.Audit, err = inspectScyllaMySQLPostWrite(ctx, tx, rows, receipt, stage, history, authorization)
	if err != nil {
		return evidence, err
	}
	if evidence.Audit.AuditSHA256 != auditSHA || !evidence.Audit.ProjectNameChanged || evidence.Audit.CandidateProjectName == nil {
		return evidence, errors.New("ScyllaDB project restore requires the exact independently audited non-NULL project name delta")
	}
	evidence.NativeProject, err = readScyllaMySQLRestoreNativeProject(ctx, tx, stage, visit)
	if err == nil {
		audit := evidence.Audit
		evidence.ReadRetainedHistory = func(ctx context.Context) (ScyllaMySQLRetainedExecutionHistory, error) {
			return readScyllaMySQLRetainedExecutionHistory(ctx, tx, audit, rows, history.Version == 2)
		}
	}
	return evidence, err
}

func readScyllaMySQLRestoreNativeProject(ctx context.Context, tx *sql.Tx, stage ScyllaMySQLReverseCandidateReceipt,
	visit func(ScyllaMySQLNativeRow) error,
) (ScyllaMySQLNativeRow, error) {
	var project ScyllaMySQLNativeRow
	var visitErr error
	digest, count, err := visitScyllaMySQLArchive(ctx, tx, func(row ScyllaMySQLNativeRow) error {
		if row.Table == "mantis_execution_projects" {
			if project.Table != "" {
				return errors.New("ScyllaDB project restore archive contains more than one project")
			}
			column := slices.Index(row.Columns, `"project_id"`)
			if column < 0 || string(row.Cells[column]) != stage.Source.ProjectID {
				return errors.New("ScyllaDB project restore archive contains a project outside the exact baseline scope")
			}
			project = row
			if visit != nil && visitErr == nil {
				// Preserve the verified before-image independently of visitor buffers.
				project.Columns = slices.Clone(row.Columns)
				project.Cells = slices.Clone(row.Cells)
				for i := range project.Cells {
					project.Cells[i] = slices.Clone(row.Cells[i])
				}
			}
		}
		// Complete verification even on rejection. Only report a visitor's
		// diagnosis when it describes the exact committed archive.
		if visit != nil && visitErr == nil {
			visitErr = visit(row)
		}
		return nil
	})
	if err != nil || digest != stage.Source.NativeEvidenceSHA256 || count != stage.NativeRows || project.Table == "" {
		return ScyllaMySQLNativeRow{}, errors.New("ScyllaDB project restore lacks the exact committed native project backup")
	}
	if visitErr != nil {
		return ScyllaMySQLNativeRow{}, visitErr
	}
	return project, nil
}

func reconstructScyllaMySQLRestoreBaseline(source ScyllaMySQLReverseSourceProof, original []MySQLReverseStageRow,
	read func(mysqlReverseRelation) ([]MySQLReverseStageRow, error),
) ([]MySQLReverseStageRow, error) {
	name, err := scyllaMySQLPostWriteBaselineProjectName(original, source.ProjectID)
	if err != nil {
		return nil, err
	}
	var baseline []MySQLReverseStageRow
	for _, relation := range scyllaMySQLReverseRelations(source.Format) {
		rows, err := read(relation)
		if err != nil {
			return nil, err
		}
		if relation.name == "projects" {
			if len(rows) != 1 {
				return nil, errors.New("ScyllaDB project restore requires exactly one candidate project row")
			}
			if _, err := scyllaMySQLPostWriteBaselineProjectName(rows, source.ProjectID); err != nil {
				return nil, err
			}
			// The audit rebinds the complete normalized digest to 053.
			column := slices.Index(rows[0].Columns, "name")
			rows[0].Values[column] = nil
			if name.Valid {
				rows[0].Values[column] = name.String
			}
		}
		baseline = append(baseline, rows...)
	}
	return baseline, nil
}
