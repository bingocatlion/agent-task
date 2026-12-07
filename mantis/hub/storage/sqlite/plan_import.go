// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// ListPlanImportHistory reads public import metadata in reverse chronological order.
func ListPlanImportHistory(ctx context.Context, db *sql.DB, in storage.PlanImportHistoryInput) ([]storage.PlanImportHistoryEntry, error) {
	rows, err := db.QueryContext(ctx, `SELECT id,fingerprint,expected_version,coalesce(published_version,0),
		repository_id,source_commit,created
		FROM bundle_imports WHERE project=? AND change_key=? ORDER BY created DESC,id DESC LIMIT 100`, in.Project, in.Change)
	if err != nil {
		return nil, err
	}
	entries := []storage.PlanImportHistoryEntry{}
	for rows.Next() {
		var row storage.PlanImportHistoryEntry
		var created int64
		if err := rows.Scan(&row.ImportID, &row.ManifestSHA256, &row.ExpectedPlanVersion, &row.PublishedVersion,
			&row.RepositoryID, &row.SourceCommit, &created); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		row.CreatedAt = time.UnixMilli(created).UTC()
		entries = append(entries, row)
	}
	return entries, rows.Err()
}

// CurrentPlanVersion treats a plan that has not been imported as version zero.
func CurrentPlanVersion(ctx context.Context, tx *sql.Tx, project, change string) (int64, error) {
	var version int64
	err := tx.QueryRowContext(ctx, "SELECT import_version FROM plans WHERE project=? AND change_key=?", project, change).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return version, err
}

// ValidatePlanPreview tests publication in a savepoint and discards the trial writes.
// A validation error aborts the caller's transaction.
func ValidatePlanPreview(ctx context.Context, tx *sql.Tx, validate func() error) error {
	if _, err := tx.ExecContext(ctx, "SAVEPOINT bundle_preview"); err != nil {
		return err
	}
	if err := validate(); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "ROLLBACK TO bundle_preview"); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, "RELEASE bundle_preview")
	return err
}

// PlanPreviewInsert describes the inspected manifest and its protected payload.
type PlanPreviewInsert struct {
	storage.PlanImportHistoryEntry
	Project, Change     string
	Ciphertext, Preview []byte
}

func InsertPlanPreview(ctx context.Context, tx *sql.Tx, in PlanPreviewInsert) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO bundle_imports(id,project,change_key,expected_version,fingerprint,payload,preview,created,payload_protected,repository_id,source_commit)
		VALUES(?,?,?,?,?,?,?,?,1,?,?)`, in.ImportID, in.Project, in.Change, in.ExpectedPlanVersion, in.ManifestSHA256,
		in.Ciphertext, string(in.Preview), in.CreatedAt.UnixMilli(), in.RepositoryID, in.SourceCommit)
	return err
}

func ReadMatchingPlanPreview(ctx context.Context, tx *sql.Tx, project, change, fingerprint string, version int64) ([]byte, error) {
	var body []byte
	err := tx.QueryRowContext(ctx, `SELECT preview FROM bundle_imports WHERE project=? AND change_key=? AND fingerprint=?
		AND (expected_version=? OR published_version=?) ORDER BY published_version IS NULL,created DESC LIMIT 1`,
		project, change, fingerprint, version, version).Scan(&body)
	return body, err
}

func ReadPlanPreview(ctx context.Context, tx *sql.Tx, project, change, importID string) ([]byte, error) {
	var body []byte
	err := tx.QueryRowContext(ctx, "SELECT preview FROM bundle_imports WHERE id=? AND project=? AND change_key=?",
		importID, project, change).Scan(&body)
	return body, err
}

// ReadPlanPublication retrieves an exact receipt through the WAL reader path.
func ReadPlanPublication(ctx context.Context, db rowReader, in storage.ApplyPlanBundleInput) ([]byte, error) {
	var body []byte
	var digest string
	var version int64
	err := db.QueryRowContext(ctx, `SELECT result,fingerprint,expected_version FROM bundle_imports
		WHERE id=? AND project=? AND change_key=? AND result IS NOT NULL`,
		in.ImportID, in.Project, in.Change).Scan(&body, &digest, &version)
	if err != nil {
		return nil, err
	}
	if err := in.CheckPublicationBinding(digest, version, true); err != nil {
		return nil, err
	}
	return body, nil
}

type PlanCandidate struct {
	Ciphertext      []byte
	Fingerprint     string
	ExpectedVersion int64
	Result          *string
}

func ReadPlanCandidate(ctx context.Context, tx *sql.Tx, project, change, importID string) (PlanCandidate, error) {
	var out PlanCandidate
	err := tx.QueryRowContext(ctx, `SELECT payload,fingerprint,expected_version,result FROM bundle_imports
		WHERE id=? AND project=? AND change_key=?`, importID, project, change).
		Scan(&out.Ciphertext, &out.Fingerprint, &out.ExpectedVersion, &out.Result)
	return out, err
}

func RecordPlanPublication(ctx context.Context, tx *sql.Tx, importID string, version int64, result []byte) error {
	_, err := tx.ExecContext(ctx, "UPDATE bundle_imports SET result=?,published_version=? WHERE id=?",
		string(result), version, importID)
	return err
}

// ListImportedTaskKeys returns the existing OpenSpec tasks for manifest verification.
func ListImportedTaskKeys(ctx context.Context, tx *sql.Tx, project, change string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, "SELECT spec_key FROM tasks WHERE project=? AND change_key=? AND source='openspec'", project, change)
	if err != nil {
		return nil, err
	}
	var keys []string
	for rows.Next() {
		var key string
		if err := rows.Scan(&key); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		keys = append(keys, key)
	}
	return keys, rows.Err()
}
