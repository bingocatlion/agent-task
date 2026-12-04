// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	"mantis.local/mantis/hub/storage"
)

func InsertRuleSet(ctx context.Context, db *sql.DB, out storage.RuleSet, defaults string) error {
	var slug string
	return db.QueryRowContext(ctx, `INSERT INTO rule_sets(slug,name,is_global,author,created,default_vars)
		VALUES(?,?,?,?,?,?) ON CONFLICT(slug) DO NOTHING RETURNING slug`,
		out.Slug, out.Name, out.Global, out.Author, out.CreatedAt.UnixMilli(), defaults).Scan(&slug)
}

func ReadRuleDraftVersion(ctx context.Context, tx *sql.Tx, set, path, target, labels string) (int, error) {
	var version int
	err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(version),0) FROM rule_file_versions
		WHERE slug=? AND logical_path=? AND target=? AND applies_to_labels=?`, set, path, target, labels).Scan(&version)
	return version, err
}

func InsertRuleFileVersion(ctx context.Context, tx *sql.Tx, out storage.RuleFileVersion, labels, delivery string) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO rule_file_versions
		(slug,logical_path,target,version,merge_mode,body,author,created,applies_to_labels,template_enabled,delivery)
		VALUES(?,?,?,?,?,?,?,?,?,?,?)`, out.RuleSet, out.LogicalPath, out.Target, out.Version, out.MergeMode,
		out.Body, out.Author, out.CreatedAt.UnixMilli(), labels, out.Template, delivery)
	return err
}

func LatestRuleSetRelease(ctx context.Context, tx *sql.Tx, slug string) (int, error) {
	var release int
	err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT MAX(release) FROM rule_set_releases WHERE slug=s.slug),0)
		FROM rule_sets s WHERE s.slug=?`, slug).Scan(&release)
	return release, err
}

func ReadRuleReleaseDefaults(ctx context.Context, tx *sql.Tx, slug string, release int) (string, error) {
	var raw string
	err := tx.QueryRowContext(ctx, `SELECT COALESCE((SELECT default_vars FROM rule_set_releases WHERE slug=s.slug AND release=?),s.default_vars)
		FROM rule_sets s WHERE s.slug=?`, release, slug).Scan(&raw)
	return raw, err
}

// ReadRuleReleaseReceipt reads the immutable response with the original input fingerprint.
func ReadRuleReleaseReceipt(ctx context.Context, db rowReader, set, requestID string) (storage.RuleSetRelease, string, error) {
	out := storage.RuleSetRelease{RuleSet: set}
	var at, submillis int64
	var fingerprint string
	err := db.QueryRowContext(ctx, `SELECT release,notes,author,created,created_submillis,fingerprint
		FROM rule_set_releases WHERE slug=? AND request_id=?`, set, requestID).
		Scan(&out.Release, &out.Notes, &out.Author, &at, &submillis, &fingerprint)
	out.CreatedAt = time.UnixMilli(at).UTC().Add(time.Duration(submillis))
	return out, fingerprint, err
}

// FreezeRuleSet records the release and pins every selected file revision in the caller's transaction.
func FreezeRuleSet(ctx context.Context, tx *sql.Tx, out storage.RuleSetRelease, requestID, fingerprint, defaults string) (bool, error) {
	if _, err := tx.ExecContext(ctx, `INSERT INTO rule_set_releases(slug,release,request_id,fingerprint,notes,author,created,default_vars)
		VALUES(?,?,?,?,?,?,?,?)`, out.RuleSet, out.Release, requestID, fingerprint, out.Notes, out.Author,
		out.CreatedAt.UnixMilli(), defaults); err != nil {
		return false, err
	}
	frozen, err := tx.ExecContext(ctx, `INSERT INTO rule_set_release_files(slug,release,logical_path,target,applies_to_labels,version)
		SELECT slug,?,logical_path,target,applies_to_labels,MAX(version) FROM rule_file_versions
		WHERE slug=? GROUP BY slug,logical_path,target,applies_to_labels`, out.Release, out.RuleSet)
	if err != nil {
		return false, err
	}
	count, err := frozen.RowsAffected()
	return count != 0, err
}

// RecordRuleSetRelease emits project events for bindings that follow the latest release.
func RecordRuleSetRelease(ctx context.Context, tx *sql.Tx, out storage.RuleSetRelease) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO events(project,actor,kind,status,created)
		SELECT p.id,?,'rule.released',?,? FROM projects p JOIN rule_sets s ON s.slug=?
		WHERE (s.is_global=1 AND NOT EXISTS (
			SELECT 1 FROM project_rule_sets b WHERE b.project=p.id AND b.repository_id='' AND b.slug=s.slug AND b.pinned_release IS NOT NULL
		)) OR EXISTS (
			SELECT 1 FROM project_rule_sets b WHERE b.project=p.id AND b.slug=s.slug AND b.pinned_release IS NULL
		) ORDER BY p.id`, out.Author, out.RuleSet+"@"+strconv.Itoa(out.Release), out.CreatedAt.UnixMilli(), out.RuleSet)
	return err
}

func PutRuleSetBinding(ctx context.Context, tx *sql.Tx, in storage.RuleSetBinding) (bool, error) {
	changed, err := tx.ExecContext(ctx, `INSERT INTO project_rule_sets(project,repository_id,slug,pinned_release,priority)
		VALUES(?,?,?,?,?) ON CONFLICT(project,repository_id,slug) DO UPDATE SET
		pinned_release=excluded.pinned_release,priority=excluded.priority WHERE
		project_rule_sets.pinned_release IS NOT excluded.pinned_release OR project_rule_sets.priority<>excluded.priority`,
		in.Project, in.RepositoryID, in.RuleSet, in.PinnedRelease, in.Priority)
	if err != nil {
		return false, err
	}
	count, err := changed.RowsAffected()
	return count != 0, err
}

func MatchRuleSetBinding(ctx context.Context, tx *sql.Tx, binding storage.RuleSetBinding, expected storage.RuleSetBindingExpectation) (bool, error) {
	var match bool
	err := tx.QueryRowContext(ctx, `SELECT pinned_release IS ? AND priority=? FROM project_rule_sets
		WHERE project=? AND repository_id=? AND slug=?`, expected.PinnedRelease, expected.Priority,
		binding.Project, binding.RepositoryID, binding.RuleSet).Scan(&match)
	return match, err
}

func DeleteRuleSetBinding(ctx context.Context, tx *sql.Tx, binding storage.RuleSetBinding) error {
	_, err := tx.ExecContext(ctx, "DELETE FROM project_rule_sets WHERE project=? AND repository_id=? AND slug=?",
		binding.Project, binding.RepositoryID, binding.RuleSet)
	return err
}

func CheckRuleRepositoryExists(ctx context.Context, tx *sql.Tx, project, repo string) error {
	var exists int
	return tx.QueryRowContext(ctx, "SELECT 1 FROM repository_bindings WHERE project=? AND id=?", project, repo).Scan(&exists)
}
