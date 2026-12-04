// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// effectiveRuleBindings keeps identity hints and rule content on the same versions.
const effectiveRuleBindings = `FROM rule_bindings b
	JOIN rules r ON r.slug=b.slug AND r.version=COALESCE(b.version,(SELECT MAX(x.version) FROM rules x WHERE x.slug=b.slug))
	WHERE b.project=? ORDER BY b.position,b.slug`

func InsertLegacyRule(ctx context.Context, db *sql.DB, rule storage.Rule) (int, error) {
	var version int
	err := db.QueryRowContext(ctx, `INSERT INTO rules(slug,version,body,author,created)
		VALUES(?,(SELECT COALESCE(MAX(version),0)+1 FROM rules WHERE slug=?),?,?,?) RETURNING version`,
		rule.Slug, rule.Slug, rule.Body, rule.Author, rule.Created.UnixMilli()).Scan(&version)
	return version, err
}

func CheckLegacyRuleVersion(ctx context.Context, tx *sql.Tx, binding storage.RuleBinding) error {
	var existing int
	return tx.QueryRowContext(ctx, "SELECT version FROM rules WHERE slug=? AND (? IS NULL OR version=?) ORDER BY version DESC LIMIT 1",
		binding.Slug, binding.Version, binding.Version).Scan(&existing)
}

func SaveLegacyRuleBinding(ctx context.Context, tx *sql.Tx, binding storage.RuleBinding) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO rule_bindings(project,slug,version,position) VALUES(?,?,?,?)
		ON CONFLICT(project,slug) DO UPDATE SET version=excluded.version,position=excluded.position`,
		binding.Project, binding.Slug, binding.Version, binding.Priority)
	return err
}

// ReadBoundRuleVersions lists current version references without retrieving rule content.
func ReadBoundRuleVersions(ctx context.Context, tx *sql.Tx, project string) ([]storage.RuleVersionReference, error) {
	rows, err := tx.QueryContext(ctx, "SELECT r.slug,r.version "+effectiveRuleBindings, project)
	if err != nil {
		return nil, err
	}
	var result []storage.RuleVersionReference
	for rows.Next() {
		var ref storage.RuleVersionReference
		if err := rows.Scan(&ref.Slug, &ref.Version); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		result = append(result, ref)
	}
	return result, rows.Err()
}

// ReadBoundRules returns the same versions with their legacy rule content.
func ReadBoundRules(ctx context.Context, tx *sql.Tx, project string) ([]storage.Rule, error) {
	rows, err := tx.QueryContext(ctx, "SELECT r.slug,r.version,r.body,r.author,r.created "+effectiveRuleBindings, project)
	if err != nil {
		return nil, err
	}
	var result []storage.Rule
	for rows.Next() {
		var rule storage.Rule
		var at int64
		if err := rows.Scan(&rule.Slug, &rule.Version, &rule.Body, &rule.Author, &at); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		rule.Created = time.UnixMilli(at).UTC()
		result = append(result, rule)
	}
	return result, rows.Err()
}
