// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

// Explicit project bindings can pin a global rule set for that project.
// Repository bindings add the repository layer only when a checkout is selected.
const selectedRuleReleases = `WITH selected_rule_releases(slug,repository_id,priority,layer,release) AS (
	SELECT s.slug, '', COALESCE(b.priority,0), 0,
		COALESCE(b.pinned_release,(SELECT MAX(r.release) FROM rule_set_releases r WHERE r.slug=s.slug))
	FROM rule_sets s LEFT JOIN project_rule_sets b ON b.project=? AND b.repository_id='' AND b.slug=s.slug
	WHERE s.is_global=1
	UNION ALL
	SELECT b.slug, b.repository_id, b.priority, CASE WHEN b.repository_id='' THEN 1 ELSE 2 END,
		COALESCE(b.pinned_release,(SELECT MAX(r.release) FROM rule_set_releases r WHERE r.slug=b.slug))
	FROM project_rule_sets b JOIN rule_sets s ON s.slug=b.slug
	WHERE b.project=? AND ((b.repository_id='' AND s.is_global=0) OR (b.repository_id<>'' AND b.repository_id=?))
)`

func ReadRuleSetCatalog(ctx context.Context, tx *sql.Tx, scope storage.RuleSetScope, slug string) ([]storage.RuleSetSelection, error) {
	stmt := `SELECT s.slug,s.name,'',s.is_global,0,
		COALESCE((SELECT MAX(r.release) FROM rule_set_releases r WHERE r.slug=s.slug),0)
		FROM rule_sets s WHERE (?='' OR s.slug=?) ORDER BY s.slug`
	args := []any{slug, slug}
	if scope.Project != "" {
		stmt = selectedRuleReleases + `SELECT sel.slug,s.name,sel.repository_id,s.is_global,sel.priority,sel.release
			FROM selected_rule_releases sel JOIN rule_sets s ON s.slug=sel.slug
			WHERE sel.release IS NOT NULL AND (?='' OR sel.slug=?) ORDER BY sel.layer,sel.priority,sel.slug`
		args = []any{scope.Project, scope.Project, scope.RepositoryID, slug, slug}
	}
	rows, err := tx.QueryContext(ctx, stmt, args...)
	if err != nil {
		return nil, err
	}
	out := []storage.RuleSetSelection{}
	for rows.Next() {
		var selection storage.RuleSetSelection
		if err := rows.Scan(&selection.RuleSet, &selection.Name, &selection.RepositoryID, &selection.Global,
			&selection.Priority, &selection.Release); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		out = append(out, selection)
	}
	return out, rows.Err()
}

func ReadRuleSetFiles(ctx context.Context, tx *sql.Tx, slug string, release int, draft, includeTaskRules bool) ([]storage.RuleFileVersion, error) {
	const fields = `SELECT v.logical_path,v.target,v.version,v.merge_mode,v.body,v.author,v.created,v.created_submillis,v.applies_to_labels,v.template_enabled,v.delivery FROM rule_file_versions v `
	stmt := fields + `JOIN rule_set_release_files f ON f.slug=v.slug AND f.logical_path=v.logical_path
		AND f.target=v.target AND f.applies_to_labels=v.applies_to_labels AND f.version=v.version WHERE v.slug=? AND f.release=?`
	args := []any{slug, release}
	if draft {
		stmt = fields + `WHERE v.slug=? AND v.version=(SELECT MAX(d.version) FROM rule_file_versions d
			WHERE d.slug=v.slug AND d.logical_path=v.logical_path AND d.target=v.target AND d.applies_to_labels=v.applies_to_labels)`
		args = []any{slug}
	}
	rows, err := tx.QueryContext(ctx, stmt+" AND (? OR v.applies_to_labels='[]') ORDER BY v.logical_path,v.target,v.applies_to_labels",
		append(args, includeTaskRules)...)
	if err != nil {
		return nil, err
	}
	out := []storage.RuleFileVersion{}
	for rows.Next() {
		var at, submillis int64
		var labels, delivery string
		file := storage.RuleFileVersion{RuleSet: slug}
		if err := rows.Scan(&file.LogicalPath, &file.Target, &file.Version, &file.MergeMode, &file.Body, &file.Author, &at, &submillis, &labels, &file.Template, &delivery); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if err := json.Unmarshal([]byte(labels), &file.AppliesToLabels); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if err := json.Unmarshal([]byte(delivery), &file.RuleDelivery); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		file.CreatedAt = time.UnixMilli(at).UTC().Add(time.Duration(submillis))
		out = append(out, file)
	}
	return out, rows.Err()
}

// ReadReleasedRuleBlocks returns the stored layers in their original merge order.
func ReadReleasedRuleBlocks(ctx context.Context, tx *sql.Tx, scope storage.RuleSetScope, target string, labels []string) ([]storage.RuntimeRuleBlock, error) {
	taskLabels, err := json.Marshal(labels)
	if err != nil {
		return nil, err
	}
	rows, err := tx.QueryContext(ctx, selectedRuleReleases+`
		SELECT slug,repository_id,priority,layer,release,logical_path,target,version,merge_mode,body,default_vars,template_enabled,applies_to_labels,delivery FROM (
			SELECT selected.slug,selected.repository_id,selected.priority,selected.layer,selected.release,
				f.logical_path,f.target,f.version,v.merge_mode,v.body,r.default_vars,v.template_enabled,v.applies_to_labels,v.delivery,
				CASE WHEN v.applies_to_labels<>'[]' THEN 3 ELSE f.target<>'all' END AS phase
			FROM selected_rule_releases selected
			JOIN rule_set_releases r ON r.slug=selected.slug AND r.release=selected.release
			JOIN rule_set_release_files f ON f.slug=selected.slug AND f.release=selected.release
			JOIN rule_file_versions v ON v.slug=f.slug AND v.logical_path=f.logical_path AND v.target=f.target AND v.version=f.version
				AND v.applies_to_labels=f.applies_to_labels
			WHERE f.target IN ('all',?) AND (v.applies_to_labels='[]' OR EXISTS (
				SELECT 1 FROM json_each(v.applies_to_labels) WHERE value IN (SELECT value FROM json_each(?))
			))
			UNION ALL
			SELECT '',repository_id,0,CASE WHEN repository_id='' THEN 3 ELSE 4 END,0,
				logical_path,target,version,merge_mode,body,'{}',template_enabled,'[]',delivery,2 FROM project_rule_overrides
			WHERE project=? AND (repository_id='' OR repository_id=?) AND target IN ('all',?)
		) ORDER BY phase,layer,priority,slug,logical_path,target<>'all',applies_to_labels`,
		scope.Project, scope.Project, scope.RepositoryID, target, string(taskLabels), scope.Project, scope.RepositoryID, target)
	if err != nil {
		return nil, err
	}
	var out []storage.RuntimeRuleBlock
	for rows.Next() {
		var row storage.RuntimeRuleBlock
		var labelsRaw, deliveryRaw string
		file, set := &row.File, &row.Selection
		if err := rows.Scan(&set.RuleSet, &set.RepositoryID, &set.Priority, &row.Layer, &set.Release,
			&file.LogicalPath, &file.Target, &file.Version, &file.MergeMode, &file.Body, &row.Defaults, &file.Template,
			&labelsRaw, &deliveryRaw); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if err := json.Unmarshal([]byte(deliveryRaw), &file.RuleDelivery); err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		if labelsRaw != "[]" {
			if err := json.Unmarshal([]byte(labelsRaw), &file.AppliesToLabels); err != nil {
				return nil, errors.Join(err, rows.Close())
			}
		}
		out = append(out, row)
	}
	return out, rows.Err()
}
