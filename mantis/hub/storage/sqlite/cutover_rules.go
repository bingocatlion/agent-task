// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

var cutoverRuleProjections = []struct {
	source string
	cutoverProjection
	read func(*sql.Rows, string) ([]any, error)
}{
	{"rules", cutoverProjection{"rules", "slug version body author created_at",
		`SELECT slug,version,CAST(body AS BLOB),author,created FROM rules ORDER BY slug,version`}, nil},
	{"legacy_rule_publish_receipts", cutoverProjection{"legacy_rule_publish_receipts", "slug principal_id kind request_id fingerprint body",
		`SELECT slug,principal_id,kind,request_id,fingerprint,body FROM legacy_rule_publish_receipts
		 ORDER BY slug,principal_id,kind,request_id`}, nil},
	{"rule_bindings", cutoverProjection{"rule_bindings", "project_id slug version position",
		`SELECT project,slug,version,position FROM rule_bindings ORDER BY project,position,slug`}, nil},
	{"rule_sets", cutoverProjection{"rule_sets", "slug name is_global author created_at default_vars",
		`SELECT slug,name,is_global,author,created,default_vars FROM rule_sets ORDER BY slug`}, nil},
	{"rule_catalog_receipts", cutoverProjection{"rule_catalog_receipts", "slug principal_id kind request_id fingerprint body",
		`SELECT slug,principal_id,kind,request_id,fingerprint,body FROM rule_catalog_receipts
		 ORDER BY slug,principal_id,kind,request_id`}, nil},
	{"rule_file_versions", cutoverProjection{"rule_file_versions", "slug logical_path target selector version payload",
		`SELECT slug,logical_path,target,applies_to_labels,version,merge_mode,body,author,created,template_enabled,delivery,created_submillis
		 FROM rule_file_versions ORDER BY slug,logical_path,target,applies_to_labels,version`}, cutoverRuleFile},
	{"rule_set_releases", cutoverProjection{"rule_set_releases", "slug release request_id fingerprint notes author created_at default_vars",
		`SELECT slug,release,request_id,fingerprint,CAST(notes AS BLOB),author,created,default_vars,created_submillis FROM rule_set_releases ORDER BY slug,release`}, nil},
	{"rule_set_release_files", cutoverProjection{"rule_set_release_files", "slug release logical_path target selector version",
		`SELECT slug,release,logical_path,target,applies_to_labels,version FROM rule_set_release_files
		 ORDER BY slug,release,logical_path,target,applies_to_labels`}, nil},
	{"project_rule_sets", cutoverProjection{"project_rule_sets", "project_id repository_id slug pinned_release priority",
		`SELECT project,repository_id,slug,pinned_release,priority FROM project_rule_sets ORDER BY project,repository_id,slug`}, nil},
	{"project_rule_overrides", cutoverProjection{"project_rule_overrides", "project_id repository_id logical_path target version author modified_at payload",
		`SELECT project,repository_id,logical_path,target,version,merge_mode,body,author,updated,template_enabled,delivery
		 FROM project_rule_overrides ORDER BY project,repository_id,logical_path,target`}, cutoverRuleOverride},
	{"credential_grants", cutoverProjection{"rule_grants", "token_id project_id resource resource_id action channel enabled version",
		`SELECT c.token_id,g.project,g.resource,g.resource_id,g.action,g.channel,g.enabled,g.version
		 FROM credential_grants g LEFT JOIN agent_credentials c ON c.token_hash=g.credential_hash
		 ORDER BY c.token_id,g.project,g.resource,g.resource_id,g.action,g.channel`}, nil},
	{"rule_sync_states", cutoverProjection{"rule_sync_states",
		"project_id repository_id principal_id machine workspace_id target claude_mode manifest_digest revision request_id synced_at",
		`SELECT project,repository_id,principal,machine,workspace_id,target,claude_mode,manifest_digest,revision,request_id,synced_at,synced_submillis
		 FROM rule_sync_states ORDER BY project,repository_id,principal,machine,workspace_id,target`}, nil},
}

func projectCutoverRules(db *sql.DB, tenant string, image *storage.CutoverImage, version int) {
	for _, relation := range cutoverRuleProjections {
		if image.Deferred[relation.source] == 0 {
			continue
		}
		projection := relation.cutoverProjection
		if version < 46 {
			projection.query = strings.NewReplacer("created_submillis", "0", "synced_submillis", "0").Replace(projection.query)
		}
		table := cutoverTables(db, tenant, []cutoverProjection{projection})[0]
		read := relation.read
		if projection.target == "rule_set_releases" || projection.target == "rule_sync_states" {
			read = func(rows *sql.Rows, tenant string) ([]any, error) {
				return cutoverPreciseRuleTimestamp(rows, tenant, projection.columns)
			}
		}
		if read != nil {
			table.Open = func(ctx context.Context) (storage.CutoverRows, error) {
				rows, err := db.QueryContext(ctx, projection.query)
				if err != nil {
					return nil, err
				}
				return &cutoverRuleRows{Rows: rows, tenant: tenant, read: read}, nil
			}
		}
		image.Tables = append(image.Tables, table)
		delete(image.Deferred, relation.source)
	}
	image.Tables = append(image.Tables, cutoverCommandReceipts(db, tenant, "rule_command_receipts", cutoverRuleReceiptKinds))
}

func cutoverPreciseRuleTimestamp(rows *sql.Rows, tenant, fields string) ([]any, error) {
	columns := strings.Fields(fields)
	timestamp := slices.Index(columns, "created_at")
	if timestamp < 0 {
		timestamp = slices.Index(columns, "synced_at")
	}
	reader := cutoverRows{Rows: rows, tenant: tenant, columns: append(columns, "submillis")}
	values, err := reader.Values()
	if err != nil {
		return nil, err
	}
	values[timestamp+1] = values[timestamp+1].(time.Time).Add(time.Duration(values[len(values)-1].(int64)))
	return values[:len(values)-1], nil
}

type cutoverRuleRows struct {
	*sql.Rows
	tenant string
	read   func(*sql.Rows, string) ([]any, error)
}

func (r *cutoverRuleRows) Values() ([]any, error) {
	return r.read(r.Rows, r.tenant)
}

func cutoverRuleFile(rows *sql.Rows, tenant string) ([]any, error) {
	var file storage.RuleFileVersion
	var selector, delivery []byte
	var created, submillis int64
	if err := rows.Scan(&file.RuleSet, &file.LogicalPath, &file.Target, &selector, &file.Version, &file.MergeMode,
		&file.Body, &file.Author, &created, &file.Template, &delivery, &submillis); err != nil {
		return nil, err
	}
	if json.Unmarshal(selector, &file.AppliesToLabels) != nil || json.Unmarshal(delivery, &file.RuleDelivery) != nil {
		return nil, errors.New("frozen rule file has invalid selector or delivery metadata")
	}
	file.CreatedAt = time.UnixMilli(created).UTC().Add(time.Duration(submillis))
	payload, err := json.Marshal(file)
	if err != nil {
		return nil, err
	}
	return []any{tenant, file.RuleSet, file.LogicalPath, file.Target, string(selector), file.Version, string(payload)}, nil
}

func cutoverRuleOverride(rows *sql.Rows, tenant string) ([]any, error) {
	var rule storage.RuleOverride
	var author string
	var updated int64
	var template bool
	var delivery []byte
	if err := rows.Scan(&rule.Project, &rule.RepositoryID, &rule.LogicalPath, &rule.Target, &rule.Version, &rule.MergeMode,
		&rule.Body, &author, &updated, &template, &delivery); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(delivery, &rule.RuleDelivery); err != nil {
		return nil, errors.New("frozen rule override has invalid delivery metadata")
	}
	rule.Template = &template
	payload, err := json.Marshal(rule)
	if err != nil {
		return nil, err
	}
	return []any{tenant, rule.Project, rule.RepositoryID, rule.LogicalPath, rule.Target, rule.Version,
		author, time.UnixMilli(updated).UTC(), string(payload)}, nil
}
