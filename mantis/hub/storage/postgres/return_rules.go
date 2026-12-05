// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/json"
	"errors"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnRuleReceiptPredicate = `kind='report_rule_sync'`

var returnRuleCatalogReceipts = returnProjection{"rule_catalog_receipts", "slug principal_id kind request_id fingerprint body",
	`SELECT slug,principal_id,kind,request_id,fingerprint,body FROM mantis.rule_catalog_receipts
		WHERE tenant_id=$1 ORDER BY slug,principal_id,kind,request_id`}

var returnLegacyRuleReceipts = returnProjection{"legacy_rule_publish_receipts", "slug principal_id kind request_id fingerprint body",
	`SELECT slug,principal_id,kind,request_id,fingerprint,body FROM mantis.legacy_rule_publish_receipts
		WHERE tenant_id=$1 ORDER BY slug,principal_id,kind,request_id`}

var returnRuleProjections = []returnProjection{
	{"rule_sets", "slug name is_global author created default_vars", `SELECT slug,name,is_global,author,created_at,default_vars
		FROM mantis.rule_sets WHERE tenant_id=$1 ORDER BY slug`},
	{"rule_set_releases", "slug release request_id fingerprint notes author created default_vars created_submillis", `SELECT slug,release,request_id,fingerprint,
		notes,author,created_at,default_vars,EXTRACT(MICROSECONDS FROM created_at)::bigint % 1000 * 1000
		FROM mantis.rule_set_releases WHERE tenant_id=$1 ORDER BY slug,release`},
	{"rule_set_release_files", "slug release logical_path target applies_to_labels version", `SELECT slug,release,logical_path,target,selector,version
		FROM mantis.rule_set_release_files WHERE tenant_id=$1 ORDER BY slug,release,logical_path,target,selector`},
	{"project_rule_sets", "project repository_id slug pinned_release priority", `SELECT project_id,repository_id,slug,pinned_release,priority
		FROM mantis.project_rule_sets WHERE tenant_id=$1 ORDER BY project_id,repository_id,slug`},
	{"credential_grants", "credential_hash project resource resource_id action channel enabled version", `SELECT t.token_hash,g.project_id,g.resource,g.resource_id,g.action,g.channel,g.enabled,g.version
		FROM mantis.rule_grants g JOIN mantis.agent_tokens t USING(tenant_id,token_id)
		WHERE g.tenant_id=$1 ORDER BY t.token_hash,g.project_id,g.resource,g.resource_id,g.action,g.channel`},
	{"rule_sync_states", "project repository_id principal machine workspace_id target claude_mode manifest_digest revision request_id synced_at synced_submillis",
		`SELECT project_id,repository_id,principal_id,machine,workspace_id,target,claude_mode,manifest_digest,revision,request_id,synced_at,
		EXTRACT(MICROSECONDS FROM synced_at)::bigint % 1000 * 1000 FROM mantis.rule_sync_states
		WHERE tenant_id=$1 ORDER BY project_id,repository_id,principal_id,machine,workspace_id,target`},
}

var returnRulePayloads = []protectedReturnProjection{
	{"rule_file_versions", returnProjection{"rule_file_versions", "slug logical_path target applies_to_labels version merge_mode body author created template_enabled delivery created_submillis",
		`SELECT slug,logical_path,target,selector,version,payload FROM mantis.rule_file_versions
		WHERE tenant_id=$1 ORDER BY slug,logical_path,target,selector,version`}, returnRuleFile},
	{"project_rule_overrides", returnProjection{"project_rule_overrides", "project repository_id logical_path target version merge_mode body author updated template_enabled delivery",
		`SELECT project_id,repository_id,logical_path,target,version,author,modified_at,payload FROM mantis.project_rule_overrides
		WHERE tenant_id=$1 ORDER BY project_id,repository_id,logical_path,target`}, returnRuleOverride},
}

func returnRuleTables(tx pgx.Tx, tenant string) []storage.CutoverTable {
	tables := returnTables(tx, tenant, returnRuleProjections[:1])
	tables = append(tables, returnProtectedTables(tx, tenant, returnContentKeys{}, returnRulePayloads)...)
	tables = append(tables, returnTables(tx, tenant, returnRuleProjections[1:])...)
	return append(tables, returnJSONReceipts(tx, tenant, "rule_command_receipts", returnRuleReceiptPredicate))
}

func returnRuleFile(_ returnContentKeys, row pgx.Rows) ([]any, error) {
	var slug, path, target, selector string
	var version int
	var raw []byte
	if err := row.Scan(&slug, &path, &target, &selector, &version, &raw); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	var file storage.RuleFileVersion
	var labels []string
	if json.Unmarshal(raw, &file) != nil || json.Unmarshal([]byte(selector), &labels) != nil ||
		file.RuleSet != slug || file.LogicalPath != path || file.Target != target || file.Version != version ||
		file.CreatedAt.IsZero() || !slices.Equal(file.AppliesToLabels, labels) {
		return nil, errors.New("a frozen PostgreSQL rule file does not match its stored coordinates")
	}
	delivery, err := json.Marshal(file.RuleDelivery)
	if err != nil {
		return nil, err
	}
	return []any{slug, path, target, selector, version, file.MergeMode, file.Body, file.Author, file.CreatedAt,
		file.Template, string(delivery), file.CreatedAt.Nanosecond() % int(time.Millisecond)}, nil
}

func returnRuleOverride(_ returnContentKeys, row pgx.Rows) ([]any, error) {
	var project, repository, path, target, author string
	var version int
	var at time.Time
	var raw []byte
	if err := row.Scan(&project, &repository, &path, &target, &version, &author, &at, &raw); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	var rule storage.RuleOverride
	if json.Unmarshal(raw, &rule) != nil || rule.Project != project || rule.RepositoryID != repository ||
		rule.LogicalPath != path || rule.Target != target || rule.Version != version {
		return nil, errors.New("a frozen PostgreSQL rule override does not match its stored coordinates")
	}
	delivery, err := json.Marshal(rule.RuleDelivery)
	if err != nil {
		return nil, err
	}
	return []any{project, repository, path, target, version, rule.MergeMode, rule.Body, author, at, rule.Template != nil && *rule.Template, string(delivery)}, nil
}
