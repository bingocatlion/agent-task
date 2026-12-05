// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/json"

	"mantis.local/mantis/hub/storage"
)

func scyllaStageRules(image storage.RuntimeArchive) ([]storage.CutoverTable, error) {
	modern, _, err := runtimeStageModernRules(image)
	if err != nil {
		return nil, err
	}
	legacy := runtimeStageLegacyRules(image)
	if len(image.LegacyRuleReceipts) != 0 {
		receipts, err := runtimeStageLegacyRuleReceipts(image)
		if err != nil {
			return nil, err
		}
		legacy = append(legacy, receipts)
	}
	return append(legacy, modern...), nil
}

// runtimeStageModernRules builds native SQL batches and records the number of source rows in each.
func runtimeStageModernRules(image storage.RuntimeArchive) ([]storage.CutoverTable, map[string]int64, error) {
	var sets, files, catalogReceipts, releases, frozen, bindings, overrides, grants [][]any
	for _, row := range image.RuleSets {
		set := row.Set
		sets = append(sets, []any{image.Tenant, set.Slug, set.Name, set.Global, set.Author, set.CreatedAt, row.Defaults})
		for _, prior := range row.Receipts {
			key := prior.RuleCatalogReceiptKey
			if err := storage.ValidateRuleCatalogReceipt(key, prior.Receipt); err != nil || key.RuleSet != set.Slug {
				return nil, nil, claimFault("SOURCE_MISMATCH", "A rule catalog receipt does not match its rule set.")
			}
			catalogReceipts = append(catalogReceipts, []any{image.Tenant, key.RuleSet, key.Principal, key.Kind,
				key.RequestID, prior.Fingerprint, prior.Body})
		}
		for _, entry := range row.Files {
			file := entry.File
			body, err := json.Marshal(file)
			if err != nil {
				return nil, nil, err
			}
			files = append(files, []any{image.Tenant, set.Slug, file.LogicalPath, file.Target, entry.Selector, file.Version, string(body)})
		}
		for _, entry := range row.Releases {
			release := entry.Release
			releases = append(releases, []any{image.Tenant, set.Slug, release.Release, entry.RequestID, entry.Fingerprint,
				[]byte(release.Notes), release.Author, release.CreatedAt, entry.Defaults})
			for _, ref := range entry.Files {
				frozen = append(frozen, []any{image.Tenant, set.Slug, release.Release, ref.Path, ref.Target, ref.Selector, ref.Version})
			}
		}
	}
	for _, project := range image.Projects {
		for _, binding := range project.RuleBindings {
			bindings = append(bindings, []any{image.Tenant, binding.Project, binding.RepositoryID,
				binding.RuleSet, binding.PinnedRelease, binding.Priority})
		}
		for _, entry := range project.RuleOverrides {
			row := entry.Override
			payload, err := json.Marshal(row)
			if err != nil {
				return nil, nil, err
			}
			overrides = append(overrides, []any{image.Tenant, row.Project, row.RepositoryID, row.LogicalPath,
				row.Target, row.Version, entry.Author, entry.ModifiedAt, string(payload)})
		}
	}
	for _, row := range image.RuleGrants {
		grants = append(grants, []any{image.Tenant, row.TokenID, row.Project, row.Resource,
			row.ResourceID, row.Action, row.Channel, row.Enabled, row.Version})
	}

	var tables []storage.CutoverTable
	counts := make(map[string]int64)
	add := func(name, columns string, rows [][]any) {
		tables = append(tables, scyllaStageTable(name, columns, rows))
		counts[name] = int64(len(rows))
	}
	if len(sets) != 0 {
		add("rule_sets", "slug name is_global author created_at default_vars", sets)
		add("rule_file_versions", "slug logical_path target selector version payload", files)
		add("rule_set_releases", "slug release request_id fingerprint notes author created_at default_vars", releases)
		add("rule_set_release_files", "slug release logical_path target selector version", frozen)
	}
	if len(catalogReceipts) != 0 {
		add("rule_catalog_receipts", "slug principal_id kind request_id fingerprint body", catalogReceipts)
	}
	if len(bindings) != 0 {
		add("project_rule_sets", "project_id repository_id slug pinned_release priority", bindings)
	}
	if len(overrides) != 0 {
		add("project_rule_overrides", "project_id repository_id logical_path target version author modified_at payload", overrides)
	}
	if len(grants) != 0 {
		add("rule_grants", "token_id project_id resource resource_id action channel enabled version", grants)
	}

	if len(image.RuleSyncStates) != 0 {
		rows := make([][]any, 0, len(image.RuleSyncStates))
		for _, row := range image.RuleSyncStates {
			rows = append(rows, []any{image.Tenant, row.Project, row.RepositoryID, row.Principal, row.Machine,
				row.WorkspaceID, row.Target, row.ClaudeMode, row.ManifestDigest, row.Revision, row.RequestID, row.SyncedAt})
		}
		add("rule_sync_states", "project_id repository_id principal_id machine workspace_id target claude_mode manifest_digest revision request_id synced_at", rows)
	}

	return tables, counts, nil
}

// runtimeStageLegacyRules prepares the literal rule history and project binding rows.
func runtimeStageLegacyRules(image storage.RuntimeArchive) []storage.CutoverTable {
	if len(image.LegacyRules) == 0 {
		return nil
	}
	var revisions, bindings [][]any
	for _, row := range image.LegacyRules {
		revisions = append(revisions, []any{image.Tenant, row.Slug, row.Version, []byte(row.Body), row.Author, row.Created})
	}
	for _, project := range image.Projects {
		for _, binding := range project.LegacyBindings {
			bindings = append(bindings, []any{image.Tenant, binding.Project, binding.Slug, binding.Version, binding.Priority})
		}
	}
	return []storage.CutoverTable{
		scyllaStageTable("rules", "slug version body author created_at", revisions),
		scyllaStageTable("rule_bindings", "project_id slug version position", bindings),
	}
}

func runtimeStageLegacyRuleReceipts(image storage.RuntimeArchive) (storage.CutoverTable, error) {
	if err := storage.ValidateLegacyRuleReceipts(image.LegacyRules, image.LegacyRuleReceipts); err != nil {
		return storage.CutoverTable{}, err
	}
	rows := make([][]any, 0, len(image.LegacyRuleReceipts))
	for _, row := range image.LegacyRuleReceipts {
		rows = append(rows, []any{image.Tenant, row.RuleSet, row.Principal, row.Kind, row.RequestID, row.Fingerprint, row.Body})
	}
	return scyllaStageTable("legacy_rule_publish_receipts", "slug principal_id kind request_id fingerprint body", rows), nil
}
