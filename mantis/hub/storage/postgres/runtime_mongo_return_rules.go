// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnRules keeps the catalog, delegation and workspace records in one frozen snapshot.
func (s *Schema) WithVerifiedMongoReturnRules(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnModernRules) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		image := storage.MongoReturnModernRules{Source: source}
		if err := readMongoReturnRuleCatalog(ctx, tx, &image); err != nil {
			return err
		}
		if err := readMongoReturnRulePolicies(ctx, tx, &image); err != nil {
			return err
		}
		if err := readMongoReturnRuleSync(ctx, tx, &image); err != nil {
			return err
		}
		return consume(ctx, image)
	})
}

type mongoReturnReleaseFile struct {
	slug    string
	release int
	storage.RuntimeArchiveRuleFileRef
}

func readMongoReturnRuleCatalog(ctx context.Context, tx pgx.Tx, image *storage.MongoReturnModernRules) error {
	tenant := image.Source.PostgresReturn.Tenant
	sets, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT slug,name,is_global,author,created_at,default_vars
		FROM mantis.rule_sets WHERE tenant_id=$1 ORDER BY slug COLLATE "C"`, func(row pgx.CollectableRow) (storage.RuntimeArchiveRuleSet, error) {
		var value storage.RuntimeArchiveRuleSet
		err := row.Scan(&value.Set.Slug, &value.Set.Name, &value.Set.Global, &value.Set.Author, &value.Set.CreatedAt, &value.Defaults)
		return value, err
	})
	if err != nil {
		return err
	}
	files, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT slug,logical_path,target,selector,version,payload
		FROM mantis.rule_file_versions WHERE tenant_id=$1 ORDER BY slug,logical_path,target,selector,version`, readMongoReturnRuleFile)
	if err != nil {
		return err
	}
	releases, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT slug,release,request_id,fingerprint,notes,author,created_at,default_vars
		FROM mantis.rule_set_releases WHERE tenant_id=$1 ORDER BY slug,release`, readMongoReturnRuleRelease)
	if err != nil {
		return err
	}
	frozen, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT slug,release,logical_path,target,selector,version
		FROM mantis.rule_set_release_files WHERE tenant_id=$1 ORDER BY slug,release,logical_path,target,selector`,
		func(row pgx.CollectableRow) (mongoReturnReleaseFile, error) {
			var value mongoReturnReleaseFile
			err := row.Scan(&value.slug, &value.release, &value.Path, &value.Target, &value.Selector, &value.Version)
			return value, err
		})
	if err != nil {
		return err
	}
	if err := assembleMongoReturnRuleCatalog(image, sets, files, releases, frozen); err != nil {
		return err
	}
	if image.Source.Rows["rule_catalog_receipts"] == 0 {
		return nil
	}
	receipts, err := collectMongoReturnRows(ctx, tx, tenant, returnRuleCatalogReceipts.query, scanRuntimeRuleReceipt)
	if err != nil {
		return err
	}
	index := make(map[string]*storage.RuntimeArchiveRuleSet, len(image.Sets))
	for i := range image.Sets {
		index[image.Sets[i].Set.Slug] = &image.Sets[i]
	}
	for _, entry := range receipts {
		set := index[entry.RuleSet]
		if set == nil || storage.ValidateRuleCatalogReceipt(entry.RuleCatalogReceiptKey, entry.Receipt) != nil {
			return claimFault("SOURCE_MISMATCH", "A PostgreSQL return catalog receipt does not match its rule set.")
		}
		set.Receipts = append(set.Receipts, entry)
	}
	return nil
}

func scanRuntimeRuleReceipt(row pgx.CollectableRow) (storage.RuntimeArchiveRuleCatalogReceipt, error) {
	var entry storage.RuntimeArchiveRuleCatalogReceipt
	err := row.Scan(&entry.RuleSet, &entry.Principal, &entry.Kind, &entry.RequestID, &entry.Fingerprint, &entry.Body)
	return entry, err
}

func assembleMongoReturnRuleCatalog(image *storage.MongoReturnModernRules, sets []storage.RuntimeArchiveRuleSet,
	files []storage.RuntimeArchiveRuleFile, releases []storage.RuntimeArchiveRuleRelease, frozen []mongoReturnReleaseFile) error {
	index := make(map[string]*storage.RuntimeArchiveRuleSet, len(sets))
	for i := range sets {
		index[sets[i].Set.Slug] = &sets[i]
	}
	for _, file := range files {
		set := index[file.File.RuleSet]
		if set == nil {
			return claimFault("SOURCE_MISMATCH", "A PostgreSQL return rule file references an unknown rule set.")
		}
		set.Files = append(set.Files, file)
	}
	for _, release := range releases {
		set := index[release.Release.RuleSet]
		if set == nil || release.Release.Release-1 != len(set.Releases) {
			return claimFault("SOURCE_MISMATCH", "A PostgreSQL return rule release does not have a continuous revision history.")
		}
		set.Releases = append(set.Releases, release)
		set.Set.LatestRelease = release.Release.Release
	}
	for _, file := range frozen {
		set := index[file.slug]
		if set == nil || file.release < 1 || file.release > len(set.Releases) {
			return claimFault("SOURCE_MISMATCH", "A PostgreSQL return frozen rule file references an unknown release.")
		}
		set.Releases[file.release-1].Files = append(set.Releases[file.release-1].Files, file.RuntimeArchiveRuleFileRef)
	}
	image.Sets = sets
	return nil
}

func readMongoReturnRuleFile(row pgx.CollectableRow) (storage.RuntimeArchiveRuleFile, error) {
	var value storage.RuntimeArchiveRuleFile
	var slug, path, target string
	var version int
	var payload []byte
	if err := row.Scan(&slug, &path, &target, &value.Selector, &version, &payload); err != nil {
		return value, err
	}
	if json.Unmarshal(payload, &value.File) != nil || value.File.RuleSet != slug || value.File.LogicalPath != path ||
		value.File.Target != target || value.File.Version != version {
		return value, claimFault("SOURCE_MISMATCH", "A PostgreSQL return rule payload does not match its coordinates.")
	}
	return value, nil
}

func readMongoReturnRuleRelease(row pgx.CollectableRow) (storage.RuntimeArchiveRuleRelease, error) {
	var value storage.RuntimeArchiveRuleRelease
	var notes []byte
	err := row.Scan(&value.Release.RuleSet, &value.Release.Release, &value.RequestID, &value.Fingerprint,
		&notes, &value.Release.Author, &value.Release.CreatedAt, &value.Defaults)
	value.Release.Notes = string(notes)
	return value, err
}

func readMongoReturnRulePolicies(ctx context.Context, tx pgx.Tx, image *storage.MongoReturnModernRules) error {
	tenant := image.Source.PostgresReturn.Tenant
	var err error
	image.Bindings, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,repository_id,slug,pinned_release,priority
		FROM mantis.project_rule_sets WHERE tenant_id=$1 ORDER BY project_id,repository_id,slug`,
		func(row pgx.CollectableRow) (storage.RuleSetBinding, error) {
			var value storage.RuleSetBinding
			err := row.Scan(&value.Project, &value.RepositoryID, &value.RuleSet, &value.PinnedRelease, &value.Priority)
			return value, err
		})
	if err != nil {
		return err
	}
	image.Overrides, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,repository_id,logical_path,target,version,author,modified_at,payload
		FROM mantis.project_rule_overrides WHERE tenant_id=$1 ORDER BY project_id,repository_id,logical_path,target`, readMongoReturnRuleOverride)
	if err != nil {
		return err
	}
	image.Grants, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT g.project_id,t.agent_id,g.resource,g.resource_id,g.action,g.channel,g.enabled,g.version,
		t.token_id,t.token_hash FROM mantis.rule_grants g JOIN mantis.agent_tokens t USING(tenant_id,token_id)
		WHERE g.tenant_id=$1 ORDER BY g.project_id,t.agent_id,g.resource,g.resource_id,g.action,g.channel`,
		func(row pgx.CollectableRow) (storage.MongoReturnRuleGrant, error) {
			var value storage.MongoReturnRuleGrant
			err := row.Scan(&value.Project, &value.AgentID, &value.Resource, &value.ResourceID, &value.Action, &value.Channel,
				&value.Enabled, &value.Version, &value.TokenID, &value.CredentialDigest)
			return value, err
		})
	return err
}

func readMongoReturnRuleOverride(row pgx.CollectableRow) (storage.RuntimeArchiveRuleOverride, error) {
	var value storage.RuntimeArchiveRuleOverride
	var project, repository, path, target string
	var version int
	var payload []byte
	if err := row.Scan(&project, &repository, &path, &target, &version, &value.Author, &value.ModifiedAt, &payload); err != nil {
		return value, err
	}
	if json.Unmarshal(payload, &value.Override) != nil || value.Override.Project != project || value.Override.RepositoryID != repository ||
		value.Override.LogicalPath != path || value.Override.Target != target || value.Override.Version != version {
		return value, claimFault("SOURCE_MISMATCH", "A PostgreSQL return rule override payload does not match its coordinates.")
	}
	return value, nil
}

func readMongoReturnRuleSync(ctx context.Context, tx pgx.Tx, image *storage.MongoReturnModernRules) error {
	tenant := image.Source.PostgresReturn.Tenant
	var err error
	image.SyncStates, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT `+runtimeRuleSyncFields+` FROM mantis.rule_sync_states
		WHERE tenant_id=$1 ORDER BY project_id,repository_id,principal_id,machine,workspace_id,target`,
		func(row pgx.CollectableRow) (storage.RuleSyncReceipt, error) { return scanRuntimeRuleSync(row) })
	if err != nil {
		return err
	}
	image.SyncReceipts, err = readMongoReturnReceipts(ctx, tx, tenant, returnRuleReceiptPredicate)
	if err != nil {
		return err
	}
	image.SyncEvents, err = collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,cursor,actor,kind,status,created_at
		FROM mantis.project_events WHERE tenant_id=$1 AND kind='rule.synced' ORDER BY project_id,cursor`,
		func(row pgx.CollectableRow) (storage.MongoReturnRuleSyncEvent, error) {
			var value storage.MongoReturnRuleSyncEvent
			err := row.Scan(&value.Project, &value.Cursor, &value.Actor, &value.Kind, &value.Status, &value.At)
			return value, err
		})
	return err
}
