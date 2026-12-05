// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func projectArchiveRuleSets(ctx context.Context, records map[string][]byte,
	authors map[string]storage.RuntimeArchiveAgent) ([]storage.RuntimeArchiveRuleSet, error) {
	if len(records) == 0 {
		return nil, nil
	}
	slugs, err := decodeArchiveValue[[]string](records[ruleSetDirectoryKey])
	if err != nil || len(slugs) == 0 {
		return nil, ErrNodeIntegrity
	}
	delete(records, ruleSetDirectoryKey)
	files, err := collectArchiveRuleFiles(ctx, records, authors)
	if err != nil {
		return nil, err
	}
	receipts, err := collectArchiveRuleCatalogReceipts(ctx, records, authors)
	if err != nil {
		return nil, err
	}
	result := make([]storage.RuntimeArchiveRuleSet, 0, len(slugs))
	for i, slug := range slugs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !storage.ValidRuntimeIdentifier(slug) || (i != 0 && slugs[i-1] >= slug) {
			return nil, ErrNodeIntegrity
		}
		key := runtimeRuleSetKey(slug)
		set, err := decodeArchiveValue[runtimeRuleSet](records[key])
		if err != nil || !validRuntimeRuleSet(slug, set) {
			return nil, ErrNodeIntegrity
		}
		if _, err := decodeRuntimeRuleDefaults(set.Defaults); err != nil {
			return nil, ErrNodeIntegrity
		}
		delete(records, key)
		drafts := files[slug]
		if !archiveRuleDraftHeadsMatch(set.Drafts, drafts) {
			return nil, ErrNodeIntegrity
		}
		releases, err := collectArchiveRuleReleases(ctx, set, records, drafts)
		if err != nil {
			return nil, err
		}
		published := storage.RuntimeArchiveRuleSet{Set: set.RuleSet, Defaults: set.Defaults, Releases: releases, Receipts: receipts[slug]}
		for _, ref := range sortedArchiveRuleRefs(drafts) {
			published.Files = append(published.Files, storage.RuntimeArchiveRuleFile{File: drafts[ref], Selector: ref.Selector})
		}
		result = append(result, published)
		delete(files, slug)
		delete(receipts, slug)
	}
	if len(records) != 0 || len(files) != 0 || len(receipts) != 0 {
		return nil, ErrNodeIntegrity
	}
	return result, nil
}

func collectArchiveRuleCatalogReceipts(ctx context.Context, records map[string][]byte,
	authors map[string]storage.RuntimeArchiveAgent) (map[string][]storage.RuntimeArchiveRuleCatalogReceipt, error) {
	var keys []string
	for key := range records {
		kind, _, _ := strings.Cut(key, "/")
		if storage.IsRuleCatalogReceipt(kind) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	out := make(map[string][]storage.RuntimeArchiveRuleCatalogReceipt)
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		kind, coordinate, _ := strings.Cut(key, "/")
		slug, coordinate, _ := strings.Cut(coordinate, "/")
		principal, request, _ := strings.Cut(coordinate, "/")
		catalogKey := storage.RuleCatalogReceiptKey{RuleSet: slug, Principal: principal, Kind: kind, RequestID: request}
		receipt, err := decodeArchiveValue[storage.Receipt](records[key])
		_, known := authors[principal]
		if err != nil || (!known && principal != "@owner") || storage.ValidateRuleCatalogReceipt(catalogKey, receipt) != nil {
			return nil, ErrNodeIntegrity
		}
		out[slug] = append(out[slug], storage.RuntimeArchiveRuleCatalogReceipt{RuleCatalogReceiptKey: catalogKey, Receipt: receipt})
		delete(records, key)
	}
	return out, nil
}

func collectArchiveRuleFiles(ctx context.Context, records map[string][]byte,
	authors map[string]storage.RuntimeArchiveAgent) (map[string]map[runtimeRuleFileRef]storage.RuleFileVersion, error) {
	files := make(map[string]map[runtimeRuleFileRef]storage.RuleFileVersion)
	for key, raw := range records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !strings.HasPrefix(key, "rule-file/") {
			continue
		}
		file, err := decodeArchiveValue[storage.RuleFileVersion](raw)
		ref := runtimeRuleFileRef{Path: file.LogicalPath, Target: file.Target, Selector: encodeRuntimeRuleSelector(file.AppliesToLabels), Version: file.Version}
		_, knownAuthor := authors[file.Author]
		if err != nil || !knownAuthor || !validRuntimeRuleRefs([]runtimeRuleFileRef{ref}) || !matchesRuntimeRuleFile(file.RuleSet, ref, file) ||
			runtimeRuleVersionKey(file.RuleSet, ref) != key {
			return nil, ErrNodeIntegrity
		}
		if files[file.RuleSet] == nil {
			files[file.RuleSet] = make(map[runtimeRuleFileRef]storage.RuleFileVersion)
		}
		files[file.RuleSet][ref] = file
		delete(records, key)
	}
	return files, nil
}

func sortedArchiveRuleRefs(files map[runtimeRuleFileRef]storage.RuleFileVersion) []runtimeRuleFileRef {
	refs := slices.Collect(maps.Keys(files))
	slices.SortFunc(refs, func(a, b runtimeRuleFileRef) int {
		return cmp.Or(compareRuntimeRuleRefs(a, b), cmp.Compare(a.Version, b.Version))
	})
	return refs
}

func archiveRuleDraftHeadsMatch(heads []runtimeRuleFileRef, files map[runtimeRuleFileRef]storage.RuleFileVersion) bool {
	refs := sortedArchiveRuleRefs(files)
	seen := make([]runtimeRuleFileRef, 0, len(heads))
	for i, ref := range refs {
		var prior int
		if i > 0 && compareRuntimeRuleRefs(refs[i-1], ref) == 0 {
			prior = refs[i-1].Version
		}
		if ref.Version != prior+1 {
			return false
		}
		if i+1 == len(refs) || compareRuntimeRuleRefs(ref, refs[i+1]) != 0 {
			seen = append(seen, ref)
		}
	}
	return slices.Equal(seen, heads)
}

func collectArchiveRuleReleases(ctx context.Context, set runtimeRuleSet, records map[string][]byte,
	files map[runtimeRuleFileRef]storage.RuleFileVersion) ([]storage.RuntimeArchiveRuleRelease, error) {
	var releases []storage.RuntimeArchiveRuleRelease
	for revision := 1; revision <= set.LatestRelease; revision++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := runtimeRuleReleaseKey(set.Slug, revision)
		row, err := decodeArchiveValue[runtimeRuleRelease](records[key])
		if err != nil || !validRuntimeRuleRelease(set.Slug, revision, row) {
			return nil, ErrNodeIntegrity
		}
		if _, err := decodeRuntimeRuleDefaults(row.Defaults); err != nil {
			return nil, ErrNodeIntegrity
		}
		receiptKey := runtimeRuleReleaseReceiptKey(set.Slug, row.RequestID)
		receipt, err := decodeArchiveValue[runtimeRuleReleaseReceipt](records[receiptKey])
		if err != nil || receipt.Release != revision || receipt.Fingerprint != row.Fingerprint {
			return nil, ErrNodeIntegrity
		}
		release := storage.RuntimeArchiveRuleRelease{Release: row.RuleSetRelease, RequestID: row.RequestID,
			Fingerprint: row.Fingerprint, Defaults: row.Defaults}
		for _, ref := range row.Files {
			if _, ok := files[ref]; !ok {
				return nil, ErrNodeIntegrity
			}
			release.Files = append(release.Files, storage.RuntimeArchiveRuleFileRef(ref))
		}
		releases = append(releases, release)
		delete(records, key)
		delete(records, receiptKey)
	}
	return releases, nil
}

func projectArchiveRuleBindings(ctx context.Context, out *storage.RuntimeArchive, projects map[string]*archiveProject,
	records map[string][]byte) error {
	if len(records) == 0 {
		return nil
	}
	latest := make(map[string]int, len(out.RuleSets))
	for _, rules := range out.RuleSets {
		latest[rules.Set.Slug] = rules.Set.LatestRelease
	}
	for i := range out.Projects {
		if err := ctx.Err(); err != nil {
			return err
		}
		project := &out.Projects[i]
		id := project.Project.ID
		body, found := records[id]
		if !found {
			continue
		}
		bindings, err := decodeArchiveValue[[]storage.RuleSetBinding](body)
		if err != nil || !validRuntimeRuleBindings(id, bindings) {
			return ErrNodeIntegrity
		}
		for _, binding := range bindings {
			version := latest[binding.RuleSet]
			if version == 0 || (binding.PinnedRelease != nil && *binding.PinnedRelease > version) {
				return ErrNodeIntegrity
			}
			if binding.RepositoryID != "" {
				if _, ok := projects[id].repositories[binding.RepositoryID]; !ok {
					return ErrNodeIntegrity
				}
			}
		}
		project.RuleBindings = bindings
		delete(records, id)
	}
	if len(records) != 0 {
		return ErrNodeIntegrity
	}
	return nil
}

func projectArchiveRuleOverrides(ctx context.Context, out *storage.RuntimeArchive, indexes, records map[string][]byte,
	authors map[string]storage.RuntimeArchiveAgent) error {
	if len(indexes) == 0 && len(records) == 0 {
		return nil
	}
	for i := range out.Projects {
		project := &out.Projects[i]
		repos := []string{""}
		for _, repository := range project.Repositories {
			repos = append(repos, repository.ID)
		}
		for _, repo := range repos {
			if err := ctx.Err(); err != nil {
				return err
			}
			index := ruleOverrideIndexKey(project.Project.ID, repo)
			raw, found := indexes[index]
			if !found {
				continue
			}
			refs, err := decodeArchiveValue[[]storage.RuleOverrideKey](raw)
			if err != nil || !validRuleOverrideRefs(repo, refs) {
				return ErrNodeIntegrity
			}
			for _, ref := range refs {
				if err := ctx.Err(); err != nil {
					return err
				}
				key := ruleOverrideKey(project.Project.ID, ref)
				row, err := decodeArchiveValue[runtimeRuleOverride](records[key])
				author, known := authors[row.Author]
				if err != nil || !known || (!author.Owner && author.Home != project.Project.ID) || !row.matches(project.Project.ID, ref) {
					return ErrNodeIntegrity
				}
				project.RuleOverrides = append(project.RuleOverrides, storage.RuntimeArchiveRuleOverride{Override: row.Value,
					Author: row.Author, ModifiedAt: row.ModifiedAt})
				delete(records, key)
			}
			delete(indexes, index)
		}
	}
	if len(indexes) != 0 || len(records) != 0 {
		return ErrNodeIntegrity
	}
	return nil
}

func projectArchiveRuleGrants(ctx context.Context, out *storage.RuntimeArchive, records map[string][]byte,
	agents map[string]storage.RuntimeArchiveAgent) error {
	if len(records) == 0 {
		return nil
	}
	primaries := make(map[string]storage.RuntimeArchiveCredential)
	for _, token := range out.Authority.Credentials {
		if (token.Primary || token.Generation == 1) && token.Generation > primaries[token.AgentID].Generation {
			primaries[token.AgentID] = token
		}
	}
	sets := make(map[string]bool, len(out.RuleSets))
	for _, set := range out.RuleSets {
		sets[set.Set.Slug] = true
	}
	for _, id := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return err
		}
		bucket, err := decodeArchiveValue[runtimeRuleGrantBucket](records[id])
		primary, found := primaries[id]
		if err != nil || !bucket.valid(id) || !found || agents[id].Home != bucket.Project ||
			bucket.Project != primary.Project || bucket.TokenID != primary.ID || bucket.Generation != primary.Generation {
			return ErrNodeIntegrity
		}
		for _, row := range bucket.Grants {
			if row.Resource == storage.RuleSetResource && !sets[row.ResourceID] {
				return ErrNodeIntegrity
			}
			out.RuleGrants = append(out.RuleGrants, storage.RuntimeArchiveRuleGrant{RuleGrant: row, TokenID: bucket.TokenID})
		}
	}
	return nil
}
