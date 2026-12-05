// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
)

// mongoRuleArchiveRows holds authoritative rule catalog and confirmation records from BSON.
type mongoRuleArchiveRows struct {
	ruleSets            map[ruleSetID]ruleSetDocument
	ruleFiles           map[ruleFileVersionID]ruleFileDocument
	ruleReleases        map[ruleReleaseID]ruleReleaseDocument
	ruleReleaseFiles    map[ruleReleaseFileID]ruleReleaseFile
	ruleBindings        map[ruleSetBindingID]ruleSetBindingDocument
	ruleOverrides       map[ruleOverrideID]ruleOverrideDocument
	ruleGrants          map[ruleGrantID]ruleGrantDocument
	ruleSyncStates      map[ruleSyncID]ruleSyncDocument
	ruleSyncReceipts    map[receiptID]taskResultReceipt
	ruleCatalogReceipts map[receiptID]taskResultReceipt
}

// newMongoRuleArchiveRows prepares the filtered archive collections.
func newMongoRuleArchiveRows() mongoRuleArchiveRows {
	return mongoRuleArchiveRows{ruleSets: make(map[ruleSetID]ruleSetDocument), ruleFiles: make(map[ruleFileVersionID]ruleFileDocument),
		ruleReleases: make(map[ruleReleaseID]ruleReleaseDocument), ruleReleaseFiles: make(map[ruleReleaseFileID]ruleReleaseFile),
		ruleBindings: make(map[ruleSetBindingID]ruleSetBindingDocument), ruleOverrides: make(map[ruleOverrideID]ruleOverrideDocument),
		ruleGrants: make(map[ruleGrantID]ruleGrantDocument), ruleSyncStates: make(map[ruleSyncID]ruleSyncDocument),
		ruleSyncReceipts: make(map[receiptID]taskResultReceipt), ruleCatalogReceipts: make(map[receiptID]taskResultReceipt)}
}

// projectModernRules materializes the catalog before resolving project and credential references.
func (rows *mongoArchiveRows) projectModernRules(ctx context.Context, image *RuntimeArchive) error {
	return rows.projectModernRulesAtPrecision(ctx, image, time.Millisecond)
}

func (rows *mongoArchiveRows) projectModernRulesAtPrecision(ctx context.Context, image *RuntimeArchive, eventPrecision time.Duration) error {
	sets := make(map[ruleSetID]int, len(rows.ruleSets))
	ids := slices.SortedFunc(maps.Keys(rows.ruleSets), func(a, b ruleSetID) int { return cmp.Compare(a.Slug, b.Slug) })
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := rows.ruleSets[id]
		if _, err := decodeRuleSetDefaults(row.Defaults); err != nil {
			return err
		}
		if !id.valid() || !row.valid(id) || row.Author != archiveOwner || !validRuleDisplayName(row.Name) {
			return errors.New("MongoDB archive rule set has invalid catalog metadata")
		}
		sets[id] = len(image.RuleSets)
		image.RuleSets = append(image.RuleSets, storage.RuntimeArchiveRuleSet{
			Set: storage.RuleSet{RuleSetInput: storage.RuleSetInput{Slug: id.Slug, Name: row.Name, Global: row.Global},
				LatestRelease: row.LatestRelease, Author: row.Author, CreatedAt: ruleTime(row.CreatedAt, row.CreatedSubmillis)}, Defaults: row.Defaults,
		})
	}
	if err := rows.projectRuleFileHistory(ctx, image.RuleSets, sets); err != nil {
		return err
	}
	if err := rows.projectRuleCatalogReceipts(ctx, image.RuleSets, sets); err != nil {
		return err
	}
	if err := rows.projectRuleReleases(ctx, image.RuleSets, sets); err != nil {
		return err
	}
	if err := rows.projectRulePolicies(ctx, image); err != nil {
		return err
	}
	return rows.projectRuleSync(ctx, image, eventPrecision)
}

func (rows *mongoArchiveRows) projectRuleCatalogReceipts(ctx context.Context, sets []storage.RuntimeArchiveRuleSet, indexes map[ruleSetID]int) error {
	for _, id := range slices.SortedFunc(maps.Keys(rows.ruleCatalogReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := rows.ruleCatalogReceipts[id]
		index, setKnown := indexes[ruleSetID{Tenant: rows.tenant, Slug: id.Scope.Project}]
		_, principalKnown := rows.agents[agentID{Tenant: rows.tenant, Actor: id.Principal}]
		key := storage.RuleCatalogReceiptKey{RuleSet: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request}
		receipt := storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}
		if !setKnown || (!principalKnown && id.Principal != "@owner") || row.Count != 1 || storage.ValidateRuleCatalogReceipt(key, receipt) != nil {
			return errors.New("MongoDB archive rule catalog receipt has invalid coordinates")
		}
		sets[index].Receipts = append(sets[index].Receipts, storage.RuntimeArchiveRuleCatalogReceipt{RuleCatalogReceiptKey: key, Receipt: receipt})
	}
	return nil
}

// projectRuleFileHistory preserves every draft revision, including files never published.
func (rows *mongoArchiveRows) projectRuleFileHistory(ctx context.Context, sets []storage.RuntimeArchiveRuleSet, indexes map[ruleSetID]int) error {
	ids := slices.SortedFunc(maps.Keys(rows.ruleFiles), func(a, b ruleFileVersionID) int {
		return cmp.Or(cmp.Compare(a.File.Set.Slug, b.File.Set.Slug), compareDraftRules(a.File, b.File), cmp.Compare(a.Version, b.Version))
	})
	var previous ruleFileVersionID
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := rows.ruleFiles[id]
		index, knownSet := indexes[id.File.Set]
		_, knownAuthor := rows.agents[agentID{Tenant: rows.tenant, Actor: row.Value.Author}]
		next := 1
		if id.File == previous.File {
			next = previous.Version + 1
		}
		if !knownSet || !knownAuthor || !row.validPayload() || id.Version != next || row.Value.CreatedAt.IsZero() ||
			!validRuleOverrideBody(row.Value.MergeMode, row.Value.Body) || row.Value.MergeMode == "remove" {
			return errors.New("MongoDB archive rule file has invalid coordinates, payload or revision history")
		}
		previous = id
		sets[index].Files = append(sets[index].Files, storage.RuntimeArchiveRuleFile{File: row.fileVersion(), Selector: id.File.Selector})
	}
	return nil
}

// projectRuleReleases verifies publication receipts and their immutable file references.
func (rows *mongoArchiveRows) projectRuleReleases(ctx context.Context, sets []storage.RuntimeArchiveRuleSet, indexes map[ruleSetID]int) error {
	manifests, err := rows.projectRuleReleaseFiles(ctx)
	if err != nil {
		return err
	}
	ids := slices.SortedFunc(maps.Keys(rows.ruleReleases), func(a, b ruleReleaseID) int {
		return cmp.Or(cmp.Compare(a.Set.Slug, b.Set.Slug), cmp.Compare(a.Release, b.Release))
	})
	type receiptKey struct {
		set     ruleSetID
		request string
	}
	requests := make(map[receiptKey]struct{}, len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		row := rows.ruleReleases[id]
		index, found := indexes[id.Set]
		key := receiptKey{id.Set, row.Request}
		_, duplicate := requests[key]
		if !found || duplicate || len(sets[index].Releases)+1 != id.Release || id.Release > sets[index].Set.LatestRelease ||
			row.Value.RuleSet != id.Set.Slug || row.Value.Release != id.Release || row.Value.Author != archiveOwner ||
			row.Value.CreatedAt.IsZero() || !validRuleSubmillis(row.CreatedSubmillis) || !identifier.MatchString(row.Request) || !canonicalRuleDigest(row.Fingerprint) ||
			len(row.Value.Notes) > 4096 || !utf8.ValidString(row.Value.Notes) {
			return errors.New("MongoDB archive rule release has invalid coordinates, history or receipt")
		}
		files := manifests[id]
		if row.FileCount < 1 || row.FileCount != len(files) {
			return errors.New("MongoDB archive rule release manifest is incomplete")
		}
		if _, err := decodeRuleSetDefaults(row.Defaults); err != nil {
			return err
		}
		requests[key] = struct{}{}
		row.Value.CreatedAt = ruleTime(row.Value.CreatedAt, row.CreatedSubmillis)
		sets[index].Releases = append(sets[index].Releases, storage.RuntimeArchiveRuleRelease{Release: row.Value,
			RequestID: row.Request, Fingerprint: row.Fingerprint, Defaults: row.Defaults, Files: files})
	}
	for _, row := range sets {
		if len(row.Releases) != row.Set.LatestRelease {
			return errors.New("MongoDB archive rule release head does not match its history")
		}
	}
	return nil
}

// projectRuleReleaseFiles accepts only references to existing release and file revisions in the same set.
func (rows *mongoArchiveRows) projectRuleReleaseFiles(ctx context.Context) (map[ruleReleaseID][]storage.RuntimeArchiveRuleFileRef, error) {
	result := make(map[ruleReleaseID][]storage.RuntimeArchiveRuleFileRef, len(rows.ruleReleases))
	ids := slices.SortedFunc(maps.Keys(rows.ruleReleaseFiles), func(a, b ruleReleaseFileID) int {
		return cmp.Or(strings.Compare(a.Path, b.Path), strings.Compare(a.Target, b.Target), strings.Compare(a.Selector, b.Selector))
	})
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		version := rows.ruleReleaseFiles[id].Version
		file := ruleFileID{Set: id.Release.Set, Path: id.Path, Target: id.Target, Selector: id.Selector}
		_, releaseFound := rows.ruleReleases[id.Release]
		_, fileFound := rows.ruleFiles[ruleFileVersionID{File: file, Version: version}]
		if !releaseFound || !fileFound {
			return nil, errors.New("MongoDB archive frozen rule file references a missing release or file revision")
		}
		result[id.Release] = append(result[id.Release], storage.RuntimeArchiveRuleFileRef{
			Path: id.Path, Target: id.Target, Selector: id.Selector, Version: version,
		})
	}
	return result, nil
}
