// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type runtimeRuleSelection struct {
	storage.RuleSetSelection
	layer int
}

// ListRuntimeRuleSets returns published selections in application order.
// The Owner's tenant catalog includes sets with no release yet.
func (s *Store) ListRuntimeRuleSets(ctx context.Context, tenant, token string, scope storage.RuleSetScope) ([]storage.RuleSetSelection, error) {
	if !validRuleScope(tenant, scope) {
		return nil, fault("VALIDATION", "Supply a valid tenant, project and optional repository.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuleSetSelection, error) {
		if _, err := s.authorizeRuleScope(ctx, tenant, token, scope); err != nil {
			return nil, err
		}
		selected, err := s.selectRuleSets(ctx, tenant, scope, "")
		if err != nil {
			return nil, err
		}
		return publicRuleSelections(selected), nil
	})
}

// ReadRuntimeRuleSet resolves the allowed release or explicitly delegated draft.
func (s *Store) ReadRuntimeRuleSet(ctx context.Context, tenant, token string, in storage.RuleSetQuery) (storage.RuleSetDetails, error) {
	var empty storage.RuleSetDetails
	if !validRuleScope(tenant, in.RuleSetScope) || !identifier.MatchString(in.RuleSet) ||
		in.Release < 0 || (in.Draft && in.Release != 0) {
		return empty, fault("VALIDATION", "Supply the rule set, scope and either a release or draft selection.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuleSetDetails, error) {
		actor, scope, err := s.authorizeRuleCatalogQuery(ctx, tenant, token, in)
		if err != nil {
			return empty, err
		}
		catalog, err := s.selectRuleSets(ctx, tenant, scope, in.RuleSet)
		if err != nil {
			return empty, err
		}
		if len(catalog) == 0 {
			return empty, fault("NOT_FOUND", "Rule set not found in the requested scope.")
		}
		selection := catalog[len(catalog)-1].RuleSetSelection
		id := ruleSetID{Tenant: tenant, Slug: in.RuleSet}
		if in.Draft {
			return s.readSelectedRuleDraft(ctx, id, selection)
		}
		if selection.Release == 0 || in.Release > selection.Release {
			return empty, fault("NOT_FOUND", "Rule set release not found in the requested scope.")
		}
		if in.Release > 0 {
			selection.Release = in.Release
		}
		return s.readSelectedRuleRelease(ctx, id, selection, actor.Owner)
	})
}

func (s *Store) authorizeRuleCatalogQuery(ctx context.Context, tenant, token string, in storage.RuleSetQuery) (storage.RuntimeActor, storage.RuleSetScope, error) {
	scope := in.RuleSetScope
	if in.Draft && scope.Project == "" {
		actor, err := s.authorizeRuleDelegate(ctx, storage.ProjectKey{Tenant: tenant}, token, storage.RuleSetResource, in.RuleSet, storage.EditRuleDraft)
		return actor, scope, err
	}
	actor, err := s.authorizeRuleScope(ctx, tenant, token, scope)
	if err != nil || !in.Draft || actor.Owner {
		return actor, scope, err
	}
	err = s.checkRuleDelegate(ctx, tenant, token, actor, storage.RuleSetResource, in.RuleSet, storage.EditRuleDraft)
	return actor, storage.RuleSetScope{}, err
}

func validRuleScope(tenant string, scope storage.RuleSetScope) bool {
	return identifier.MatchString(tenant) && (scope.Project == "" || identifier.MatchString(scope.Project)) &&
		(scope.RepositoryID == "" || (scope.Project != "" && identifier.MatchString(scope.RepositoryID)))
}

func (s *Store) authorizeRuleScope(ctx context.Context, tenant, token string, scope storage.RuleSetScope) (storage.RuntimeActor, error) {
	if scope.Project == "" {
		return s.fenceRuleOwner(ctx, tenant, token)
	}
	key := storage.ProjectKey{Tenant: tenant, Project: scope.Project}
	actor, p, err := s.readAuthorizedProject(ctx, key, token)
	if err != nil || scope.RepositoryID == "" {
		return actor, err
	}
	_, err = s.readRepositoryBinding(ctx, repositoryID{Scope: p.ID, Repo: scope.RepositoryID})
	if errors.Is(err, mongo.ErrNoDocuments) {
		err = fault("NOT_FOUND", "Repository not found in this project.")
	}
	return actor, err
}

func (s *Store) selectRuleSets(ctx context.Context, tenant string, scope storage.RuleSetScope, slug string) ([]runtimeRuleSelection, error) {
	var bindings map[ruleSetBindingID]ruleSetBindingDocument
	if scope.Project != "" {
		var err error
		bindings, err = s.ruleScopeBindings(ctx, projectID{Tenant: tenant, Project: scope.Project}, scope.RepositoryID, slug)
		if err != nil {
			return nil, err
		}
	}
	return s.selectRuleSetsFromBindings(ctx, tenant, scope, slug, bindings)
}

func (s *Store) selectRuleSetsFromBindings(ctx context.Context, tenant string, scope storage.RuleSetScope, slug string,
	bindings map[ruleSetBindingID]ruleSetBindingDocument) ([]runtimeRuleSelection, error) {
	filter := bson.D{{Key: "_id.tenant", Value: tenant}}
	if slug != "" {
		filter = append(filter, bson.E{Key: "_id.slug", Value: slug})
	}
	if scope.Project != "" {
		slugs := make(map[string]bool, len(bindings))
		for id := range bindings {
			slugs[id.Slug] = true
		}
		applicable := bson.A{bson.D{{Key: "global", Value: true}}}
		if len(slugs) > 0 {
			bound := make([]string, 0, len(slugs))
			for name := range slugs {
				bound = append(bound, name)
			}
			slices.Sort(bound)
			applicable = append(applicable, bson.D{{Key: "_id.slug", Value: bson.D{{Key: "$in", Value: bound}}}})
		}
		filter = append(filter, bson.E{Key: "$or", Value: applicable})
	}
	sets, err := findRuntimeRows[ruleSetDocument](ctx, s.db.Collection(ruleSetCollection), filter,
		options.Find().SetProjection(bson.D{{Key: "defaults", Value: 0}}))
	if err != nil {
		return nil, err
	}
	return scopedRuleSelections(tenant, scope, slug, sets, bindings)
}

func (s *Store) ruleScopeBindings(ctx context.Context, p projectID, repo, slug string) (map[ruleSetBindingID]ruleSetBindingDocument, error) {
	filter := projectTaskFilter(p)
	if repo == "" {
		filter = append(filter, bson.E{Key: "_id.repository", Value: ""})
	} else {
		filter = append(filter, bson.E{Key: "_id.repository", Value: bson.D{{Key: "$in", Value: bson.A{"", repo}}}})
	}
	if slug != "" {
		filter = append(filter, bson.E{Key: "_id.slug", Value: slug})
	}
	rows, err := findRuntimeRows[ruleSetBindingDocument](ctx, s.db.Collection(ruleSetBindingCollection), filter, options.Find())
	if err != nil {
		return nil, err
	}
	bindings := make(map[ruleSetBindingID]ruleSetBindingDocument, len(rows))
	for _, row := range rows {
		id := row.ID
		_, duplicate := bindings[id]
		if id.Scope != p || (id.Repository != "" && id.Repository != repo) || !identifier.MatchString(id.Slug) ||
			(slug != "" && slug != id.Slug) || (row.PinnedRelease != nil && *row.PinnedRelease < 1) || duplicate {
			return nil, errors.New("MongoDB returned an invalid scoped rule binding")
		}
		bindings[id] = row
	}
	return bindings, nil
}

func scopedRuleSelections(tenant string, scope storage.RuleSetScope, slug string, sets []ruleSetDocument,
	bindings map[ruleSetBindingID]ruleSetBindingDocument) ([]runtimeRuleSelection, error) {
	seen := make(map[string]bool, len(sets))
	out := make([]runtimeRuleSelection, 0, len(sets))
	p := projectID{Tenant: tenant, Project: scope.Project}
	for _, set := range sets {
		name := set.ID.Slug
		if !set.ID.valid() || !set.valid(ruleSetID{Tenant: tenant, Slug: name}) || (slug != "" && name != slug) || seen[name] {
			return nil, errors.New("MongoDB returned an invalid rule set catalog")
		}
		seen[name] = true
		base := storage.RuleSetSelection{RuleSet: name, Name: set.Name, Global: set.Global, Release: set.LatestRelease}
		if scope.Project == "" {
			out = append(out, runtimeRuleSelection{RuleSetSelection: base})
			continue
		}
		main, bound := bindings[ruleSetBindingID{Scope: p, Slug: name}]
		repo, repoBound := bindings[ruleSetBindingID{Scope: p, Repository: scope.RepositoryID, Slug: name}]
		if invalidRuleSelectionPin(main, base.Release) || invalidRuleSelectionPin(repo, base.Release) {
			return nil, errors.New("MongoDB rule selection pin exceeds the published release")
		}
		if base.Release > 0 && (base.Global || bound) {
			layer := 1
			if base.Global {
				layer = 0
			}
			out = append(out, selectedRuleBinding(base, main, layer))
		}
		if scope.RepositoryID != "" && repoBound && base.Release > 0 {
			out = append(out, selectedRuleBinding(base, repo, 2))
		}
	}
	for id := range bindings {
		if !seen[id.Slug] {
			return nil, errors.New("MongoDB rule binding refers to a missing set")
		}
	}
	slices.SortFunc(out, func(a, b runtimeRuleSelection) int {
		return cmp.Or(cmp.Compare(a.layer, b.layer), cmp.Compare(a.Priority, b.Priority), strings.Compare(a.RuleSet, b.RuleSet))
	})
	return out, nil
}

func invalidRuleSelectionPin(row ruleSetBindingDocument, latest int) bool {
	return row.PinnedRelease != nil && *row.PinnedRelease > latest
}

func selectedRuleBinding(base storage.RuleSetSelection, row ruleSetBindingDocument, layer int) runtimeRuleSelection {
	if row.PinnedRelease != nil {
		base.Release = *row.PinnedRelease
	}
	base.RepositoryID, base.Priority = row.ID.Repository, row.Priority
	return runtimeRuleSelection{RuleSetSelection: base, layer: layer}
}

// ReadRuntimeRuleReferences returns legacy and published rule coordinates for Hub session context.
func (s *Store) ReadRuntimeRuleReferences(ctx context.Context, key storage.ProjectKey, token string) ([]storage.RuleVersionReference, error) {
	if !validProjectKey(key) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuleVersionReference, error) {
		_, project, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return nil, err
		}
		legacy, err := s.selectLegacyRules(ctx, project.ID, false)
		if err != nil {
			return nil, err
		}
		scope := storage.RuleSetScope{Project: key.Project}
		selected, err := s.selectRuleSets(ctx, key.Tenant, scope, "")
		if err != nil {
			return nil, err
		}
		result := make([]storage.RuleVersionReference, 0, len(legacy)+len(selected))
		for _, row := range legacy {
			result = append(result, storage.RuleVersionReference{Slug: row.Slug, Version: row.Version})
		}
		for _, row := range selected {
			result = append(result, storage.RuleVersionReference{Slug: row.RuleSet, Version: row.Release})
		}
		return result, nil
	})
}

func (s *Store) readSelectedRuleRelease(ctx context.Context, id ruleSetID, selected storage.RuleSetSelection,
	includeLabels bool) (storage.RuleSetDetails, error) {
	var empty storage.RuleSetDetails
	row, err := s.findRuleRelease(ctx, id, "_id.release", selected.Release, selected.Release)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return empty, fault("NOT_FOUND", "Rule set release not found in the requested scope.")
	}
	if err != nil {
		return empty, err
	}
	defaults, err := decodeRuleSetDefaults(row.Defaults)
	if err != nil {
		return empty, err
	}
	files, err := s.readFrozenRuleFiles(ctx, row, includeLabels)
	return storage.RuleSetDetails{RuleSetSelection: selected, Files: files, DefaultVars: defaults}, err
}

func (s *Store) readSelectedRuleDraft(ctx context.Context, id ruleSetID, selected storage.RuleSetSelection) (storage.RuleSetDetails, error) {
	var empty storage.RuleSetDetails
	var raw string
	if selected.Release == 0 {
		set, err := s.readRuleSet(ctx, id)
		if err != nil {
			return empty, err
		}
		raw = set.Defaults
	} else {
		row, err := s.findRuleRelease(ctx, id, "_id.release", selected.Release, selected.Release)
		if err != nil {
			return empty, err
		}
		raw = row.Defaults
	}
	defaults, err := decodeRuleSetDefaults(raw)
	if err != nil {
		return empty, err
	}
	files, err := s.readRuleDraftFiles(ctx, id)
	if err != nil {
		return empty, err
	}
	digest, err := storage.RuleDraftDigest(files)
	return storage.RuleSetDetails{RuleSetSelection: selected, Draft: true, Files: files, DraftDigest: digest, DefaultVars: defaults}, err
}
