// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeRuleCatalog = (*Store)(nil)

// ReadRuntimeRuleManagement returns the published and editable catalogs in one authorized view.
func (s *Store) ReadRuntimeRuleManagement(ctx context.Context, key storage.ProjectKey, token, repo string) (storage.RuleManagement, error) {
	var empty storage.RuleManagement
	scope := storage.RuleSetScope{Project: key.Project, RepositoryID: repo}
	if !validProjectKey(key) || !validRuleScope(key.Tenant, scope) {
		return empty, fault("VALIDATION", "Supply a valid project and optional repository.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuleManagement, error) {
		actor, p, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return empty, err
		}
		if repo != "" {
			if err := s.requireRuntimeRepository(ctx, repositoryID{Scope: p.ID, Repo: repo}); err != nil {
				return empty, err
			}
		}
		bindings, err := s.ruleScopeBindings(ctx, p.ID, repo, "")
		if err != nil {
			return empty, err
		}
		selected, err := s.selectRuleSetsFromBindings(ctx, key.Tenant, scope, "", bindings)
		if err != nil {
			return empty, err
		}
		out := storage.RuleManagement{PublishedRuleSets: publicRuleSelections(selected), EditableRuleSets: []storage.RuleSetSelection{},
			Bindings: []storage.RuleSetBinding{}, Overrides: []storage.RuleOverrideKey{}}
		if actor.Owner {
			err = s.populateRuleManager(ctx, p, repo, bindings, &out)
		} else {
			err = s.populateRuleEditor(ctx, p.ID, actor, token, &out)
		}
		if err != nil || !out.CanEditOverrides {
			return out, err
		}
		out.Overrides, err = s.listRuleOverrideKeys(ctx, p.ID, repo)
		return out, err
	})
}

func publicRuleSelections(selected []runtimeRuleSelection) []storage.RuleSetSelection {
	out := make([]storage.RuleSetSelection, 0, len(selected))
	for _, row := range selected {
		out = append(out, row.RuleSetSelection)
	}
	return out
}

func (s *Store) populateRuleManager(ctx context.Context, p projectState, repo string,
	bindings map[ruleSetBindingID]ruleSetBindingDocument, view *storage.RuleManagement) error {
	sets, err := s.selectRuleSets(ctx, p.ID.Tenant, storage.RuleSetScope{}, "")
	if err != nil {
		return err
	}
	vars, err := projectRuleVariables(p)
	if err != nil {
		return err
	}
	view.EditableRuleSets, view.CanEditOverrides, view.Variables = publicRuleSelections(sets), true, &vars
	for _, row := range bindings {
		if row.ID.Repository != repo {
			continue
		}
		view.Bindings = append(view.Bindings, storage.RuleSetBinding{Project: p.ID.Project, RepositoryID: repo,
			RuleSet: row.ID.Slug, PinnedRelease: row.PinnedRelease, Priority: row.Priority})
	}
	slices.SortFunc(view.Bindings, func(a, b storage.RuleSetBinding) int {
		return cmp.Or(cmp.Compare(a.Priority, b.Priority), strings.Compare(a.RuleSet, b.RuleSet))
	})
	return nil
}

func (s *Store) populateRuleEditor(ctx context.Context, p projectID, actor storage.RuntimeActor, token string, view *storage.RuleManagement) error {
	channel := storage.CredentialRequestChannel(ctx)
	if actor.CredentialPolicy != "" || !validRuleGrantChannel(channel) {
		return nil
	}
	id := grantID{Tenant: p.Tenant, Project: p.Project, Actor: actor.ID}
	grants, err := s.readRuleGrants(ctx, id, digestCredential(token), channel)
	if err != nil {
		return err
	}
	editable := map[string]bool{}
	for _, row := range grants {
		if row.ID.Resource == storage.RuleSetResource {
			editable[row.ID.Target] = true
		} else {
			view.CanEditOverrides = true
		}
	}
	if len(editable) == 0 {
		return nil
	}
	filter := bson.D{{Key: "_id.tenant", Value: p.Tenant},
		{Key: "_id.slug", Value: bson.D{{Key: "$in", Value: slices.Sorted(maps.Keys(editable))}}}}
	query := options.Find().SetProjection(bson.D{{Key: "defaults", Value: 0}})
	sets, err := findRuntimeRows[ruleSetDocument](ctx, s.db.Collection(ruleSetCollection), filter, query)
	if err != nil {
		return err
	}
	for _, set := range sets {
		if !editable[set.ID.Slug] {
			return errors.New("MongoDB returned a rule set outside the editable catalog")
		}
	}
	selected, err := scopedRuleSelections(p.Tenant, storage.RuleSetScope{}, "", sets, nil)
	view.EditableRuleSets = publicRuleSelections(selected)
	return err
}

func (s *Store) listRuleOverrideKeys(ctx context.Context, p projectID, repo string) ([]storage.RuleOverrideKey, error) {
	filter := append(projectTaskFilter(p), bson.E{Key: "_id.repository", Value: repo})
	sort := bson.D{{Key: "_id.path", Value: 1}, {Key: "_id.target", Value: 1}}
	query := options.Find().SetSort(sort).SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "version", Value: 1}})
	rows, err := findRuntimeRows[ruleOverrideDocument](ctx, s.db.Collection(ruleOverrideCollection), filter, query)
	if err != nil {
		return nil, err
	}
	out := make([]storage.RuleOverrideKey, 0, len(rows))
	for i, row := range rows {
		id := row.ID
		if id.Scope != p || id.Repository != repo || !id.valid() || row.Version < 1 ||
			(i > 0 && compareRuleOverride(rows[i-1].ID, id) >= 0) {
			return nil, errors.New("MongoDB returned an invalid rule override key")
		}
		out = append(out, storage.RuleOverrideKey{RepositoryID: repo, LogicalPath: id.Path, Target: id.Target, Version: row.Version})
	}
	return out, nil
}
