// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// ReadRuntimeRuleRendering resolves the ordered inputs for the shared rule renderer.
func (s *Store) ReadRuntimeRuleRendering(ctx context.Context, key storage.ProjectKey, token, repo, task, target string) (storage.RuntimeRuleRendering, error) {
	var empty storage.RuntimeRuleRendering
	scope := storage.RuleSetScope{Project: key.Project, RepositoryID: repo}
	if !validProjectKey(key) || !validRuleScope(key.Tenant, scope) || (task != "" && !identifier.MatchString(task)) ||
		(target != "codex" && target != "claude" && target != "cursor") {
		return empty, fault("VALIDATION", "Supply a project, optional repository and task, and supported rule target.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (storage.RuntimeRuleRendering, error) {
		actor, project, err := s.readAuthorizedProject(ctx, key, token)
		if err != nil {
			return empty, err
		}
		return s.readRuleRendering(ctx, project, actor, repo, task, target)
	})
}

func (s *Store) readRuleRendering(ctx context.Context, p projectState, actor storage.RuntimeActor, repo, task, target string) (storage.RuntimeRuleRendering, error) {
	return s.readRuleRenderingSnapshot(ctx, p, actor, repo, task, target, false)
}

func (s *Store) readRuleRenderingSnapshot(ctx context.Context, p projectState, actor storage.RuntimeActor, repo, task, target string,
	fenceLegacy bool) (storage.RuntimeRuleRendering, error) {
	var empty storage.RuntimeRuleRendering
	repository, labels, err := s.ruleRenderingScope(ctx, p.ID, repo, task)
	if err != nil {
		return empty, err
	}
	branch, err := s.ruleRenderingDefaultBranch(ctx, repositoryID{Scope: p.ID, Repo: repository}, actor)
	if err != nil {
		return empty, err
	}
	variables, err := projectRuleVariables(p)
	if err != nil {
		return empty, err
	}
	legacy, err := s.selectLegacyRulesSnapshot(ctx, p.ID, true, fenceLegacy)
	if err != nil {
		return empty, err
	}
	blocks, err := s.readRuleRenderingBlocks(ctx, p.ID, repository, target, labels)
	return storage.RuntimeRuleRendering{LegacyRules: legacy, Blocks: blocks, DefaultBranch: branch, Variables: variables}, err
}

func (s *Store) ruleRenderingScope(ctx context.Context, p projectID, repo, task string) (string, []string, error) {
	var labels []string
	if task != "" {
		row, err := s.readClaimTask(ctx, p, task)
		if err != nil {
			return "", nil, err
		}
		labels = row.Value.Labels
		if row.Value.Change != "" {
			source, _, err := s.readWritebackSource(ctx, planID{Scope: p, Change: row.Value.Change})
			if err != nil {
				return "", nil, err
			}
			if source != nil {
				if repo != "" && repo != source.RepositoryID {
					return "", nil, fault("VALIDATION", "The selected task belongs to a different repository.")
				}
				return source.RepositoryID, labels, nil
			}
		}
	}
	if repo != "" {
		err := s.requireRuntimeRepository(ctx, repositoryID{Scope: p, Repo: repo})
		return repo, labels, err
	}
	return repo, labels, nil
}

func (s *Store) ruleRenderingDefaultBranch(ctx context.Context, repo repositoryID, actor storage.RuntimeActor) (string, error) {
	if repo.Repo == "" {
		return "", nil
	}
	var access graphRefAccess
	if !actor.Owner {
		policy, err := s.readRepositoryRefPolicy(ctx, repo, actor.ID)
		if err != nil {
			return "", err
		}
		access = graphRefAccess{restricted: policy.Mode == "restricted", branches: policy.Grants[actor.ID]}
	}
	inventory, err := s.readRepositoryBranchInventory(ctx, repo)
	if err != nil || !access.allows(inventory.DefaultBranch) {
		return "", err
	}
	return inventory.DefaultBranch, nil
}

func (s *Store) readRuleRenderingBlocks(ctx context.Context, p projectID, repo, target string, labels []string) ([]storage.RuntimeRuleBlock, error) {
	catalog, err := s.selectRuleSets(ctx, p.Tenant, storage.RuleSetScope{Project: p.Project, RepositoryID: repo}, "")
	if err != nil {
		return nil, err
	}
	var phases [4][]storage.RuntimeRuleBlock
	for _, set := range catalog {
		release, err := s.findRuleRelease(ctx, ruleSetID{Tenant: p.Tenant, Slug: set.RuleSet}, "_id.release", set.Release, set.Release)
		if err != nil {
			return nil, err
		}
		files, err := s.readFrozenRuleFiles(ctx, release, len(labels) > 0)
		if err != nil {
			return nil, err
		}
		for _, file := range files {
			if file.Target != "all" && file.Target != target {
				continue
			}
			phase := 0
			if len(file.AppliesToLabels) != 0 {
				if !slices.ContainsFunc(file.AppliesToLabels, func(label string) bool { return slices.Contains(labels, label) }) {
					continue
				}
				phase = 3
			} else if file.Target != "all" {
				phase = 1
			}
			phases[phase] = append(phases[phase], storage.RuntimeRuleBlock{File: file, Selection: set.RuleSetSelection,
				Layer: set.layer, Defaults: release.Defaults})
		}
	}
	phases[2], err = s.readRuleRenderingOverrides(ctx, p, repo, target)
	if err != nil {
		return nil, err
	}
	return slices.Concat(phases[:]...), nil
}

func (s *Store) readRuleRenderingOverrides(ctx context.Context, p projectID, repo, target string) ([]storage.RuntimeRuleBlock, error) {
	filter := append(projectTaskFilter(p), bson.E{Key: "_id.repository", Value: bson.D{{Key: "$in", Value: bson.A{"", repo}}}},
		bson.E{Key: "_id.target", Value: bson.D{{Key: "$in", Value: bson.A{"all", target}}}})
	sort := bson.D{{Key: "_id.repository", Value: 1}, {Key: "_id.path", Value: 1}, {Key: "_id.target", Value: 1}}
	rows, err := findRuntimeRows[ruleOverrideDocument](ctx, s.db.Collection(ruleOverrideCollection), filter, options.Find().SetSort(sort))
	if err != nil {
		return nil, err
	}
	out := make([]storage.RuntimeRuleBlock, 0, len(rows))
	for i, row := range rows {
		id := row.ID
		if id.Scope != p || !id.valid() || (id.Repository != "" && id.Repository != repo) ||
			(id.Target != "all" && id.Target != target) || !row.valid() || (i > 0 && compareRuleOverride(rows[i-1].ID, id) >= 0) {
			return nil, errors.New("MongoDB returned an invalid or unordered effective rule override")
		}
		in := row.Value
		file := storage.RuleFileVersion{RuleDelivery: in.RuleDelivery, LogicalPath: id.Path, Target: id.Target,
			MergeMode: in.MergeMode, Body: in.Body, Version: in.Version, Template: *in.Template}
		out = append(out, storage.RuntimeRuleBlock{File: file, Layer: 3, Defaults: "{}",
			Selection: storage.RuleSetSelection{RepositoryID: id.Repository}})
	}
	return out, nil
}

func compareRuleOverride(a, b ruleOverrideID) int {
	return cmp.Or(strings.Compare(a.Repository, b.Repository), strings.Compare(a.Path, b.Path), strings.Compare(a.Target, b.Target))
}
