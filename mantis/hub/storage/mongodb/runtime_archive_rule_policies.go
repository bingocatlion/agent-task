// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"mantis.local/mantis/hub/storage"
)

// projectRulePolicies preserves scope, binding priority, overrides and credential delegation.
func (rows *mongoArchiveRows) projectRulePolicies(ctx context.Context, image *RuntimeArchive) error {
	projects := make(map[string]*RuntimeArchiveProject, len(image.Projects))
	for i := range image.Projects {
		project := &image.Projects[i]
		projects[project.Project.ID] = project
	}
	for id, row := range rows.ruleBindings {
		if err := ctx.Err(); err != nil {
			return err
		}
		project := projects[id.Scope.Project]
		set := rows.ruleSets[ruleSetID{Tenant: rows.tenant, Slug: id.Slug}]
		if project == nil || !rows.hasArchiveRuleScope(id.Scope, id.Repository) || set.LatestRelease < 1 ||
			(row.PinnedRelease != nil && (*row.PinnedRelease < 1 || *row.PinnedRelease > set.LatestRelease)) {
			return errors.New("MongoDB archive rule set binding references an unknown project, repository or release")
		}
		project.RuleBindings = append(project.RuleBindings, storage.RuleSetBinding{Project: id.Scope.Project,
			RepositoryID: id.Repository, RuleSet: id.Slug, PinnedRelease: row.PinnedRelease, Priority: row.Priority})
	}
	for id, row := range rows.ruleOverrides {
		if err := ctx.Err(); err != nil {
			return err
		}
		project := projects[id.Scope.Project]
		author, found := rows.agents[agentID{Tenant: rows.tenant, Actor: row.Author}]
		if project == nil || !rows.hasArchiveRuleScope(id.Scope, id.Repository) || !id.valid() || !row.valid() ||
			!found || (!author.Owner && author.Identity.Home != id.Scope.Project) {
			return errors.New("MongoDB archive rule override has an invalid scope, author or payload")
		}
		project.RuleOverrides = append(project.RuleOverrides, storage.RuntimeArchiveRuleOverride{
			Override: row.Value, Author: row.Author, ModifiedAt: ruleTime(row.ModifiedAt, row.ModifiedSubmillis),
		})
	}
	return rows.projectRuleGrants(ctx, image)
}

// projectRuleGrants translates the exact MongoDB credential digest to the imported token ID.
func (rows *mongoArchiveRows) projectRuleGrants(ctx context.Context, image *RuntimeArchive) error {
	for id, row := range rows.ruleGrants {
		if err := ctx.Err(); err != nil {
			return err
		}
		p := projectID{Tenant: rows.tenant, Project: id.Agent.Project}
		agent := rows.agents[agentID{Tenant: rows.tenant, Actor: id.Agent.Actor}]
		token := rows.credentials[credentialID{Tenant: rows.tenant, Digest: row.Credential}].Token
		_, set := rows.ruleSets[ruleSetID{Tenant: rows.tenant, Slug: id.Target}]
		if !id.valid() || !rows.hasArchiveRuleScope(p, "") || row.Version < 1 || agent.Identity.Home != id.Agent.Project ||
			token.TokenID == "" || token.Independent || token.Authority.Actor != id.Agent.Actor || token.Authority.Project != id.Agent.Project ||
			(id.Resource == storage.RuleSetResource && !set) {
			return errors.New("MongoDB archive rule grant has an invalid scope, credential or resource")
		}
		image.RuleGrants = append(image.RuleGrants, storage.RuntimeArchiveRuleGrant{RuleGrant: row.public(), TokenID: token.TokenID})
	}
	return nil
}

// hasArchiveRuleScope checks that the project and an optional repository are in the selected tenant.
func (rows *mongoArchiveRows) hasArchiveRuleScope(p projectID, repository string) bool {
	_, project := rows.projects[p]
	_, repo := rows.repositories[repositoryID{Scope: p, Repo: repository}]
	return project && (repository == "" || repo)
}
