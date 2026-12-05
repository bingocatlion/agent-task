// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) projectMongoReturnRuleRows(ctx context.Context, tenant string, source storage.MongoReturnModernRules) (mongoArchiveRows, error) {
	rows, image, err := s.readMongoReturnRuleAuthority(ctx, tenant)
	if err != nil {
		return rows, err
	}
	if err := rows.addMongoReturnRuleCatalog(source.Sets); err != nil {
		return rows, err
	}
	if err := rows.addMongoReturnRulePolicies(source); err != nil {
		return rows, err
	}
	if err := rows.addMongoReturnRuleSync(source); err != nil {
		return rows, err
	}
	if err := s.loadMongoReturnRuleEvents(ctx, tenant, &image, source.SyncEvents); err != nil {
		return rows, err
	}
	if err := rows.projectModernRulesAtPrecision(ctx, &image, 0); err != nil {
		return rows, fault("SOURCE_MISMATCH", "The PostgreSQL return rule projection is inconsistent: "+err.Error())
	}
	return rows, nil
}

func (s *Store) readMongoReturnRuleAuthority(ctx context.Context, tenant string) (mongoArchiveRows, RuntimeArchive, error) {
	var image RuntimeArchive
	image.Tenant = tenant
	rows := mongoArchiveRows{tenant: tenant, mongoRuleArchiveRows: newMongoRuleArchiveRows(),
		projects: make(map[projectID]archivedMongoProject), repositories: make(map[repositoryID]repositoryBinding),
		agents: make(map[agentID]archivedMongoAgent), credentials: make(map[credentialID]archivedMongoCredential)}
	filter := bson.D{{Key: "_id.tenant", Value: tenant}}
	projects, err := findRuntimeRows[archivedMongoProject](ctx, s.db.Collection(projectCollection), filter, options.Find())
	if err != nil {
		return rows, image, err
	}
	for _, project := range projects {
		rows.projects[project.State.ID] = project
		image.Projects = append(image.Projects, RuntimeArchiveProject{Project: storage.RuntimeProject{ID: project.State.ID.Project}})
	}
	repositories, err := findRuntimeRows[repositoryBinding](ctx, s.db.Collection(repositoryCollection), filter, options.Find())
	if err != nil {
		return rows, image, err
	}
	for _, repository := range repositories {
		rows.repositories[repository.ID] = repository
	}
	agents, err := findRuntimeRows[archivedMongoAgent](ctx, s.db.Collection(agentCollection), filter, options.Find())
	if err != nil {
		return rows, image, err
	}
	for _, agent := range agents {
		rows.agents[agent.Identity.ID] = agent
	}
	credentials, err := findRuntimeRows[archivedMongoCredential](ctx, s.db.Collection(credentialCollection), filter, options.Find())
	if err != nil {
		return rows, image, err
	}
	for _, credential := range credentials {
		rows.credentials[credential.Token.ID] = credential
	}
	return rows, image, nil
}

func (rows *mongoArchiveRows) addMongoReturnRuleCatalog(catalog []storage.RuntimeArchiveRuleSet) error {
	invalid := fault("SOURCE_MISMATCH", "The PostgreSQL return rule catalog has duplicate coordinates.")
	for _, entry := range catalog {
		set := entry.Set
		id := ruleSetID{Tenant: rows.tenant, Slug: set.Slug}
		if _, duplicate := rows.ruleSets[id]; duplicate {
			return invalid
		}
		row := ruleSetDocument{ID: id, Name: set.Name, Global: set.Global, Author: set.Author, Defaults: entry.Defaults,
			LatestRelease: set.LatestRelease, CreatedAt: set.CreatedAt.UTC().Truncate(time.Millisecond), CreatedSubmillis: ruleSubmillis(set.CreatedAt)}
		row.DraftClock = row.CreatedAt
		for _, receipt := range entry.Receipts {
			key := catalogReceiptCoordinate(receipt.RuleCatalogReceiptKey)
			coordinate := projectCommandReceiptID(projectID{Tenant: rows.tenant, Project: key.Project}, key)
			if _, duplicate := rows.ruleCatalogReceipts[coordinate]; duplicate || key.Project != set.Slug {
				return invalid
			}
			rows.ruleCatalogReceipts[coordinate] = taskResultReceipt{ID: coordinate, Fingerprint: receipt.Fingerprint,
				Count: 1, CredentialFingerprint: receipt.CredentialFingerprint, Body: receipt.Body}
		}
		for _, entry := range entry.Files {
			file := entry.File
			key := ruleFileVersionID{File: ruleFileID{Set: id, Path: file.LogicalPath, Target: file.Target, Selector: entry.Selector}, Version: file.Version}
			if _, duplicate := rows.ruleFiles[key]; duplicate {
				return invalid
			}
			nanos := ruleSubmillis(file.CreatedAt)
			file.CreatedAt = file.CreatedAt.UTC().Truncate(time.Millisecond)
			rows.ruleFiles[key] = ruleFileDocument{ID: key, Value: file, CreatedSubmillis: nanos}
			if file.CreatedAt.After(row.DraftClock) {
				row.DraftClock = file.CreatedAt
			}
		}
		for _, entry := range entry.Releases {
			release := entry.Release
			key := ruleReleaseID{Set: id, Release: release.Release}
			if _, duplicate := rows.ruleReleases[key]; duplicate {
				return invalid
			}
			nanos := ruleSubmillis(release.CreatedAt)
			release.CreatedAt = release.CreatedAt.UTC().Truncate(time.Millisecond)
			rows.ruleReleases[key] = ruleReleaseDocument{ID: key, Value: release, CreatedSubmillis: nanos,
				Request: entry.RequestID, Fingerprint: entry.Fingerprint, Defaults: entry.Defaults, FileCount: len(entry.Files)}
			if release.CreatedAt.After(row.DraftClock) {
				row.DraftClock = release.CreatedAt
			}
			for _, file := range entry.Files {
				id := ruleReleaseFileID{Release: key, Path: file.Path, Target: file.Target, Selector: file.Selector}
				if _, duplicate := rows.ruleReleaseFiles[id]; duplicate {
					return invalid
				}
				rows.ruleReleaseFiles[id] = ruleReleaseFile{ID: id, Version: file.Version}
			}
		}
		rows.ruleSets[id] = row
	}
	return nil
}

func (rows *mongoArchiveRows) addMongoReturnRulePolicies(source storage.MongoReturnModernRules) error {
	invalid := fault("SOURCE_MISMATCH", "The PostgreSQL return rule policies have duplicate coordinates or an invalid delegated credential.")
	for _, binding := range source.Bindings {
		id := ruleSetBindingID{Scope: projectID{Tenant: rows.tenant, Project: binding.Project}, Repository: binding.RepositoryID, Slug: binding.RuleSet}
		if _, duplicate := rows.ruleBindings[id]; duplicate {
			return invalid
		}
		rows.ruleBindings[id] = ruleSetBindingDocument{ID: id, PinnedRelease: binding.PinnedRelease, Priority: binding.Priority}
	}
	for _, entry := range source.Overrides {
		override := entry.Override
		id := ruleOverrideID{Scope: projectID{Tenant: rows.tenant, Project: override.Project}, Repository: override.RepositoryID,
			Path: override.LogicalPath, Target: override.Target}
		if _, duplicate := rows.ruleOverrides[id]; duplicate {
			return invalid
		}
		rows.ruleOverrides[id] = ruleOverrideDocument{ID: id, Version: override.Version, Author: entry.Author, Value: override,
			ModifiedAt: entry.ModifiedAt.UTC().Truncate(time.Millisecond), ModifiedSubmillis: ruleSubmillis(entry.ModifiedAt)}
	}
	for _, entry := range source.Grants {
		id := ruleGrantID{Agent: grantID{Tenant: rows.tenant, Project: entry.Project, Actor: entry.AgentID}, Resource: entry.Resource,
			Target: entry.ResourceID, Action: entry.Action, Channel: entry.Channel}
		token, found := rows.credentials[credentialID{Tenant: rows.tenant, Digest: entry.CredentialDigest}]
		if _, duplicate := rows.ruleGrants[id]; duplicate || !found || token.Token.TokenID != entry.TokenID {
			return invalid
		}
		rows.ruleGrants[id] = ruleGrantDocument{ID: id, Credential: entry.CredentialDigest, Enabled: entry.Enabled, Version: entry.Version}
	}
	return nil
}
