// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"
	"agentflow/internal/runnerstore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"
)

func (d deps) executionAssetCatalog() assetstore.Store {
	if d.assetCatalog != nil {
		return d.assetCatalog
	}
	return d.repo.CatalogRepo
}

func (d deps) workflowCatalog() workflowstore.Reader {
	if d.workflowReader != nil {
		return d.workflowReader
	}
	return d.repo.CatalogRepo
}

func (d deps) runnerTeamAccess() runnerstore.TeamAccess {
	if d.runnerTeamStore != nil {
		return d.runnerTeamStore
	}
	return d.repo.RunnersRepo
}

func (d deps) runnerProjectAccess() runnerstore.ProjectExecutionAccess {
	if d.runnerProjectStore != nil {
		return d.runnerProjectStore
	}
	return d.runnerTeamAccess()
}

func (d deps) issueStorage() issuestore.ContentStore {
	if d.issueStore != nil {
		return d.issueStore
	}
	return d.repo.IssuesRepo
}

func (d deps) issueLifecycleStorage() (issuestore.Lifecycle, bool) {
	lifecycle, ok := d.issueStorage().(issuestore.Lifecycle)
	return lifecycle, ok
}

func (d deps) projectAccessStore() projectstore.AuthorizationReader {
	if d.projectAccess != nil {
		return d.projectAccess
	}
	return d.repo.ProjectsRepo
}

func (d deps) runAccessStore() runstore.AccessReader {
	if d.runAccess != nil {
		return d.runAccess
	}
	return d.repo.RunsRepo
}

func (d deps) executionProject(id string) (domain.Project, bool) {
	if d.projectSettings != nil {
		return d.projectSettings.Project(id)
	}
	return d.repo.Project(id)
}

func (d deps) executionProjects() []domain.Project {
	if d.projectSettings != nil {
		return d.projectSettings.Projects()
	}
	return d.repo.Projects()
}

func (d deps) repositoryStorage() repositorystore.Reader {
	if d.repositoryStore != nil {
		return d.repositoryStore
	}
	return d.repo.CatalogRepo
}

func (d deps) projectCredentialStorage() projectcredentialstore.Store {
	if d.credentialStore != nil {
		return d.credentialStore
	}
	return d.repo.ProjectCredentialsRepo
}
