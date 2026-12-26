// SPDX-License-Identifier: GPL-3.0-only
package httpapi

import (
	"context"

	"agentflow/internal/apperr"
	"agentflow/internal/assetstore"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectcredentialstore"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"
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
	if d.repo != nil {
		return d.repo.CatalogRepo
	}
	return nil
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

func (d deps) validateSOPWorkflow(ctx context.Context, projectID, workflowID string) error {
	catalog, ok := d.workflowCatalog().(workflowstore.ContextReader)
	if !ok {
		return apperr.New(apperr.Unavailable, "LOOP 目录暂不可用")
	}
	workflow, found, err := catalog.WorkflowContext(ctx, workflowID)
	if err != nil {
		return apperr.New(apperr.Unavailable, "LOOP 目录暂不可用")
	}
	if !found {
		// Historical imports may refer to one of these built-in defaults
		// without having stored a workflow definition for it.
		if workflowID == repo.DefaultWorkflowID("tapd", "requirement") || workflowID == repo.DefaultWorkflowID("gongfeng", "issue") {
			return nil
		}
		return apperr.Newf(apperr.Invalid, "LOOP %s 不存在", workflowID)
	}
	if !workflow.Generic && !domain.CatalogVisible(workflow.ProjectID, workflow.Shared, projectID) {
		return apperr.Newf(apperr.Invalid, "LOOP %s 不属于当前项目", workflowID)
	}
	return nil
}

func (d deps) normalizeSOPBindings(ctx context.Context, projectID string, input []domain.IssueSOPBinding) ([]domain.IssueSOPBinding, error) {
	bindings := domain.NormalizeSOPBindings(input)
	for _, binding := range bindings {
		if err := d.validateSOPWorkflow(ctx, projectID, binding.WorkflowID); err != nil {
			return nil, err
		}
		if binding.AssigneeUserID <= 0 {
			continue
		}
		accounts := d.accountStorage()
		if accounts == nil {
			return nil, apperr.New(apperr.Unavailable, "步骤责任人目录暂不可用")
		}
		_, found, err := accounts.Identity(binding.AssigneeUserID)
		if err != nil {
			return nil, apperr.New(apperr.Unavailable, "步骤责任人目录暂不可用")
		}
		if !found {
			return nil, apperr.New(apperr.Invalid, "步骤责任人必须是有效用户")
		}
	}
	return bindings, nil
}
