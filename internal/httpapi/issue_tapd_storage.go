// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"

	"agentflow/internal/accountstore"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/tracker"
)

type projectTAPDIssueWriter interface {
	issuestore.ContentStore
	PutSyncedIssue(domain.Issue) error
	PutProjectSyncedIssue(ctx context.Context, issue, existing domain.Issue, projectID string, edit func(*domain.Issue) error) error
}

type projectTAPDAccounts interface {
	accountstore.Store
	Users() []domain.User
}

type projectTAPDIssueStorage struct {
	projectTAPDIssueWriter
	*deps
	ctx       context.Context
	projectID string
	issueID   string
	accounts  projectTAPDAccounts
	edit      func(*domain.Issue) error
}

var _ tracker.ProjectTAPDIssueStore = projectTAPDIssueStorage{}

func (d *deps) projectTAPDIssueStorage(ctx context.Context, projectID, issueID string, edit func(*domain.Issue) error) (projectTAPDIssueStorage, error) {
	issues, hasIssues := d.issueStorage().(projectTAPDIssueWriter)
	accounts, hasAccounts := d.accountStorage().(projectTAPDAccounts)
	if !hasIssues || !hasAccounts {
		return projectTAPDIssueStorage{}, apperr.New(apperr.Unavailable, "TAPD 需求仓储暂不可用")
	}
	return projectTAPDIssueStorage{issues, d, ctx, projectID, issueID, accounts, edit}, nil
}

func (s projectTAPDIssueStorage) Project(id string) (domain.Project, bool) {
	return s.executionProject(id)
}

func (s projectTAPDIssueStorage) User(id int64) (domain.User, bool) {
	return s.identity(id)
}

func (s projectTAPDIssueStorage) UserByLoginName(login string) (domain.User, bool) {
	user, found, err := s.accounts.IdentityByLogin(login)
	return user, found && err == nil
}

func (s projectTAPDIssueStorage) Users() []domain.User {
	return s.accounts.Users()
}

func (s projectTAPDIssueStorage) MCPServers() []domain.MCPServerDefinition {
	return s.executionAssetCatalog().MCPServers()
}

func (s projectTAPDIssueStorage) PutTAPDSyncedIssue(issue, existing domain.Issue) error {
	if s.issueID != "" && (s.issueID != issue.ID || s.issueID != existing.ID) {
		return issuestore.ErrIssueScopeChanged
	}
	return s.PutProjectSyncedIssue(s.ctx, issue, existing, s.projectID, s.edit)
}
