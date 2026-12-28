// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"fmt"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/tracker"

	"github.com/gin-gonic/gin"
)

type trackerIssueWriter interface {
	PublishTrackerIssue(context.Context, domain.Issue, *domain.Issue, int64) error
}

type projectIssuePublisher struct {
	trackerIssueWriter
	projectTrackerCatalog
}

type projectTrackerCatalog struct{ deps }

var (
	_ tracker.ProjectIssuePublisher                = projectIssuePublisher{}
	_ tracker.ProjectClarificationWriteBackCatalog = projectTrackerCatalog{}
)

func (s projectTrackerCatalog) Project(id string) (domain.Project, bool) {
	project, found := s.executionProject(id)
	return project, found && project.ID == id
}

func (s projectTrackerCatalog) Repository(id string) (domain.Repository, bool) {
	return s.repositoryStorage().Repository(id)
}

func (s projectTrackerCatalog) User(id int64) (domain.User, bool) {
	user, found := s.identity(id)
	return user, found && user.ID == id
}

func (s projectTrackerCatalog) MCPServers() []domain.MCPServerDefinition {
	return s.executionAssetCatalog().MCPServers()
}

func (d deps) publishTrackerIssue(c *gin.Context, issue domain.Issue, previous *domain.Issue, target string) (domain.Issue, error) {
	if target == "gongfeng" && issue.RepositoryID == "" {
		return issue, apperr.New(apperr.Invalid, "同步到工蜂 Issue 需要先绑定代码仓库")
	}
	writer, supported := d.issueStorage().(trackerIssueWriter)
	if !supported || d.sync == nil {
		return issue, apperr.New(apperr.Unavailable, "外部单据写入仓储暂不可用")
	}
	var writerID int64
	if d.authRequired() && !d.isPlatformAdmin(c.Request) {
		user, found := d.requestUser(c.Request, true)
		if !found || user.ID <= 0 {
			return issue, issuestore.ErrIssueEditForbidden
		}
		writerID = user.ID
	}
	if issue.ID == "" {
		issue.ID = fmt.Sprintf("issue-%d", time.Now().UnixNano())
	}
	return d.sync.PublishProjectIssue(c.Request.Context(), d.repo.SyncConfig(), projectIssuePublisher{writer, projectTrackerCatalog{d}}, issue, previous, writerID, target)
}
