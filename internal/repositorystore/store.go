// SPDX-License-Identifier: GPL-3.0-only

package repositorystore

import (
	"context"
	"errors"
	"net/url"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/gitwork"
)

type Reader interface {
	Repositories() []domain.Repository
	Repository(id string) (domain.Repository, bool)
	DefaultRepository(ctx context.Context, projectID string) (domain.Repository, bool, error)
}

type Actor struct {
	UserID        int64
	PlatformAdmin bool
	AuthDisabled  bool
}

func (a Actor) Manages(project domain.Project) bool {
	return project.ID != "" && project.ArchivedAt == nil &&
		(a.AuthDisabled || a.PlatformAdmin || a.UserID > 0 && project.OwnerID == a.UserID)
}

type Store interface {
	Reader
	FindRepository(ctx context.Context, id string) (domain.Repository, bool, error)
	SaveRepository(ctx context.Context, repo, previous domain.Repository, actor Actor) (domain.Repository, error)
	DeleteScopedRepository(ctx context.Context, previous domain.Repository, actor Actor) error
}

// Validate checks persisted URLs so direct storage calls cannot bypass the
// transport checks applied by the HTTP repository parser.
func Validate(repo domain.Repository, allowLocal bool) error {
	if strings.TrimSpace(repo.ID) == "" || strings.TrimSpace(repo.ProjectID) == "" || strings.TrimSpace(repo.Name) == "" {
		return errors.New("repository id, project id and name are required")
	}
	if repo.GitToken != "" || domain.URLHasCredentials(repo.CloneURL) || domain.URLHasCredentials(repo.WebURL) {
		return errors.New("repository URLs cannot contain credentials")
	}
	if repo.WebURL != "" {
		if _, _, err := gitwork.GitHTTPRepositoryURL(repo.WebURL); err != nil {
			return errors.New("repository web URL must be a credential-free HTTP(S) URL")
		}
	}
	remote := repo.CloneURL
	if remote == "" {
		if allowLocal && strings.TrimSpace(repo.LocalPath) != "" {
			return nil
		}
		return errors.New("repository clone URL is required")
	}
	if err := gitwork.ValidateRemoteURL(remote, allowLocal); err != nil {
		return errors.New("invalid repository clone URL")
	}
	if u, err := url.Parse(remote); err == nil && strings.Contains(remote, "://") {
		if u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
			return errors.New("repository clone URL cannot contain query parameters or fragments")
		}
		if u.Scheme == "http" || u.Scheme == "https" {
			_, _, err := gitwork.GitHTTPRepositoryURL(remote)
			return err
		}
	}
	return nil
}
