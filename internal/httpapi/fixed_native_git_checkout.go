// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"errors"
	"net/http"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/gitcredentialstore"
	"agentflow/internal/gitwork"
	"agentflow/internal/runstore/scylladb"
)

func (d deps) freezeNativeGitRepositories(ctx context.Context, project domain.Project, key string,
	selected []domain.RepositoryContext,
) ([]domain.RepositoryContext, error) {
	if len(selected) == 0 && project.DefaultRepositoryID == "" {
		return nil, nil
	}
	store := d.repositoryStorage()
	lookup := store.Repository
	if len(selected) == 0 && project.DefaultRepositoryID != "" {
		repository, found, err := store.DefaultRepository(ctx, project.ID)
		if err != nil {
			return nil, err
		}
		if !found || repository.ID != project.DefaultRepositoryID || repository.ProjectID != project.ID {
			return nil, HTTPError{http.StatusBadRequest, "bound repository is invalid"}
		}
		selected = []domain.RepositoryContext{{RepositoryID: repository.ID}}
		lookup = func(id string) (domain.Repository, bool) { return repository, id == repository.ID }
	}
	if d.gitHTTPS == nil {
		return nil, scylladb.ErrFixedNativeScriptUnsupported
	}
	snapshots, err := gitcredentialstore.FreezeFixedRepositories(project.ID, key, selected, lookup)
	if err != nil {
		if _, ok := apperr.As(err); ok {
			return nil, err
		}
		return nil, errors.Join(scylladb.ErrFixedNativeScriptUnsupported, err)
	}
	for _, snapshot := range snapshots {
		endpoint, _ := gitwork.GitHTTPRemoteEndpoint(snapshot.CloneURL)
		approved, err := d.gitHTTPS.PlatformGitHTTPSAddresses(ctx, endpoint.Authority)
		if err != nil {
			return nil, err
		}
		if len(approved) == 0 {
			return nil, HTTPError{http.StatusBadRequest, scylladb.ErrGitHTTPSOriginNotAuthorized.Error()}
		}
	}
	return snapshots, nil
}

func bindNativeRunRepositories(run *domain.Run, repositories []domain.RepositoryContext) {
	if len(repositories) > 0 {
		run.Repository, run.Repositories = repositories[0], repositories
	}
}
