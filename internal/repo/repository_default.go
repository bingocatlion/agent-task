// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"

	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"
)

var _ repositorystore.Reader = (*CatalogRepo)(nil)

func (r *CatalogRepo) DefaultRepository(ctx context.Context, projectID string) (domain.Repository, bool, error) {
	if err := ctx.Err(); err != nil {
		return domain.Repository{}, false, err
	}
	project, ok := r.projects.Project(projectID)
	if !ok || project.ArchivedAt != nil || project.DefaultRepositoryID == "" {
		return domain.Repository{}, false, nil
	}
	definition, found := r.Repository(project.DefaultRepositoryID)
	return definition, found && definition.ProjectID == projectID, nil
}
