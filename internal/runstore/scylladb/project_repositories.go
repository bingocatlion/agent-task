// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
)

func (r *ProjectsRepo) repositoryAdapter() *RepositoriesRepo {
	return &RepositoriesRepo{session: r.session, directory: r.repositoryDirectory, projects: r}
}

func (r *ProjectsRepo) projectReadColumns() projectColumns {
	columns := projectSettingsColumn
	if r.repositoryDirectory != "" {
		columns |= projectRepositoryTransferColumn
	}
	return columns
}

func (r *ProjectsRepo) validateProjectDefault(ctx context.Context, current projectRecord, id string) error {
	if id == "" {
		return nil
	}
	invalid := apperr.New(apperr.Invalid, "默认仓库必须属于当前项目")
	if r.repositoryDirectory == "" || current.id == "" || !current.archived.IsZero() {
		return invalid
	}
	head, found, err := r.repositoryAdapter().currentRepositoryDirectory(ctx, id)
	if err != nil {
		return err
	}
	if !found || head.projectID != current.id {
		return invalid
	}
	catalog, err := readRepositoryCatalog(current)
	if err != nil {
		return err
	}
	if _, ok := repositoryEntry(catalog, head); !ok {
		return invalid
	}
	return nil
}

func (r *ProjectsRepo) visibleProject(ctx context.Context, row projectRecord) (domain.Project, error) {
	project, err := row.fullProject()
	if err != nil || row.repositoryTransfer == "" || project.DefaultRepositoryID == "" {
		return project, err
	}
	head, found, err := r.repositoryAdapter().currentRepositoryDirectory(ctx, project.DefaultRepositoryID)
	if err != nil {
		return domain.Project{}, err
	}
	// Directory publication ends the old scope immediately. The transfer
	// will clear the stored default while it finishes cleaning up the source.
	if !found || head.phase != repositoryHeadActive || head.projectID != row.id {
		project.DefaultRepositoryID = ""
	}
	return project, nil
}
