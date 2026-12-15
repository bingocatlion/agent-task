// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

const maxRepositoryCASAttempts = 8

func (r *RepositoriesRepo) SaveRepository(ctx context.Context, repo, previous domain.Repository, actor repositorystore.Actor) (domain.Repository, error) {
	if !validProjectID(repo.ID) || !validProjectID(repo.ProjectID) {
		return domain.Repository{}, apperr.New(apperr.Invalid, "invalid repository or project id")
	}
	if previous.ID != "" && (previous.ID != repo.ID || !validProjectID(previous.ProjectID)) {
		return domain.Repository{}, repositoryChanged()
	}
	allowLocal := actor.AuthDisabled || actor.PlatformAdmin ||
		previous.LocalPath != "" && previous.LocalPath == repo.LocalPath && previous.CloneURL == repo.CloneURL
	if err := repositorystore.Validate(repo, allowLocal); err != nil {
		return domain.Repository{}, apperr.New(apperr.Invalid, err.Error())
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	if previous.ID != "" && previous.ProjectID != repo.ProjectID {
		return r.transferRepository(ctx, repo, previous, actor)
	}
	if previous.ID == "" {
		return r.createRepository(ctx, repo, actor)
	}
	for range maxRepositoryCASAttempts {
		current, catalog, head, entry, err := r.repositoryForWrite(ctx, previous, actor)
		if err != nil {
			return domain.Repository{}, err
		}
		next, err := prepareRepositoryDefinition(repo, entry.Definition, actor)
		if err != nil {
			return domain.Repository{}, err
		}
		catalog[head.id] = repositoryCatalogEntry{Definition: next, Scope: head.scope}
		applied, err := r.commitProjectRepositoryCatalog(ctx, current, current, catalog, false)
		if err != nil || applied {
			if err != nil {
				return domain.Repository{}, err
			}
			return next, nil
		}
	}
	return domain.Repository{}, repositoryChanged()
}

func (r *RepositoriesRepo) createRepository(ctx context.Context, repo domain.Repository, actor repositorystore.Actor) (domain.Repository, error) {
	for range maxRepositoryCASAttempts {
		current, catalog, err := r.repositoryProjectForWrite(ctx, repo.ProjectID, actor)
		if err != nil {
			return domain.Repository{}, err
		}
		head, found, err := r.currentRepositoryDirectory(ctx, repo.ID)
		if err != nil {
			return domain.Repository{}, err
		}
		if !found || head.phase == repositoryHeadDeleted {
			if _, err := r.reserveNewRepositoryDirectory(ctx, head, repo.ID, repo.ProjectID); err != nil {
				return domain.Repository{}, err
			}
			// Read the target project after directory publication.
			continue
		}
		if head.phase != repositoryHeadActive {
			return domain.Repository{}, repositoryChanged()
		}
		entry, exists := catalog[repo.ID]
		if head.projectID != repo.ProjectID || exists && entry.Scope == head.scope && entry.Deleted {
			retired, err := r.reconcileDeletedRepository(ctx, head)
			if err != nil {
				return domain.Repository{}, err
			}
			if retired {
				continue
			}
			return domain.Repository{}, repositoryChanged()
		}
		if exists && !entry.Deleted {
			return domain.Repository{}, repositoryChanged()
		}
		next, err := prepareRepositoryDefinition(repo, domain.Repository{UpdatedAt: entry.Definition.UpdatedAt}, actor)
		if err != nil {
			return domain.Repository{}, err
		}
		catalog[repo.ID] = repositoryCatalogEntry{Definition: next, Scope: head.scope}
		applied, err := r.commitProjectRepositoryCatalog(ctx, current, current, catalog, false)
		if err != nil || applied {
			if err != nil {
				return domain.Repository{}, err
			}
			return next, nil
		}
	}
	return domain.Repository{}, repositoryChanged()
}

func (r *RepositoriesRepo) reconcileDeletedRepository(ctx context.Context, head repositoryDirectoryRow) (bool, error) {
	project, found, err := r.projects.readRecordWith(ctx, head.projectID, projectRepositoriesColumn|projectRepositoryTransferColumn)
	if err != nil || !found || project.repositoryTransfer != "" {
		return false, err
	}
	catalog, err := readRepositoryCatalog(project)
	if err != nil {
		return false, err
	}
	entry := catalog[head.id]
	if !entry.Deleted || entry.Scope != head.scope {
		return false, nil
	}
	// The tombstone fences every old project CAS. This only releases the
	// matching deleted scope, never a live repository or a pending create.
	if _, err := r.markRepositoryDirectoryDeleted(ctx, head); err != nil {
		return false, err
	}
	return true, nil
}

func (r *RepositoriesRepo) DeleteScopedRepository(ctx context.Context, previous domain.Repository, actor repositorystore.Actor) error {
	if previous.ID == "" {
		return nil
	}
	if !validProjectID(previous.ID) || !validProjectID(previous.ProjectID) {
		return repositoryChanged()
	}
	ctx, cancel := context.WithTimeout(ctx, projectTimeout)
	defer cancel()
	for range maxRepositoryCASAttempts {
		current, catalog, head, entry, err := r.repositoryForWrite(ctx, previous, actor)
		if err != nil {
			return err
		}
		entry.Deleted = true
		// Retain only identity and chronology for ID reuse and stale-edit
		// fencing. Deleted repository URLs and other settings are discarded.
		entry.Definition = domain.Repository{ID: entry.Definition.ID, ProjectID: entry.Definition.ProjectID,
			CreatedAt: entry.Definition.CreatedAt, UpdatedAt: entry.Definition.UpdatedAt}
		catalog[head.id] = entry
		next, clearDefault, err := clearRepositoryDefaultSettings(current, head.id)
		if err != nil {
			return err
		}
		applied, err := r.commitProjectRepositoryCatalog(ctx, current, next, catalog, clearDefault)
		if err != nil || applied {
			return err
		}
	}
	return repositoryChanged()
}

func (r *RepositoriesRepo) repositoryProjectForWrite(ctx context.Context, id string, actor repositorystore.Actor) (projectRecord, repositoryCatalog, error) {
	for range 2 {
		project, found, err := r.readRepositoryProject(ctx, id)
		if err != nil {
			return projectRecord{}, nil, err
		}
		if !found {
			return projectRecord{}, nil, apperr.New(apperr.Invalid, "project not found")
		}
		if err := repositoryProjectActor(project, actor); err != nil {
			return projectRecord{}, nil, err
		}
		if project.repositoryTransfer == "" {
			catalog, err := readRepositoryCatalog(project)
			return project, catalog, err
		}
		if err := r.projects.RecoverProjectRepositoryTransfer(ctx, id); err != nil {
			return projectRecord{}, nil, err
		}
	}
	return projectRecord{}, nil, repositoryTransferInProgress()
}

func (r *RepositoriesRepo) repositoryForWrite(ctx context.Context, previous domain.Repository, actor repositorystore.Actor) (
	projectRecord, repositoryCatalog, repositoryDirectoryRow, repositoryCatalogEntry, error,
) {
	current, catalog, err := r.repositoryProjectForWrite(ctx, previous.ProjectID, actor)
	if err != nil {
		return projectRecord{}, nil, repositoryDirectoryRow{}, repositoryCatalogEntry{}, err
	}
	head, found, err := r.currentRepositoryDirectory(ctx, previous.ID)
	if err != nil {
		return projectRecord{}, nil, repositoryDirectoryRow{}, repositoryCatalogEntry{}, err
	}
	entry, visible := repositoryEntry(catalog, head)
	if !found || !visible || !sameRepositoryDefinition(entry, previous) {
		return projectRecord{}, nil, repositoryDirectoryRow{}, repositoryCatalogEntry{}, repositoryChanged()
	}
	return current, catalog, head, catalog[head.id], nil
}

func repositoryChanged() error {
	return apperr.New(apperr.Conflict, "仓库已被创建、删除或更改，请刷新后重试")
}

func repositoryTransferInProgress() error {
	return apperr.New(apperr.Conflict, "项目正在迁移仓库，请刷新后重试")
}

func sameRepositoryDefinition(current, expected domain.Repository) bool {
	return current.ID == expected.ID && current.ProjectID == expected.ProjectID &&
		current.CreatedAt.Equal(expected.CreatedAt) && current.UpdatedAt.Equal(expected.UpdatedAt)
}

func prepareRepositoryDefinition(repo, current domain.Repository, actor repositorystore.Actor) (domain.Repository, error) {
	localUnchanged := repo.LocalPath != "" && repo.LocalPath == current.LocalPath && repo.CloneURL == current.CloneURL
	if !actor.AuthDisabled && !actor.PlatformAdmin && repo.LocalPath != current.LocalPath {
		return domain.Repository{}, apperr.New(apperr.Forbidden, "只有平台管理员可以配置本地仓库目录")
	}
	if err := repositorystore.Validate(repo, actor.AuthDisabled || actor.PlatformAdmin || localUnchanged); err != nil {
		return domain.Repository{}, apperr.New(apperr.Invalid, err.Error())
	}
	now := time.Now().UTC()
	if !now.After(current.UpdatedAt) {
		now = current.UpdatedAt.Add(time.Nanosecond)
	}
	next := domain.PublicRepository(repo)
	next.UpdatedAt, next.CreatedAt = now, current.CreatedAt
	if next.CreatedAt.IsZero() {
		next.CreatedAt = now
	}
	return next, nil
}

func prepareRepositoryProjectWrite(next projectRecord, catalog repositoryCatalog) (projectRecord, error) {
	if next.version == math.MaxInt64 {
		return projectRecord{}, errors.New("ScyllaDB execution project version is exhausted")
	}
	var err error
	next.repositories, err = json.Marshal(catalog)
	if err != nil {
		return projectRecord{}, err
	}
	if len(next.repositories) > maxRepositoryCatalogPayload {
		return projectRecord{}, apperr.New(apperr.Conflict, "项目仓库记录达到存储上限")
	}
	next.version++
	next.operation, err = gocql.RandomUUID()
	now := time.Now().UTC().Truncate(time.Millisecond)
	if now.After(next.updated) {
		next.updated = now
	} else {
		next.updated = next.updated.Add(time.Millisecond)
	}
	return next, err
}

func (r *RepositoriesRepo) commitProjectRepositoryCatalog(ctx context.Context, current, next projectRecord,
	catalog repositoryCatalog, writeSettings bool,
) (bool, error) {
	next, err := prepareRepositoryProjectWrite(next, catalog)
	if err != nil {
		return false, err
	}
	fields := "repositories = ?, updated_at = ?, project_version = ?, operation_id = ?"
	args := []any{next.repositories, next.updated, next.version, next.operation}
	if writeSettings {
		fields += ", settings = ?"
		args = append(args, next.settings)
	}
	query := "UPDATE " + r.projects.projects + " SET " + fields + " WHERE project_id = ? IF project_version = ? AND operation_id = ?"
	args = append(args, next.id, current.version, current.operation)
	return r.projects.commitProject(ctx, next, query, args...)
}

func clearRepositoryDefaultSettings(project projectRecord, repoID string) (projectRecord, bool, error) {
	var settings map[string]json.RawMessage
	if json.Unmarshal(project.settings, &settings) != nil || settings == nil {
		return projectRecord{}, false, errors.New("invalid ScyllaDB execution project settings")
	}
	var current string
	if value := settings["defaultRepositoryId"]; len(value) != 0 {
		if json.Unmarshal(value, &current) != nil {
			return projectRecord{}, false, errors.New("invalid ScyllaDB execution project default repository")
		}
	}
	if current != repoID {
		return project, false, nil
	}
	delete(settings, "defaultRepositoryId")
	var err error
	project.settings, err = json.Marshal(settings)
	return project, err == nil, err
}
