// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"gorm.io/gorm"
)

func (r *CatalogRepo) FindRepository(ctx context.Context, id string) (domain.Repository, bool, error) {
	var row repositoryRow
	err := r.DB.WithContext(ctx).Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.Repository{}, false, nil
	}
	if err != nil {
		return domain.Repository{}, false, err
	}
	var repository domain.Repository
	if err := json.Unmarshal(row.Payload, &repository); err != nil {
		return domain.Repository{}, false, err
	}
	repository.ID, repository.ProjectID = row.ID, row.ProjectID
	return repository, true, nil
}

func (r *CatalogRepo) SaveRepository(ctx context.Context, next, previous domain.Repository, actor repositorystore.Actor) (domain.Repository, error) {
	if previous.ID != "" && previous.ID != next.ID {
		return domain.Repository{}, repositoryWriteConflict()
	}
	allowLocal := actor.AuthDisabled || actor.PlatformAdmin ||
		(previous.LocalPath != "" && previous.LocalPath == next.LocalPath && previous.CloneURL == next.CloneURL)
	if err := repositorystore.Validate(next, allowLocal); err != nil {
		return domain.Repository{}, apperr.New(apperr.Invalid, err.Error())
	}

	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		projects, err := r.lockRepositoryProjects(tx, actor, next.ProjectID, previous.ProjectID)
		if err != nil {
			return err
		}
		current, err := r.repositoryForWrite(tx, next.ID, previous)
		if err != nil {
			return err
		}
		if !actor.AuthDisabled && !actor.PlatformAdmin && next.LocalPath != current.LocalPath {
			return apperr.New(apperr.Forbidden, "只有平台管理员可以配置本地仓库目录")
		}
		next = domain.PublicRepository(next)
		next.CreatedAt = current.CreatedAt
		next.UpdatedAt = time.Now().UTC()
		if !next.UpdatedAt.After(current.UpdatedAt) {
			next.UpdatedAt = current.UpdatedAt.Add(time.Microsecond)
		}

		if current.ID == "" {
			next.CreatedAt = next.UpdatedAt
			err := tx.Create(&repositoryRow{
				ID: next.ID, ProjectID: next.ProjectID, Name: next.Name, Payload: mustJSON(next),
				Created: timePtr(next.CreatedAt), Updated: timePtr(next.UpdatedAt),
			}).Error
			if errors.Is(err, gorm.ErrDuplicatedKey) {
				return repositoryWriteConflict()
			}
			return err
		}
		if err := tx.Model(&repositoryRow{}).Where("id = ?", next.ID).Updates(map[string]any{
			"project_id": next.ProjectID, "name": next.Name, "payload": mustJSON(next), "updated_at": timePtr(next.UpdatedAt),
		}).Error; err != nil {
			return err
		}
		if current.ProjectID != next.ProjectID {
			return clearRepositoryDefault(tx, projects[current.ProjectID], current.ID)
		}
		return nil
	})
	if err != nil {
		return domain.Repository{}, err
	}
	return next, nil
}

func (r *CatalogRepo) DeleteScopedRepository(ctx context.Context, previous domain.Repository, actor repositorystore.Actor) error {
	if previous.ID == "" {
		return nil
	}
	if previous.ProjectID == "" {
		return repositoryWriteConflict()
	}
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		projects, err := r.lockRepositoryProjects(tx, actor, previous.ProjectID)
		if err != nil {
			return err
		}
		if _, err := r.repositoryForWrite(tx, previous.ID, previous); err != nil {
			return err
		}
		if err := tx.Where("id = ?", previous.ID).Delete(&repositoryRow{}).Error; err != nil {
			return err
		}
		return clearRepositoryDefault(tx, projects[previous.ProjectID], previous.ID)
	})
}

// Project rows serialize repository writes with owner, archive and default
// changes. A move takes both project locks in the same order.
func (r *CatalogRepo) lockRepositoryProjects(tx *gorm.DB, actor repositorystore.Actor, ids ...string) (map[string]projectRow, error) {
	slices.Sort(ids)
	projects := make(map[string]projectRow, len(ids))
	for _, id := range ids {
		if id == "" || projects[id].ID != "" {
			continue
		}
		var row projectRow
		err := r.locking(tx).Where("id = ?", id).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, apperr.New(apperr.Invalid, "project not found")
		}
		if err != nil {
			return nil, err
		}
		if err := validateRepositoryProjectActor(row, actor); err != nil {
			return nil, err
		}
		projects[id] = row
	}
	return projects, nil
}

func validateRepositoryProjectActor(row projectRow, actor repositorystore.Actor) error {
	project := domain.Project{}
	if err := json.Unmarshal(row.Payload, &project); err != nil {
		return err
	}
	project.ID, project.OwnerID = row.ID, 0
	if row.OwnerUserID != nil {
		project.OwnerID = *row.OwnerUserID
	}
	if !actor.Manages(project) {
		return apperr.New(apperr.Forbidden, "项目已归档或当前账户无权管理仓库")
	}
	return nil
}

func (r *CatalogRepo) repositoryForWrite(tx *gorm.DB, id string, previous domain.Repository) (domain.Repository, error) {
	var row repositoryRow
	err := r.locking(tx).Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if previous.ID != "" {
			return domain.Repository{}, repositoryWriteConflict()
		}
		return domain.Repository{}, nil
	}
	if err != nil {
		return domain.Repository{}, err
	}
	var current domain.Repository
	if err := json.Unmarshal(row.Payload, &current); err != nil {
		return domain.Repository{}, err
	}
	current.ID, current.ProjectID = row.ID, row.ProjectID
	if current.ID != previous.ID || current.ProjectID != previous.ProjectID ||
		!current.CreatedAt.Equal(previous.CreatedAt) || !current.UpdatedAt.Equal(previous.UpdatedAt) {
		return domain.Repository{}, repositoryWriteConflict()
	}
	return current, nil
}

func clearRepositoryDefault(tx *gorm.DB, project projectRow, repositoryID string) error {
	var payload map[string]json.RawMessage
	if err := json.Unmarshal(project.Payload, &payload); err != nil {
		return err
	}
	var current string
	if value := payload["defaultRepositoryId"]; len(value) > 0 {
		if err := json.Unmarshal(value, &current); err != nil {
			return err
		}
	}
	if current != repositoryID {
		return nil
	}
	delete(payload, "defaultRepositoryId")
	return tx.Model(&projectRow{}).Where("id = ?", project.ID).Updates(map[string]any{
		"payload": mustJSON(payload), "updated_at": timePtr(time.Now().UTC()),
	}).Error
}

func repositoryWriteConflict() error {
	return apperr.New(apperr.Conflict, "仓库已被创建、删除或更改，请刷新后重试")
}
