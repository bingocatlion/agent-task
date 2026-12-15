package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectcredentialstore"
	"gorm.io/gorm"
)

var (
	ErrProjectCredentialUnavailable = projectcredentialstore.ErrUnavailable
	ErrProjectCredentialKey         = projectcredentialstore.ErrKey
	ErrProjectCredentialName        = projectcredentialstore.ErrName
)

type ProjectCredentialsRepo struct {
	*deps
	projects *ProjectsRepo
}

type projectCredentialRow struct {
	ID         string    `gorm:"column:id;primaryKey;size:64"`
	ProjectID  string    `gorm:"column:project_id;size:64;not null;uniqueIndex:idx_project_credential_name,priority:1"`
	Name       string    `gorm:"column:name;size:80;not null;uniqueIndex:idx_project_credential_name,priority:2"`
	Kind       string    `gorm:"column:kind;size:32;not null"`
	Variables  []byte    `gorm:"column:variables;type:json;not null"`
	Ciphertext []byte    `gorm:"column:ciphertext;type:mediumblob;not null"`
	Disabled   bool      `gorm:"column:disabled;not null;default:false"`
	UpdatedAt  time.Time `gorm:"column:updated_at;not null"`
}

func (projectCredentialRow) TableName() string { return "project_credentials" }

func (row projectCredentialRow) metadata() (domain.ProjectCredential, error) {
	out := domain.ProjectCredential{ID: row.ID, ProjectID: row.ProjectID, Name: row.Name, Kind: row.Kind, Disabled: row.Disabled, UpdatedAt: row.UpdatedAt}
	if err := json.Unmarshal(row.Variables, &out.Variables); err != nil {
		return domain.ProjectCredential{}, fmt.Errorf("读取项目凭据字段失败")
	}
	return out, nil
}

func (r *ProjectCredentialsRepo) ProjectCredentials(ctx context.Context, projectID string) ([]domain.ProjectCredential, error) {
	var rows []projectCredentialRow
	err := r.DB.WithContext(ctx).Omit("ciphertext").Where("project_id = ?", projectID).Order("name, id").Find(&rows).Error
	if err != nil {
		return nil, err
	}
	out := make([]domain.ProjectCredential, 0, len(rows))
	for _, row := range rows {
		if row.ProjectID != projectID {
			continue
		}
		item, err := row.metadata()
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func (r *ProjectCredentialsRepo) SaveProjectCredential(ctx context.Context, projectID, id string, create bool, input domain.ProjectCredentialInput) (domain.ProjectCredential, error) {
	if err := input.Validate(); err != nil {
		return domain.ProjectCredential{}, err
	}
	box, err := projectcredentialstore.Cipher()
	if err != nil {
		return domain.ProjectCredential{}, err
	}
	row := projectCredentialRow{ID: id, ProjectID: projectID}
	err = r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if !create {
			if err := r.locking(tx).Where("project_id = ? AND id = ?", projectID, id).Take(&row).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return ErrProjectCredentialUnavailable
				}
				return err
			}
			if row.ProjectID != projectID || row.ID != id {
				return ErrProjectCredentialUnavailable
			}
		}
		names, ciphertext, err := projectcredentialstore.Seal(box, projectID, id, input, row.Ciphertext)
		if err != nil {
			return err
		}
		row.Name, row.Kind, row.Disabled = strings.TrimSpace(input.Name), input.Kind, input.Disabled
		row.UpdatedAt = time.Now().UTC()
		row.Variables, row.Ciphertext = mustJSON(names), ciphertext
		if create {
			return tx.Create(&row).Error
		}
		return tx.Model(&row).Where("project_id = ? AND id = ?", projectID, id).
			Select("name", "kind", "variables", "ciphertext", "disabled", "updated_at").Updates(&row).Error
	})
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		err = ErrProjectCredentialName
	}
	if err != nil {
		return domain.ProjectCredential{}, err
	}
	return row.metadata()
}

func (r *ProjectCredentialsRepo) DeleteProjectCredential(ctx context.Context, projectID, id string) error {
	result := r.DB.WithContext(ctx).Where("project_id = ? AND id = ?", projectID, id).Delete(&projectCredentialRow{})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected == 0 {
		return ErrProjectCredentialUnavailable
	}
	return nil
}

func (r *ProjectCredentialsRepo) selectedProjectCredentials(ctx context.Context, projectID string, ids []string, includeValues bool) ([]projectCredentialRow, error) {
	rows, err := r.availableProjectCredentials(ctx, projectID, ids, includeValues)
	if err == nil && len(rows) != len(ids) {
		return nil, ErrProjectCredentialUnavailable
	}
	return rows, err
}

func (r *ProjectCredentialsRepo) availableProjectCredentials(ctx context.Context, projectID string, ids []string, includeValues bool) ([]projectCredentialRow, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if err := projectcredentialstore.BindingIDs(ids); err != nil {
		return nil, err
	}
	seen := make(map[string]bool, len(ids))
	for _, id := range ids {
		seen[id] = true
	}
	project, ok := r.projects.Project(projectID)
	if !ok || project.ID != projectID || project.ArchivedAt != nil {
		return nil, ErrProjectCredentialUnavailable
	}
	query := r.DB.WithContext(ctx).Where("project_id = ? AND id IN ? AND disabled = ?", projectID, ids, false)
	if !includeValues {
		query = query.Omit("ciphertext")
	}
	var rows []projectCredentialRow
	if err := query.Find(&rows).Error; err != nil {
		return nil, err
	}
	available := rows[:0]
	for _, row := range rows {
		if row.ProjectID == projectID && seen[row.ID] {
			available = append(available, row)
		}
	}
	return available, nil
}

// ProjectCredentialVariableNames validates bindings without decrypting values.
func (r *ProjectCredentialsRepo) ProjectCredentialVariableNames(ctx context.Context, projectID string, ids []string) ([]string, error) {
	rows, err := r.selectedProjectCredentials(ctx, projectID, ids, false)
	if err != nil {
		return nil, err
	}
	_, names, err := projectCredentialMetadata(rows)
	return names, err
}

// AvailableProjectCredentialMetadata returns the currently usable part of a
// conversation's selection. Missing or disabled bindings can outlive a chat.
func (r *ProjectCredentialsRepo) AvailableProjectCredentialMetadata(ctx context.Context, projectID string, ids []string) ([]domain.ProjectCredential, error) {
	rows, err := r.availableProjectCredentials(ctx, projectID, ids, false)
	if err != nil {
		return nil, err
	}
	items, _, err := projectCredentialMetadata(rows)
	return items, err
}

func projectCredentialMetadata(rows []projectCredentialRow) ([]domain.ProjectCredential, []string, error) {
	items := make([]domain.ProjectCredential, 0, len(rows))
	for _, row := range rows {
		item, err := row.metadata()
		if err != nil {
			return nil, nil, err
		}
		items = append(items, item)
	}
	names, err := projectcredentialstore.VariableNames(items)
	return items, names, err
}

// ResolveProjectCredentialEnv requires all bindings in a saved workflow.
func (r *ProjectCredentialsRepo) ResolveProjectCredentialEnv(ctx context.Context, projectID string, ids []string) (map[string]string, error) {
	rows, err := r.selectedProjectCredentials(ctx, projectID, ids, true)
	if err != nil {
		return nil, err
	}
	return projectCredentialEnvironment(rows)
}

// ResolveAvailableProjectCredentialEnv re-reads the current bindings when a
// conversation launches a process, including after a change during setup.
func (r *ProjectCredentialsRepo) ResolveAvailableProjectCredentialEnv(ctx context.Context, projectID string, ids []string) (map[string]string, error) {
	rows, err := r.availableProjectCredentials(ctx, projectID, ids, true)
	if err != nil {
		return nil, err
	}
	return projectCredentialEnvironment(rows)
}

func projectCredentialEnvironment(rows []projectCredentialRow) (map[string]string, error) {
	sealed := make([]projectcredentialstore.SealedCredential, 0, len(rows))
	for _, row := range rows {
		sealed = append(sealed, projectcredentialstore.SealedCredential{
			Metadata: domain.ProjectCredential{ProjectID: row.ProjectID, ID: row.ID}, Ciphertext: row.Ciphertext,
		})
	}
	return projectcredentialstore.Environment(sealed)
}
