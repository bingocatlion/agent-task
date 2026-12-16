package repo

import (
	"context"
	"errors"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"gorm.io/gorm"
)

type SOPDetectionProject struct {
	ID     string
	Config domain.SOPDetectionConfig
}

func (r *ProjectsRepo) SOPDetectionProjects() ([]SOPDetectionProject, error) {
	var rows []projectRow
	// JSON true is returned as text on MySQL and an integer on SQLite.
	enabled := r.sqlPayloadJSONText("sopDetection.enabled")
	if err := r.DB.Select("id", "payload").Where(enabled+" = ? OR "+enabled+" = ?", "true", 1).Order("id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]SOPDetectionProject, 0, len(rows))
	for _, row := range rows {
		var p domain.Project
		if jsonUnmarshal(row.Payload, &p) == nil && p.ArchivedAt == nil && p.SOPDetection != nil && p.SOPDetection.Enabled {
			out = append(out, SOPDetectionProject{row.ID, *p.SOPDetection})
		}
	}
	return out, nil
}

func (r *ProjectsRepo) PutSOPDetection(projectID string, setting domain.SOPDetectionConfig) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var row projectRow
		if err := r.locking(tx).Where("id = ?", projectID).Take(&row).Error; err != nil {
			return err
		}
		var project domain.Project
		if err := jsonUnmarshal(row.Payload, &project); err != nil {
			return err
		}
		if project.ArchivedAt != nil {
			return gorm.ErrRecordNotFound
		}
		if current := project.SOPDetection; current != nil && current.Enabled && setting.Enabled {
			setting.EnabledAt = current.EnabledAt
		}
		project.SOPDetection = &setting
		return tx.Model(&projectRow{}).Where("id = ?", projectID).Update("payload", mustJSON(project)).Error
	})
}

var _ projectstore.EvolutionBudgetWriter = (*ProjectsRepo)(nil)

// PutEvolutionBudget retains the trusted repository write used by internal callers.
func (r *ProjectsRepo) PutEvolutionBudget(projectID string, budget domain.EvoBudgetConfig) error {
	return r.writeEvolutionBudget(context.Background(), projectstore.EvolutionBudgetUpdate{
		ProjectID: projectID, MayManageAnyProject: true, Budget: budget,
	})
}

func (r *ProjectsRepo) UpdateEvolutionBudget(ctx context.Context, req projectstore.EvolutionBudgetUpdate) error {
	req.Budget.UpdatedBy = req.ActorID
	err := r.writeEvolutionBudget(ctx, req)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return apperr.New(apperr.NotFound, "项目不存在或已删除")
	}
	return err
}

func (r *ProjectsRepo) writeEvolutionBudget(ctx context.Context, req projectstore.EvolutionBudgetUpdate) error {
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row projectRow
		if err := r.locking(tx).Where("id = ?", req.ProjectID).Take(&row).Error; err != nil {
			return err
		}
		var project domain.Project
		if err := jsonUnmarshal(row.Payload, &project); err != nil {
			return err
		}
		if project.ArchivedAt != nil {
			return gorm.ErrRecordNotFound
		}
		if err := r.checkBudgetActor(tx, row, req); err != nil {
			return err
		}
		project.EvolutionBudget = &req.Budget
		return tx.Model(&projectRow{}).Where("id = ?", row.ID).Update("payload", mustJSON(project)).Error
	}, r.admissionTxOptions()...)
}

// Membership writes take the same project row before replacing the roster.
func (r *ProjectsRepo) checkBudgetActor(tx *gorm.DB, row projectRow, req projectstore.EvolutionBudgetUpdate) error {
	if req.MayManageAnyProject {
		return nil
	}
	if req.ActorID <= 0 {
		return apperr.New(apperr.Forbidden, "请先登录")
	}
	if row.OwnerUserID == nil || *row.OwnerUserID == 0 || *row.OwnerUserID == req.ActorID {
		return nil
	}
	var member projectMemberRow
	err := tx.Select("role").Where("project_id = ? AND user_id = ?", row.ID, req.ActorID).Take(&member).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}
	if !strings.EqualFold(strings.TrimSpace(member.Role), domain.ProjectRoleMaintainer) {
		return apperr.New(apperr.Forbidden, "仅项目负责人、维护者或平台管理员可调整 RSI Token 预算")
	}
	return nil
}
