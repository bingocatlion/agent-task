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

var _ projectstore.SOPDetectionSettings = (*ProjectsRepo)(nil)

func (r *ProjectsRepo) ReadSOPDetection(projectID string) (domain.SOPDetectionConfig, bool, error) {
	var setting domain.SOPDetectionConfig
	var row projectRow
	err := r.DB.Select("id", "payload").Where("id = ?", projectID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return setting, false, nil
	}
	if err != nil {
		return setting, false, err
	}
	var project domain.Project
	if err := jsonUnmarshal(row.Payload, &project); err != nil {
		return setting, false, err
	}
	if project.ArchivedAt != nil || row.ID != projectID {
		return setting, false, nil
	}
	if project.SOPDetection != nil {
		setting = *project.SOPDetection
	}
	return setting, true, nil
}

func (r *ProjectsRepo) SOPDetectionProjects() ([]projectstore.SOPDetectionProject, error) {
	var rows []projectRow
	// Extraction returns text on PostgreSQL and MySQL and an integer on SQLite.
	enabled := r.sqlPayloadJSONText("sopDetection.enabled")
	var jsonTrue any = 1
	if r.isMySQL() || r.isPostgres() {
		jsonTrue = "true"
	}
	if err := r.DB.Select("id", "payload").Where(enabled+" = ?", jsonTrue).Order("id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]projectstore.SOPDetectionProject, 0, len(rows))
	for _, row := range rows {
		var p domain.Project
		if jsonUnmarshal(row.Payload, &p) == nil && p.ArchivedAt == nil && p.SOPDetection != nil && p.SOPDetection.Enabled {
			out = append(out, projectstore.SOPDetectionProject{ID: row.ID, Config: *p.SOPDetection})
		}
	}
	return out, nil
}

func (r *ProjectsRepo) PutSOPDetection(projectID string, setting domain.SOPDetectionConfig) error {
	_, err := r.writeSOPDetection(context.Background(), projectstore.SOPDetectionUpdate{
		ProjectID: projectID, MayManageAnyProject: true, Config: setting,
	})
	return err
}

func (r *ProjectsRepo) UpdateSOPDetection(ctx context.Context, req projectstore.SOPDetectionUpdate) (domain.SOPDetectionConfig, error) {
	if req.Config.Enabled {
		req.Config.ConfiguredBy = req.ActorID
	}
	setting, err := r.writeSOPDetection(ctx, req)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		err = apperr.New(apperr.NotFound, "项目不存在或已删除")
	}
	return setting, err
}

func (r *ProjectsRepo) writeSOPDetection(ctx context.Context, req projectstore.SOPDetectionUpdate) (domain.SOPDetectionConfig, error) {
	setting := req.Config
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row projectRow
		if err := r.locking(tx).Where("id = ?", req.ProjectID).Take(&row).Error; err != nil {
			return err
		}
		var project domain.Project
		if err := jsonUnmarshal(row.Payload, &project); err != nil {
			return err
		}
		if project.ArchivedAt != nil || row.ID != req.ProjectID {
			return gorm.ErrRecordNotFound
		}
		if !req.MayManageAnyProject {
			membership := domain.Project{}
			if row.OwnerUserID != nil {
				membership.OwnerID = *row.OwnerUserID
			}
			members, err := r.projectMembersInTx(tx, row.ID)
			if err != nil {
				return err
			}
			membership.Members = members
			open := req.AllowOpenProject && membership.OwnerID == 0 && len(members) == 0
			if req.ActorID <= 0 || (!open && !membership.HasWritableMember(req.ActorID)) {
				return apperr.New(apperr.Forbidden, "只有项目成员、项目 Owner 或平台管理员可以修改该项目的内容")
			}
		}
		if current := project.SOPDetection; current != nil {
			if current.Enabled && setting.Enabled {
				setting.EnabledAt = current.EnabledAt
			}
			if !setting.Enabled {
				setting.Model = current.Model
			}
		}
		project.SOPDetection = &setting
		return tx.Model(&projectRow{}).Where("id = ?", row.ID).Update("payload", mustJSON(project)).Error
	}, r.admissionTxOptions()...)
	return setting, err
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
