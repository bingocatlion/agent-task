package repo

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ---------- Projects ----------

var _ projectstore.Store = (*ProjectsRepo)(nil)
var _ projectstore.EvaluationPolicies = (*ProjectsRepo)(nil)

func (r *ProjectsRepo) lockProjectInTx(tx *gorm.DB, id string) error {
	var row projectRow
	return r.locking(tx).Select("id").Where("id = ?", id).First(&row).Error
}

// Projects lists live projects; deleted (archived) ones are left out. Project
// still returns an archived project so its history and restore keep working.
func (r *ProjectsRepo) Projects() []domain.Project {
	var rows []projectRow
	if err := r.DB.Find(&rows).Error; err != nil {
		return []domain.Project{}
	}
	var memberRows []projectMemberRow
	members := map[string][]domain.ProjectMember{}
	if len(rows) > 0 {
		_ = r.DB.Order("user_id").Find(&memberRows).Error
		for _, member := range memberRows {
			members[member.ProjectID] = append(members[member.ProjectID], domain.ProjectMember{UserID: member.UserID, Role: member.Role})
		}
	}
	out := make([]domain.Project, 0, len(rows))
	for _, row := range rows {
		var project domain.Project
		if jsonUnmarshal(row.Payload, &project) != nil || project.ArchivedAt != nil {
			continue
		}
		if row.OwnerUserID != nil {
			project.OwnerID = *row.OwnerUserID
		} else {
			project.OwnerID = 0
		}
		project.BusinessDomainID = row.BusinessDomainID
		if row.Updated != nil {
			project.UpdatedAt = *row.Updated
		}
		project.Members = members[project.ID]
		if project.Members == nil {
			project.Members = []domain.ProjectMember{}
		}
		project.MembersVersion = projectstore.MembersVersion(project.OwnerID, project.Members)
		out = append(out, project)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// BusinessReportProjects reads the project attributes used for report scope.
// An unavailable or corrupt catalog must not be interpreted as an empty scope.
func (r *ProjectsRepo) BusinessReportProjects(ctx context.Context) ([]domain.Project, error) {
	var rows []projectRow
	if err := r.DB.WithContext(ctx).Select("id", "owner_user_id", "business_domain_id", "payload").Find(&rows).Error; err != nil {
		return nil, err
	}
	projects := make([]domain.Project, 0, len(rows))
	for _, row := range rows {
		var project *domain.Project
		if err := jsonUnmarshal(row.Payload, &project); err != nil {
			return nil, fmt.Errorf("decode project %q for business report: %w", row.ID, err)
		}
		if project == nil || (project.ID != "" && project.ID != row.ID) {
			return nil, fmt.Errorf("invalid business report project record %q", row.ID)
		}
		if project.ArchivedAt != nil {
			continue
		}
		scope := domain.Project{ID: row.ID, Name: project.Name, BusinessDomainID: row.BusinessDomainID}
		if row.OwnerUserID != nil {
			scope.OwnerID = *row.OwnerUserID
		}
		projects = append(projects, scope)
	}
	sort.Slice(projects, func(i, j int) bool {
		if projects[i].Name != projects[j].Name {
			return projects[i].Name < projects[j].Name
		}
		return projects[i].ID < projects[j].ID
	})
	return projects, nil
}

func (r *ProjectsRepo) Project(id string) (domain.Project, bool) {
	project, err := r.projectWithMembersInTx(r.DB, id)
	return project, err == nil
}

func (r *ProjectsRepo) ReadRunEvalPolicy(id string) (domain.RunEvalPolicy, error) {
	if id == "" {
		return domain.RunEvalPolicy{}, nil
	}
	var row projectRow
	err := r.DB.Select("payload").Where("id = ?", id).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.RunEvalPolicy{}, nil
	}
	if err != nil {
		return domain.RunEvalPolicy{}, err
	}
	var project domain.Project
	if err := jsonUnmarshal(row.Payload, &project); err != nil {
		return domain.RunEvalPolicy{}, err
	}
	return project.RunEval, nil
}

func (r *ProjectsRepo) projectWithMembersInTx(tx *gorm.DB, id string) (domain.Project, error) {
	// A caller may pass a FOR UPDATE chain. Clone its statement on each
	// query so both reads keep the transaction and lock clause, without
	// carrying the projects table, predicate or Take limit into members.
	tx = tx.Session(&gorm.Session{})
	var row projectRow
	if err := tx.Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.Project{}, err
	}
	var project domain.Project
	if err := jsonUnmarshal(row.Payload, &project); err != nil {
		return domain.Project{}, err
	}
	if row.OwnerUserID != nil {
		project.OwnerID = *row.OwnerUserID
	} else {
		project.OwnerID = 0
	}
	project.BusinessDomainID = row.BusinessDomainID
	if row.Updated != nil {
		project.UpdatedAt = *row.Updated
	}
	members, err := r.projectMembersInTx(tx, project.ID)
	if err != nil {
		return domain.Project{}, err
	}
	project.Members = members
	project.MembersVersion = projectstore.MembersVersion(project.OwnerID, project.Members)
	return project, nil
}

// ProjectMembership accepts the database's identifier comparison rules. It
// can return a canonical ID whose spelling differs from the requested ID.
func (r *ProjectsRepo) ProjectMembership(id string) (domain.Project, bool, error) {
	projects, err := r.ProjectMemberships([]string{id})
	for _, project := range projects {
		return project, true, nil
	}
	return domain.Project{}, false, err
}

func (r *ProjectsRepo) ProjectMemberships(ids []string) (map[string]domain.Project, error) {
	out := make(map[string]domain.Project, len(ids))
	for start := 0; start < len(ids); start += 500 {
		batch := ids[start:min(start+500, len(ids))]
		var rows []struct {
			ID          string
			OwnerUserID *int64
			UserID      *int64
			Role        string
		}
		// A single statement reads each project's owner and roster from the
		// same snapshot, including projects with no members.
		err := r.DB.Table("projects AS p").
			Select("p.id, p.owner_user_id, m.user_id, m.role").
			Joins("LEFT JOIN project_members AS m ON m.project_id = p.id").
			Where("p.id IN ?", batch).
			Order("p.id, m.user_id").
			Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		for i, row := range rows {
			project := out[row.ID]
			if i == 0 || rows[i-1].ID != row.ID {
				project = domain.Project{ID: row.ID}
				if row.OwnerUserID != nil {
					project.OwnerID = *row.OwnerUserID
				}
			}
			if row.UserID != nil {
				project.Members = append(project.Members, domain.ProjectMember{UserID: *row.UserID, Role: row.Role})
			}
			out[row.ID] = project
		}
	}
	return out, nil
}

// ReadableProjectIDs excludes archived projects from normal lists and keeps
// unrestricted legacy projects visible.
func (r *ProjectsRepo) ReadableProjectIDs(userID int64) (map[string]bool, error) {
	archivedAt := r.sqlColumnJSONText("p.payload", "archivedAt")
	payloadID := r.sqlColumnJSONText("p.payload", "id")
	var ids []string
	err := r.DB.Table("projects AS p").
		Where("COALESCE("+archivedAt+", '') IN ('', 'null')").
		Where("COALESCE(NULLIF("+payloadID+", 'null'), '') <> ''").
		Where(`((? > 0 AND (p.owner_user_id = ? OR EXISTS (
			SELECT 1 FROM project_members m WHERE m.project_id = p.id AND m.user_id = ?
		))) OR (COALESCE(p.owner_user_id, 0) = 0 AND NOT EXISTS (
			SELECT 1 FROM project_members m WHERE m.project_id = p.id
		)))`, userID, userID, userID).
		Pluck("p.id", &ids).Error
	if err != nil {
		return nil, err
	}
	readable := make(map[string]bool, len(ids))
	for _, id := range ids {
		readable[id] = true
	}
	return readable, nil
}

func (r *ProjectsRepo) projectMembersInTx(tx *gorm.DB, projectID string) ([]domain.ProjectMember, error) {
	var rows []projectMemberRow
	if err := tx.Where("project_id = ?", projectID).Order("user_id").Find(&rows).Error; err != nil {
		return nil, err
	}
	members := make([]domain.ProjectMember, 0, len(rows))
	for _, row := range rows {
		members = append(members, domain.ProjectMember{UserID: row.UserID, Role: row.Role})
	}
	return members, nil
}

// SetProjectArchived deletes (at != nil) or restores (at == nil) a project
// without touching its settings, members or requirements.
func (r *ProjectsRepo) SetProjectArchived(id string, at *time.Time, by int64) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		_, err := r.setProjectArchivedInTx(tx, id, at, by)
		return err
	})
}

func (r *ProjectsRepo) setProjectArchivedInTx(tx *gorm.DB, id string, at *time.Time, by int64) (time.Time, error) {
	var row projectRow
	if err := r.locking(tx).Where("id = ?", id).Take(&row).Error; err != nil {
		return time.Time{}, err
	}
	payload := map[string]any{}
	if err := jsonUnmarshal(row.Payload, &payload); err != nil {
		return time.Time{}, err
	}
	if at != nil {
		payload["archivedAt"] = at.UTC()
		payload["archivedBy"] = by
	} else {
		delete(payload, "archivedAt")
		delete(payload, "archivedBy")
	}
	now := time.Now().UTC()
	err := tx.Model(&projectRow{}).Where("id = ?", id).Updates(map[string]any{
		"payload": mustJSON(payload), "updated_at": timePtr(now),
	}).Error
	return now, err
}

// PutProject preserves members when omitted. Replacing an existing roster
// requires the MembersVersion returned by Project or Projects.
func (r *ProjectsRepo) PutProject(v domain.Project) error {
	return r.writeProject(v, nil)
}

// PutProjectForRepositoryActor rechecks ownership and the default repository
// under the same project lock used by a repository move or deletion.
func (r *ProjectsRepo) PutProjectForRepositoryActor(v domain.Project, actor repositorystore.Actor) error {
	return r.writeProject(v, &actor)
}

func (r *ProjectsRepo) writeProject(v domain.Project, actor *repositorystore.Actor) error {
	return r.DB.Transaction(func(tx *gorm.DB) error {
		var current projectRow
		err := r.locking(tx).Where("id = ?", v.ID).Take(&current).Error
		if err != nil && err != gorm.ErrRecordNotFound {
			return err
		}
		now := time.Now().UTC()
		v.CreatedAt, v.UpdatedAt = now, now
		if err == nil {
			var ownerID int64
			if current.OwnerUserID != nil {
				ownerID = *current.OwnerUserID
			}
			if v.Members != nil {
				members, err := r.projectMembersInTx(r.locking(tx), v.ID)
				if err != nil {
					return err
				}
				if v.MembersVersion != projectstore.MembersVersion(ownerID, members) {
					return apperr.New(apperr.Conflict, "项目成员已变化，请刷新项目后重试")
				}
			}
			if v.OwnerID == 0 {
				v.OwnerID = ownerID
			}
			if current.Created != nil {
				v.CreatedAt = *current.Created
			}
		}
		if actor != nil {
			if current.ID != "" {
				if err := validateRepositoryProjectActor(current, *actor); err != nil {
					return err
				}
			}
			if v.DefaultRepositoryID != "" {
				var repository repositoryRow
				err := r.locking(tx).Select("project_id").Where("id = ?", v.DefaultRepositoryID).Take(&repository).Error
				if errors.Is(err, gorm.ErrRecordNotFound) || err == nil && repository.ProjectID != v.ID {
					return apperr.New(apperr.Invalid, "default repository must belong to project")
				}
				if err != nil {
					return err
				}
			}
		}
		// Separate RSI settings endpoints own SOPDetection and EvolutionBudget;
		// saving general project settings must never clear them.
		v.SOPDetection = nil
		v.EvolutionBudget = nil
		if current.ID != "" {
			var stored domain.Project
			if err := jsonUnmarshal(current.Payload, &stored); err != nil {
				return err
			}
			v.SOPDetection = stored.SOPDetection
			v.EvolutionBudget = stored.EvolutionBudget
		}
		payload := v
		payload.Members, payload.MembersVersion = nil, ""
		payload.GitToken, payload.CodeBuddyAPIKey = "", ""
		var owner any
		if v.OwnerID > 0 {
			owner = v.OwnerID
		}
		// Only SetProjectBusinessDomain owns the assignment, even for stale project payloads.
		v.BusinessDomainID = current.BusinessDomainID
		payload.BusinessDomainID = current.BusinessDomainID
		if err := upsert(tx, "projects", map[string]any{
			"id": v.ID, "business_domain_id": v.BusinessDomainID, "project_key": v.Key, "name": v.Name, "owner_user_id": owner,
			"payload": mustJSON(payload), "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
		}); err != nil {
			return err
		}
		if current.ID == "" || v.Members != nil {
			if err := tx.Where("project_id = ?", v.ID).Delete(&projectMemberRow{}).Error; err != nil {
				return err
			}
		}
		for _, member := range v.Members {
			if member.UserID <= 0 {
				continue
			}
			role := strings.TrimSpace(member.Role)
			if role == "" {
				role = "member"
			}
			if err := tx.Clauses(clause.OnConflict{UpdateAll: true}).Create(&projectMemberRow{
				ProjectID: v.ID, UserID: member.UserID, Role: role, Created: timePtr(time.Now().UTC()),
			}).Error; err != nil {
				return err
			}
		}
		if v.OwnerID > 0 {
			// Backfill issue responsibility for issues that have no assignee.
			var issueRows []issueRow
			if err := tx.Where("project_id = ? AND assignee_user_id IS NULL", v.ID).Find(&issueRows).Error; err != nil {
				return err
			}
			for _, row := range issueRows {
				var issue domain.Issue
				if jsonUnmarshal(row.Payload, &issue) != nil {
					continue
				}
				issue.AssigneeUserID = v.OwnerID
				if err := tx.Model(&issueRow{}).Where("id = ?", row.ID).Updates(map[string]any{
					"assignee_user_id": v.OwnerID, "payload": mustJSON(issue),
				}).Error; err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (r *ProjectsRepo) grantDesktopProjectMember(tx *gorm.DB, id string, ownerID, serviceID int64) error {
	project, err := r.projectWithMembersInTx(tx, id)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return ErrRunnerProjectDenied
	}
	if err != nil {
		return err
	}
	if project.OwnerID != ownerID || project.ArchivedAt != nil {
		return ErrRunnerProjectDenied
	}
	if project.HasWritableMember(serviceID) {
		return nil
	}
	return tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "project_id"}, {Name: "user_id"}},
		DoUpdates: clause.AssignmentColumns([]string{"role"}),
	}).
		Create(&projectMemberRow{ProjectID: id, UserID: serviceID, Role: "member", Created: timePtr(time.Now().UTC())}).Error
}
