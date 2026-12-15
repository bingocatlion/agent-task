// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"agentflow/internal/issuestore"

	"gorm.io/gorm"
)

var _ issuestore.ProjectReader = (*IssuesRepo)(nil)

func (r *IssuesRepo) IssueProjectID(id string) (string, error) {
	projects, err := r.IssueProjectIDs([]string{id})
	for _, projectID := range projects {
		return projectID, nil
	}
	return "", err
}

func (r *IssuesRepo) IssueProjectIDs(ids []string) (map[string]string, error) {
	return r.issueProjectIDs(r.DB, ids)
}

func (r *IssuesRepo) issueProjectIDs(db *gorm.DB, ids []string) (map[string]string, error) {
	legacyProject := r.sqlPayloadJSONText("projectId")
	projects := make(map[string]string, len(ids))
	for start := 0; start < len(ids); start += 500 {
		var rows []struct {
			ID        string
			ProjectID string
		}
		if err := db.Table("issues").
			Select("id, COALESCE(NULLIF(project_id, ''), NULLIF("+legacyProject+", 'null'), '') AS project_id").
			Where("id IN ?", ids[start:min(start+500, len(ids))]).Scan(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			projects[row.ID] = row.ProjectID
		}
	}
	return projects, nil
}

// projectIssueDispatchReservations counts queued Tasks whose Issue owns the
// project and whose Run has not yet been linked.
func (r *IssuesRepo) projectIssueDispatchReservations(tx *gorm.DB, projectID string) (int64, error) {
	legacyProject := r.sqlColumnJSONText("i.payload", "projectId")
	var count int64
	err := tx.Table("issues AS i").Joins("JOIN tasks AS t ON t.issue_id = i.id").
		Where("t.status = ? AND COALESCE(t.run_id, '') = ''", "queued").
		Where("i.project_id = ? OR ((i.project_id IS NULL OR i.project_id = '') AND "+legacyProject+" = ?)", projectID, projectID).
		Count(&count).Error
	return count, err
}
