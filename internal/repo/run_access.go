// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"strconv"
	"strings"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"gorm.io/gorm"
)

var _ runstore.AccessReader = (*RunsRepo)(nil)

type runAccessRow struct {
	ID                string
	Kind              string
	DirectProjectID   string
	IssueProjectID    string
	ResponsibleUserID string
}

func (row runAccessRow) access() runstore.Access {
	direct := strings.TrimSpace(row.DirectProjectID)
	personal := row.Kind == domain.RunKindWorkspace && direct == ""
	projectID := direct
	if projectID == "" && !personal {
		projectID = strings.TrimSpace(row.IssueProjectID)
	}
	owner, err := strconv.ParseInt(row.ResponsibleUserID, 10, 64)
	if err != nil {
		owner = 0
	}
	return runstore.Access{ID: row.ID, ProjectID: projectID, ResponsibleUserID: owner, PersonalWorkspace: personal}
}

// runAccessQuery reads scope and the legacy issue fallback in one snapshot.
// Run payloads, input, snapshots, nodes, and credentials stay in the database.
func (r *RunsRepo) runAccessQuery() *gorm.DB {
	return r.runAccessQueryFor(r.DB)
}

func (r *RunsRepo) runAccessQueryFor(db *gorm.DB) *gorm.DB {
	direct := r.sqlColumnJSONText("r.execution_context", "projectId")
	owner := r.sqlColumnJSONText("r.execution_context", "responsibleUserId")
	issue := r.sqlColumnJSONText("r.execution_context", "issueId")
	legacyProject := r.sqlColumnJSONText("i.payload", "projectId")
	return db.Table("runs AS r").
		Select("r.id, COALESCE(r.kind, '') AS kind, " +
			"COALESCE(NULLIF(" + direct + ", 'null'), '') AS direct_project_id, " +
			"COALESCE(NULLIF(i.project_id, ''), NULLIF(" + legacyProject + ", 'null'), '') AS issue_project_id, " +
			"COALESCE(NULLIF(CAST(" + owner + " AS " + r.accessTextType() + "), 'null'), '') AS responsible_user_id").
		Joins("LEFT JOIN issues AS i ON i.id = NULLIF(" + issue + ", 'null')")
}

func (r *RunsRepo) accessTextType() string {
	if r.isMySQL() {
		return "CHAR"
	}
	return "TEXT"
}

func (r *RunsRepo) RunAccess(id string) (runstore.Access, bool, error) {
	var row runAccessRow
	err := r.runAccessQuery().Where("r.id = ?", id).Scan(&row).Error
	if err != nil || row.ID == "" {
		return runstore.Access{}, false, err
	}
	return row.access(), true, nil
}

func (r *RunsRepo) RunProjectIDs(ids []string) (map[string]string, error) {
	access, err := r.RunAccesses(ids)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, len(access))
	for id, run := range access {
		out[id] = run.ProjectID
	}
	return out, nil
}

func (r *RunsRepo) RunAccesses(ids []string) (map[string]runstore.Access, error) {
	out := make(map[string]runstore.Access, len(ids))
	for start := 0; start < len(ids); start += 500 {
		var rows []runAccessRow
		if err := r.runAccessQuery().Where("r.id IN ?", ids[start:min(start+500, len(ids))]).Scan(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			out[row.ID] = row.access()
		}
	}
	return out, nil
}
