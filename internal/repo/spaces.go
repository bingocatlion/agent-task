package repo

import (
	"encoding/json"
	"strings"
	"time"

	"agentflow/internal/domain"
)

// SpacesRepo stores conversation state layered on chat rooms: the linked
// requirement, members, versioned artifacts and threads.
type SpacesRepo struct {
	*deps
}

func (r *SpacesRepo) Space(id string) (domain.RequirementSpace, bool) {
	return payloadOne[domain.RequirementSpace](r.DB, "requirement_spaces", strings.TrimSpace(id))
}

func (r *SpacesRepo) PutSpace(v domain.RequirementSpace) error {
	now := time.Now().UTC()
	if old, ok := r.Space(v.ID); ok {
		v.CreatedAt = old.CreatedAt
	} else if v.CreatedAt.IsZero() {
		v.CreatedAt = now
	}
	v.UpdatedAt = now
	return upsert(r.DB, "requirement_spaces", map[string]any{
		"id": v.ID, "project_id": v.ProjectID, "issue_id": v.IssueID,
		"payload": mustJSON(v), "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	})
}

// SpaceByIssue finds the conversation that carries issueID.
func (r *SpacesRepo) SpaceByIssue(issueID string) (domain.RequirementSpace, bool) {
	var row requirementSpaceRow
	if issueID = strings.TrimSpace(issueID); issueID == "" {
		return domain.RequirementSpace{}, false
	}
	if err := r.DB.Table("requirement_spaces").Where("issue_id = ?", issueID).Order("created_at").Take(&row).Error; err != nil {
		return domain.RequirementSpace{}, false
	}
	var item domain.RequirementSpace
	if json.Unmarshal(row.Payload, &item) != nil {
		return domain.RequirementSpace{}, false
	}
	return item, true
}

func (r *SpacesRepo) SpaceMembers(spaceID string) []domain.SpaceMember {
	var rows []spaceMemberRow
	if err := r.DB.Table("space_members").Where("space_id = ?", strings.TrimSpace(spaceID)).Order("created_at").Find(&rows).Error; err != nil {
		return []domain.SpaceMember{}
	}
	out := make([]domain.SpaceMember, 0, len(rows))
	for _, row := range rows {
		var item domain.SpaceMember
		if json.Unmarshal(row.Payload, &item) == nil {
			out = append(out, item)
		}
	}
	return out
}

func (r *SpacesRepo) PutSpaceMember(v domain.SpaceMember) error {
	if v.AddedAt.IsZero() {
		v.AddedAt = time.Now().UTC()
	}
	return upsert(r.DB, "space_members", map[string]any{
		"space_id": v.SpaceID, "user_id": v.UserID, "payload": mustJSON(v), "created_at": timePtr(v.AddedAt),
	})
}

func (r *SpacesRepo) DeleteSpaceMember(spaceID string, userID int64) error {
	return r.DB.Exec("DELETE FROM space_members WHERE space_id = ? AND user_id = ?", spaceID, userID).Error
}

func (r *SpacesRepo) SpaceThreads(spaceID string) []domain.SpaceThread {
	var rows []spaceThreadRow
	if err := r.DB.Table("space_threads").Where("space_id = ?", strings.TrimSpace(spaceID)).Order("created_at").Find(&rows).Error; err != nil {
		return []domain.SpaceThread{}
	}
	out := make([]domain.SpaceThread, 0, len(rows))
	for _, row := range rows {
		var item domain.SpaceThread
		if json.Unmarshal(row.Payload, &item) == nil {
			out = append(out, item)
		}
	}
	return out
}

func (r *SpacesRepo) SpaceThread(spaceID, id string) (domain.SpaceThread, bool) {
	item, ok := payloadOne[domain.SpaceThread](r.DB, "space_threads", strings.TrimSpace(id))
	if !ok || item.SpaceID != strings.TrimSpace(spaceID) {
		return domain.SpaceThread{}, false
	}
	return item, true
}

// SpaceRunThread returns the thread attached to one dispatched run.
func (r *SpacesRepo) SpaceRunThread(spaceID, runID string) (domain.SpaceThread, bool) {
	var row spaceThreadRow
	if err := r.DB.Table("space_threads").Where("space_id = ? AND run_id = ?", spaceID, runID).Take(&row).Error; err != nil {
		return domain.SpaceThread{}, false
	}
	var item domain.SpaceThread
	if json.Unmarshal(row.Payload, &item) != nil {
		return domain.SpaceThread{}, false
	}
	return item, true
}

func (r *SpacesRepo) PutSpaceThread(v domain.SpaceThread) error {
	if v.CreatedAt.IsZero() {
		v.CreatedAt = time.Now().UTC()
	}
	return upsert(r.DB, "space_threads", map[string]any{
		"id": v.ID, "space_id": v.SpaceID, "run_id": v.RunID, "payload": mustJSON(v), "created_at": timePtr(v.CreatedAt),
	})
}
