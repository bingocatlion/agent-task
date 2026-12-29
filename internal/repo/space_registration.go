package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectstore"
	"agentflow/internal/spacestore"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var _ spacestore.Store = (*SpacesRepo)(nil)

func spaceRegistrationError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return spacestore.ErrNotFound
	}
	return err
}

func (r *SpacesRepo) SpaceRooms(ctx context.Context, projectID string) ([]domain.ChatRoom, error) {
	var rows []chatRoomRow
	if err := r.DB.WithContext(ctx).Where("project_id = ?", projectID).Order("updated_at desc").Order("id").Find(&rows).Error; err != nil {
		return nil, err
	}
	rooms := make([]domain.ChatRoom, 0, len(rows))
	for _, row := range rows {
		// SQL collations may match a different spelling of a project ID.
		if row.ProjectID != projectID {
			continue
		}
		room, err := decodeCollaborationRoom(row)
		if err != nil {
			return nil, err
		}
		rooms = append(rooms, room)
	}
	return rooms, nil
}

func (r *SpacesRepo) SpaceForRoom(ctx context.Context, room domain.ChatRoom) (domain.RequirementSpace, error) {
	return spaceForRoom(r.DB.WithContext(ctx), room)
}

func spaceForRoom(db *gorm.DB, room domain.ChatRoom) (domain.RequirementSpace, error) {
	var row requirementSpaceRow
	err := db.Where("id = ?", room.ID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.RequirementSpace{ID: room.ID, ProjectID: room.ProjectID, CreatedBy: room.CreatedBy,
			CreatedAt: room.CreatedAt, UpdatedAt: room.UpdatedAt}, nil
	}
	if err != nil {
		return domain.RequirementSpace{}, err
	}
	space, err := decodeRegistration(row)
	if err != nil {
		return domain.RequirementSpace{}, err
	}
	if space.ID != room.ID || space.ProjectID != room.ProjectID {
		return domain.RequirementSpace{}, fmt.Errorf("space %q disagrees with its room scope", room.ID)
	}
	return space, nil
}

func decodeRegistration(row requirementSpaceRow) (domain.RequirementSpace, error) {
	var item domain.RequirementSpace
	if err := json.Unmarshal(row.Payload, &item); err != nil {
		return domain.RequirementSpace{}, fmt.Errorf("decode space %q: %w", row.ID, err)
	}
	if item.ID != row.ID || item.ProjectID != row.ProjectID || item.IssueID != row.IssueID {
		return domain.RequirementSpace{}, fmt.Errorf("space %q has inconsistent scope", row.ID)
	}
	return item, nil
}

func registeredIssue(db *gorm.DB, projectID, id string) (domain.Issue, error) {
	var row issueRow
	err := db.Where("id = ? AND project_id = ?", id, projectID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && row.ProjectID != projectID) {
		return domain.Issue{}, spacestore.ErrIssue
	}
	if err != nil {
		return domain.Issue{}, err
	}
	issue, err := row.toIssue()
	if err != nil {
		return domain.Issue{}, err
	}
	if issue.ID != row.ID || issue.ProjectID != projectID {
		return domain.Issue{}, fmt.Errorf("requirement %q has inconsistent project scope", id)
	}
	return issue, nil
}

func roomLinkedToIssue(db *gorm.DB, projectID, issueID string) (domain.ChatRoom, domain.RequirementSpace, error) {
	var rows []requirementSpaceRow
	if err := db.Where("project_id = ? AND issue_id = ?", projectID, issueID).Order("created_at").Order("id").Find(&rows).Error; err != nil {
		return domain.ChatRoom{}, domain.RequirementSpace{}, err
	}
	for _, row := range rows {
		if row.ProjectID != projectID || row.IssueID != issueID {
			continue
		}
		space, err := decodeRegistration(row)
		if err != nil {
			return domain.ChatRoom{}, domain.RequirementSpace{}, err
		}
		room, err := projectCollaborationRoom(db, space.ID, projectID)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			continue
		}
		return room, space, err
	}
	return domain.ChatRoom{}, domain.RequirementSpace{}, nil
}

func (r *SpacesRepo) RegisterSpace(ctx context.Context, reg spacestore.Registration) (spacestore.RegisteredSpace, error) {
	db := r.DB.WithContext(ctx)
	room := reg.Room
	if _, err := r.registrationProject(db, room.ProjectID); err != nil {
		return spacestore.RegisteredSpace{}, err
	}
	if reg.IssueID != "" {
		if _, err := registeredIssue(db, room.ProjectID, reg.IssueID); err != nil {
			return spacestore.RegisteredSpace{}, err
		}
	}
	var space domain.RequirementSpace
	var members []domain.SpaceMember
	created := false
	err := db.Transaction(func(tx *gorm.DB) error {
		// Project roster mutations hold the same project lock. The linked Issue
		// lock also serializes registration with changes to the Issue itself.
		locked := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Session(&gorm.Session{})
		project, err := r.registrationProject(locked, room.ProjectID)
		if err != nil {
			return err
		}
		var issue domain.Issue
		if reg.IssueID != "" {
			issue, err = registeredIssue(locked, room.ProjectID, reg.IssueID)
			if err != nil {
				return err
			}
			var existing domain.ChatRoom
			existing, space, err = roomLinkedToIssue(tx, room.ProjectID, issue.ID)
			if err != nil {
				return err
			}
			if existing.ID != "" {
				room = existing
				return nil
			}
		}
		for _, member := range reg.Members {
			if err := validateSpaceMember(tx, project, member.UserID); err != nil {
				return err
			}
		}

		now := time.Now().UTC()
		room.CreatedAt, room.UpdatedAt = now, now
		if err := tx.Create(&chatRoomRow{ID: room.ID, ProjectID: room.ProjectID, Name: room.Name, CreatedBy: room.CreatedBy,
			Payload: mustJSON(room), Created: timePtr(now), Updated: timePtr(now)}).Error; err != nil {
			return err
		}
		space = domain.RequirementSpace{ID: room.ID, ProjectID: room.ProjectID, IssueID: issue.ID, Summary: reg.Summary,
			CreatedBy: room.CreatedBy, CreatedAt: now, UpdatedAt: now}
		if err := tx.Create(&requirementSpaceRow{ID: space.ID, ProjectID: space.ProjectID, IssueID: space.IssueID,
			Payload: mustJSON(space), Created: timePtr(now), Updated: timePtr(now)}).Error; err != nil {
			return err
		}
		if reg.Creator != nil {
			if err := storeSpaceMember(tx, room.ID, *reg.Creator, now); err != nil {
				return err
			}
		}
		for _, member := range reg.Members {
			if member.UserID != room.CreatedBy {
				if err := storeSpaceMember(tx, room.ID, member, now); err != nil {
					return err
				}
			}
		}
		if reg.Milestone != nil && issue.ID != "" {
			note := *reg.Milestone
			note.IssueID, note.IssueTitle, note.IssueNumber = issue.ID, issue.Title, issue.Number
			note.Body = fmt.Sprintf("为需求 #%d「%s」开了这个会话", issue.Number, issue.Title)
			if err := insertSpaceNote(tx, room.ID, note, now); err != nil {
				return err
			}
		}
		members, err = readSpaceMembers(tx, room.ID)
		if err != nil {
			return err
		}
		created = true
		return nil
	})
	if err != nil {
		return spacestore.RegisteredSpace{}, err
	}
	return spacestore.RegisteredSpace{Room: room, Space: space, Members: members, Created: created}, nil
}

func (r *SpacesRepo) registrationProject(db *gorm.DB, projectID string) (domain.Project, error) {
	project, err := r.projects.projectWithMembersInTx(db, projectID)
	if errors.Is(err, gorm.ErrRecordNotFound) || (err == nil && project.ID != projectID) {
		return domain.Project{}, spacestore.ErrProject
	}
	return project, err
}

func validateSpaceMember(db *gorm.DB, project domain.Project, userID int64) error {
	eligible := userID > 0 && project.OwnerID == userID
	for _, member := range project.Members {
		if userID > 0 && member.UserID == userID {
			eligible = true
			break
		}
	}
	if !eligible {
		return spacestore.ErrMember
	}
	var user userRow
	err := db.Select("id").Where("id = ?", userID).Take(&user).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return spacestore.ErrMember
	}
	return err
}

func (r *SpacesRepo) ChangeSpace(ctx context.Context, projectID, roomID string, change spacestore.Change) (domain.ChatRoom, domain.RequirementSpace, error) {
	var room domain.ChatRoom
	var space domain.RequirementSpace
	err := writeCollaborationRoom(r.DB.WithContext(ctx), roomID, projectID, func(tx *gorm.DB, current domain.ChatRoom) error {
		room = current
		var err error
		space, err = spaceForRoom(tx, room)
		if err != nil {
			return err
		}
		if change.ExpectedIssueID != nil && space.IssueID != *change.ExpectedIssueID {
			return spacestore.ErrIssueChanged
		}
		if change.IssueID != "" && (!change.LinkIfEmpty || space.IssueID == "") {
			issue, err := registeredIssue(tx.Clauses(clause.Locking{Strength: "UPDATE"}), projectID, change.IssueID)
			if err != nil {
				return err
			}
			linked, _, err := roomLinkedToIssue(tx, projectID, issue.ID)
			if err != nil {
				return err
			}
			if linked.ID == "" || linked.ID == room.ID {
				space.IssueID = issue.ID
			} else if !change.LinkIfEmpty {
				return spacestore.ErrIssueChanged
			}
		}
		if change.Title != nil {
			room.Name = *change.Title
		}
		if change.Summary != nil {
			space.Summary = *change.Summary
		}
		if change.Pinned != nil {
			space.Pinned = *change.Pinned
		}
		if len(change.LaneInputs) != 0 {
			if space.LaneInputs == nil {
				space.LaneInputs = make(map[string][]domain.ArtifactRef, len(change.LaneInputs))
			}
			for runID, inputs := range change.LaneInputs {
				space.LaneInputs[runID] = inputs
			}
		}
		now := time.Now().UTC()
		if err := saveSpaceMetadata(tx, &room, &space, now); err != nil {
			return err
		}
		if change.Milestone != nil {
			return insertSpaceNote(tx, room.ID, *change.Milestone, now)
		}
		return nil
	})
	if err != nil {
		return domain.ChatRoom{}, domain.RequirementSpace{}, spaceRegistrationError(err)
	}
	return room, space, nil
}

func saveSpaceMetadata(tx *gorm.DB, room *domain.ChatRoom, space *domain.RequirementSpace, now time.Time) error {
	space.UpdatedAt, room.UpdatedAt = now, now
	if err := upsert(tx, "requirement_spaces", map[string]any{"id": space.ID, "project_id": space.ProjectID,
		"issue_id": space.IssueID, "payload": mustJSON(space), "created_at": timePtr(space.CreatedAt), "updated_at": timePtr(now)}); err != nil {
		return err
	}
	return tx.Model(&chatRoomRow{}).Where("id = ?", room.ID).
		Updates(map[string]any{"name": room.Name, "payload": mustJSON(room), "updated_at": timePtr(now)}).Error
}

func (r *SpacesRepo) CreateSpaceRequirement(ctx context.Context, projectID, roomID string, input spacestore.RequirementCreation) (domain.ChatRoom, domain.RequirementSpace, error) {
	var room domain.ChatRoom
	var space domain.RequirementSpace
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Project first, then room, matching the registration lock order.
		project, err := r.registrationProject(r.locking(tx), projectID)
		if err != nil {
			return err
		}
		if project.ArchivedAt != nil {
			return projectstore.ErrProjectArchived
		}
		if !input.Unrestricted && (project.OwnerID > 0 || len(project.Members) > 0) && !project.HasWritableMember(input.ActorID) {
			return spacestore.ErrWriteAccess
		}
		room, err = projectCollaborationRoom(r.locking(tx), roomID, projectID)
		if err != nil {
			return err
		}
		space, err = spaceForRoom(tx, room)
		if err != nil {
			return err
		}
		if space.IssueID != input.ExpectedIssueID {
			return spacestore.ErrIssueChanged
		}
		if space.IssueID != "" {
			_, err := registeredIssue(r.locking(tx), projectID, space.IssueID)
			if err == nil {
				return spacestore.ErrIssueChanged
			}
			if !errors.Is(err, spacestore.ErrIssue) {
				return err
			}
		}

		now := time.Now().UTC()
		issue := domain.Issue{ID: input.ID, ProjectID: projectID, Title: input.Title, Description: input.Description,
			Status: "todo", Priority: input.Priority, Kind: "issue", Source: "local", AssigneeUserID: input.ActorID}
		if issue.AssigneeUserID <= 0 {
			issue.AssigneeUserID = project.OwnerID
		}
		issue.AppendOperation(domain.IssueOperation{Actor: input.ActorName, ActorUserID: input.ActorID,
			Action: "create", Detail: "从会话「" + room.Name + "」建需求"})
		issue, err = issuestore.PrepareIssueForSave(issue, domain.Issue{}, false, false, now)
		if err != nil {
			return err
		}
		issue.Number, err = nextIssueNumber(tx, projectID)
		if err != nil {
			return err
		}
		issuestore.BindDefaultWorkflow(&issue, project.WorkflowID, projectIssueWorkflowIDIn(tx, projectID))
		if err := tx.Table("issues").Create(issueValues(issue)).Error; err != nil {
			return err
		}
		space.IssueID = issue.ID
		if err := saveSpaceMetadata(tx, &room, &space, now); err != nil {
			return err
		}
		note := domain.ChatMessage{ID: input.MilestoneID, UserID: input.ActorID, Author: input.ActorName,
			Kind: domain.ChatKindMilestone, IssueID: issue.ID, IssueTitle: issue.Title, IssueNumber: issue.Number,
			Body: fmt.Sprintf("建了需求 #%d「%s」", issue.Number, issue.Title)}
		return insertSpaceNote(tx, room.ID, note, now)
	}, r.admissionTxOptions()...)
	if err != nil {
		return domain.ChatRoom{}, domain.RequirementSpace{}, spaceRegistrationError(err)
	}
	return room, space, nil
}

func (r *SpacesRepo) ListSpaceMembers(ctx context.Context, roomID string) ([]domain.SpaceMember, error) {
	return readSpaceMembers(r.DB.WithContext(ctx), roomID)
}

func readSpaceMembers(db *gorm.DB, roomID string) ([]domain.SpaceMember, error) {
	var rows []spaceMemberRow
	if err := db.Where("space_id = ?", roomID).Order("created_at").Order("user_id").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.SpaceMember, 0, len(rows))
	for _, row := range rows {
		var item domain.SpaceMember
		if err := json.Unmarshal(row.Payload, &item); err != nil {
			return nil, fmt.Errorf("decode space member %d: %w", row.UserID, err)
		}
		if item.SpaceID != roomID || item.UserID != row.UserID {
			return nil, fmt.Errorf("space member %d has inconsistent scope", row.UserID)
		}
		out = append(out, item)
	}
	return out, nil
}

func storeSpaceMember(db *gorm.DB, roomID string, member domain.SpaceMember, now time.Time) error {
	member.SpaceID, member.AddedAt = roomID, now
	return upsert(db, "space_members", map[string]any{"space_id": roomID, "user_id": member.UserID,
		"payload": mustJSON(member), "created_at": timePtr(now)})
}

func (r *SpacesRepo) SetSpaceMember(ctx context.Context, projectID string, member domain.SpaceMember, invite *domain.ChatMessage) error {
	err := writeCollaborationRoom(r.DB.WithContext(ctx), member.SpaceID, projectID, func(tx *gorm.DB, room domain.ChatRoom) error {
		project, err := r.registrationProject(tx, projectID)
		if err != nil {
			return err
		}
		if err := validateSpaceMember(tx, project, member.UserID); err != nil {
			return err
		}
		var row spaceMemberRow
		err = tx.Where("space_id = ? AND user_id = ?", room.ID, member.UserID).Take(&row).Error
		isNew := errors.Is(err, gorm.ErrRecordNotFound)
		if err != nil && !isNew {
			return err
		}
		now := time.Now().UTC()
		if err := storeSpaceMember(tx, room.ID, member, now); err != nil {
			return err
		}
		if isNew && invite != nil {
			if err := insertSpaceNote(tx, room.ID, *invite, now); err != nil {
				return err
			}
			return touchCollaborationRoom(tx, room, now)
		}
		return nil
	})
	return spaceRegistrationError(err)
}

func (r *SpacesRepo) RemoveSpaceMember(ctx context.Context, projectID, roomID string, userID int64) error {
	err := writeCollaborationRoom(r.DB.WithContext(ctx), roomID, projectID, func(tx *gorm.DB, room domain.ChatRoom) error {
		return tx.Where("space_id = ? AND user_id = ?", room.ID, userID).Delete(&spaceMemberRow{}).Error
	})
	return spaceRegistrationError(err)
}

func insertSpaceNote(db *gorm.DB, roomID string, note domain.ChatMessage, now time.Time) error {
	note.RoomID, note.CreatedAt = roomID, now
	return createSpaceTimelineMessage(db, note)
}

func (r *SpacesRepo) SpaceAttachmentMessage(ctx context.Context, roomID, attachmentID string) (domain.ChatMessage, error) {
	if roomID == "" || attachmentID == "" || strings.ContainsAny(attachmentID, "%_\\\"") {
		return domain.ChatMessage{}, spacestore.ErrNotFound
	}
	// MySQL (unlike PostgreSQL) uses CHAR for a non-truncating text cast.
	cast := "TEXT"
	if r.DB.Dialector.Name() == "mysql" {
		cast = "CHAR"
	}
	rows, err := r.DB.WithContext(ctx).Model(&chatMessageRow{}).
		Where("room_id = ? AND CAST(payload AS "+cast+") LIKE ?", roomID, `%"`+attachmentID+`"%`).
		Order("created_at").Order("id").Rows()
	if err != nil {
		return domain.ChatMessage{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var row chatMessageRow
		if err := r.DB.ScanRows(rows, &row); err != nil {
			return domain.ChatMessage{}, err
		}
		msg, err := decodeSpaceTimelineMessage(row)
		if err != nil {
			return domain.ChatMessage{}, err
		}
		if msg.RoomID == roomID {
			for _, attachment := range msg.Attachments {
				if attachment.ID == attachmentID {
					return msg, nil
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		return domain.ChatMessage{}, err
	}
	return domain.ChatMessage{}, spacestore.ErrNotFound
}
