package repo

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/spacestore"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// RoomsRepo stores project group chats and their messages.
type RoomsRepo struct {
	*deps
}

var _ spacestore.RoomRecords = (*RoomsRepo)(nil)

// CollaborationRecords uses the project adapter's database for every room
// surface, including the commands that lock that project's roster.
func (r *ProjectsRepo) CollaborationRecords() (*RoomsRepo, *SpacesRepo) {
	return &RoomsRepo{deps: r.deps}, &SpacesRepo{deps: r.deps, projects: r}
}

func (r *RoomsRepo) Rooms(projectID string) []domain.ChatRoom {
	projectID = strings.TrimSpace(projectID)
	q := r.DB.Table("chat_rooms").Order("updated_at desc")
	if projectID != "" {
		q = q.Where("project_id = ?", projectID)
	}
	var rows []chatRoomRow
	if err := q.Find(&rows).Error; err != nil {
		return []domain.ChatRoom{}
	}
	out := make([]domain.ChatRoom, 0, len(rows))
	for _, row := range rows {
		var item domain.ChatRoom
		if json.Unmarshal(row.Payload, &item) != nil {
			continue
		}
		if item.ID == "" {
			item.ID = row.ID
		}
		if item.ProjectID == "" {
			item.ProjectID = row.ProjectID
		}
		if item.Name == "" {
			item.Name = row.Name
		}
		out = append(out, item)
	}
	return out
}

func (r *RoomsRepo) Room(id string) (domain.ChatRoom, bool) {
	item, ok := payloadOne[domain.ChatRoom](r.DB, "chat_rooms", strings.TrimSpace(id))
	return item, ok
}

// collaborationRoom keeps the indexed and serialized room scope in sync
// when a command owns the room row.
func collaborationRoom(db *gorm.DB, id string) (domain.ChatRoom, error) {
	var row chatRoomRow
	if err := db.Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.ChatRoom{}, err
	}
	return decodeCollaborationRoom(row)
}

func decodeCollaborationRoom(row chatRoomRow) (domain.ChatRoom, error) {
	var room domain.ChatRoom
	if err := json.Unmarshal(row.Payload, &room); err != nil {
		return domain.ChatRoom{}, fmt.Errorf("decode collaboration room %q: %w", row.ID, err)
	}
	if room.ID == "" {
		room.ID = row.ID
	}
	if room.ProjectID == "" {
		room.ProjectID = row.ProjectID
	}
	if room.Name == "" {
		room.Name = row.Name
	}
	if room.ID != row.ID || room.ProjectID != row.ProjectID {
		return domain.ChatRoom{}, fmt.Errorf("collaboration room %q has inconsistent scope", row.ID)
	}
	return room, nil
}

// writeCollaborationRoom rejects a wrong project before opening a write
// transaction, then rechecks that scope on the locked room. The audited
// SQLite writer begins IMMEDIATE before its first read. MySQL and PostgreSQL
// acquire a row lock before the command reads its dependent state.
func writeCollaborationRoom(db *gorm.DB, roomID, projectID string, write func(*gorm.DB, domain.ChatRoom) error) error {
	if _, err := projectCollaborationRoom(db, roomID, projectID); err != nil {
		return err
	}
	return db.Transaction(func(tx *gorm.DB) error {
		room, err := projectCollaborationRoom(tx.Clauses(clause.Locking{Strength: "UPDATE"}), roomID, projectID)
		if err != nil {
			return err
		}
		return write(tx, room)
	})
}

func projectCollaborationRoom(db *gorm.DB, roomID, projectID string) (domain.ChatRoom, error) {
	room, err := collaborationRoom(db.Where("project_id = ?", projectID), roomID)
	if err == nil && room.ProjectID != projectID {
		return domain.ChatRoom{}, gorm.ErrRecordNotFound
	}
	return room, err
}

func touchCollaborationRoom(db *gorm.DB, room domain.ChatRoom, now time.Time) error {
	room.UpdatedAt = now
	return db.Model(&chatRoomRow{}).Where("id = ?", room.ID).
		Updates(map[string]any{"payload": mustJSON(room), "updated_at": timePtr(now)}).Error
}

func (r *RoomsRepo) PutRoom(v domain.ChatRoom) error {
	now := time.Now().UTC()
	if old, ok := r.Room(v.ID); ok {
		v.CreatedAt = old.CreatedAt
		if v.CreatedBy == 0 {
			v.CreatedBy = old.CreatedBy
		}
		if v.ProjectID == "" {
			v.ProjectID = old.ProjectID
		}
	} else if v.CreatedAt.IsZero() {
		v.CreatedAt = now
	}
	v.UpdatedAt = now
	return upsert(r.DB, "chat_rooms", map[string]any{
		"id": v.ID, "project_id": v.ProjectID, "name": v.Name, "created_by": v.CreatedBy,
		"payload": mustJSON(v), "created_at": timePtr(v.CreatedAt), "updated_at": timePtr(v.UpdatedAt),
	})
}

func (r *RoomsRepo) Messages(roomID string, limit int) []domain.ChatMessage {
	roomID = strings.TrimSpace(roomID)
	if roomID == "" {
		return []domain.ChatMessage{}
	}
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	var rows []chatMessageRow
	// Newest page first, then flip so the thread reads top-down.
	if err := r.DB.Table("chat_messages").Where("room_id = ?", roomID).Order("created_at desc").Order("id desc").Limit(limit).Find(&rows).Error; err != nil {
		return []domain.ChatMessage{}
	}
	return decodeChatMessagesReversed(rows)
}

// DispatchMessage finds the dispatch card in roomID that started runID, even
// when it has scrolled out of the latest Messages page.
func (r *RoomsRepo) DispatchMessage(roomID, runID string) (domain.ChatMessage, bool) {
	roomID, runID = strings.TrimSpace(roomID), strings.TrimSpace(runID)
	if roomID == "" || runID == "" {
		return domain.ChatMessage{}, false
	}
	var rows []chatMessageRow
	if err := r.DB.Table("chat_messages").Where("room_id = ? AND kind = ?", roomID, domain.ChatKindDispatch).Order("created_at desc").Find(&rows).Error; err != nil {
		return domain.ChatMessage{}, false
	}
	for _, row := range rows {
		if item, ok := decodeChatMessage(row); ok && item.RunID == runID {
			return item, true
		}
	}
	return domain.ChatMessage{}, false
}

// MessageWithAttachment finds the room message that carries an attachment.
func (r *RoomsRepo) MessageWithAttachment(roomID, attachmentID string) (domain.ChatMessage, bool) {
	if r == nil || r.DB == nil || roomID == "" || attachmentID == "" || strings.ContainsAny(attachmentID, "%_\\") {
		return domain.ChatMessage{}, false
	}
	var rows []chatMessageRow
	if err := r.DB.Table("chat_messages").Where("room_id = ? AND CAST(payload AS CHAR) LIKE ?", roomID, "%"+attachmentID+"%").Limit(20).Find(&rows).Error; err != nil {
		return domain.ChatMessage{}, false
	}
	for _, row := range rows {
		var item domain.ChatMessage
		if json.Unmarshal(row.Payload, &item) != nil {
			continue
		}
		for _, a := range item.Attachments {
			if a.ID == attachmentID {
				return item, true
			}
		}
	}
	return domain.ChatMessage{}, false
}

// RoomAttachmentsInUse reports which attachment ids a room message still
// carries; the AI reply to a room message reuses the poster's attachments.
func (r *RoomsRepo) RoomAttachmentsInUse(ids []string) (map[string]bool, error) {
	return payloadMentions(r.DB, "chat_messages", ids)
}

type RoomSignal = spacestore.RoomSignal

// RoomSignals counts unresolved approvals and unfinished dispatched runs per
// room.
func (r *RoomsRepo) RoomSignals(roomIDs []string) map[string]RoomSignal {
	out := map[string]RoomSignal{}
	if len(roomIDs) == 0 {
		return out
	}
	var rows []chatMessageRow
	if err := r.DB.Table("chat_messages").Where("room_id IN ? AND kind IN ?", roomIDs, []string{domain.ChatKindApproval, domain.ChatKindDispatch}).Find(&rows).Error; err != nil {
		return out
	}
	for _, row := range rows {
		var item domain.ChatMessage
		if json.Unmarshal(row.Payload, &item) != nil {
			continue
		}
		sig := out[row.RoomID]
		if item.Kind == domain.ChatKindDispatch {
			sig.Lanes++
		}
		switch {
		case item.Kind == domain.ChatKindApproval && !item.Resolved:
			sig.PendingApprovals++
		case item.Kind == domain.ChatKindDispatch && item.RunID != "" && item.RunFinal == "":
			sig.LiveRuns++
		}
		out[row.RoomID] = sig
	}
	return out
}

// Message returns one message of roomID.
func (r *RoomsRepo) Message(roomID, id string) (domain.ChatMessage, bool) {
	var row chatMessageRow
	if err := r.DB.Table("chat_messages").Where("id = ? AND room_id = ?", strings.TrimSpace(id), strings.TrimSpace(roomID)).Take(&row).Error; err != nil {
		return domain.ChatMessage{}, false
	}
	return decodeChatMessage(row)
}

// decodeChatMessage unmarshals a stored message, backfilling ID and RoomID
// from the row when the payload omits them.
func decodeChatMessage(row chatMessageRow) (domain.ChatMessage, bool) {
	var item domain.ChatMessage
	if json.Unmarshal(row.Payload, &item) != nil {
		return domain.ChatMessage{}, false
	}
	if item.ID == "" {
		item.ID = row.ID
	}
	if item.RoomID == "" {
		item.RoomID = row.RoomID
	}
	return item, true
}

// decodeChatMessagesReversed decodes a newest-first page into oldest-first
// order, skipping rows whose payload does not decode.
func decodeChatMessagesReversed(rows []chatMessageRow) []domain.ChatMessage {
	out := make([]domain.ChatMessage, 0, len(rows))
	for i := len(rows) - 1; i >= 0; i-- {
		if item, ok := decodeChatMessage(rows[i]); ok {
			out = append(out, item)
		}
	}
	return out
}

func (r *RoomsRepo) PutMessage(v domain.ChatMessage) error {
	return putChatMessage(r.DB, v)
}

func putChatMessage(db *gorm.DB, v domain.ChatMessage) error {
	if v.CreatedAt.IsZero() {
		v.CreatedAt = time.Now().UTC()
	}
	return upsert(db, "chat_messages", map[string]any{
		"id": v.ID, "room_id": v.RoomID, "user_id": v.UserID, "kind": v.Kind, "issue_id": v.IssueID,
		"thread_id": v.ThreadID, "payload": mustJSON(v), "created_at": timePtr(v.CreatedAt),
	})
}
