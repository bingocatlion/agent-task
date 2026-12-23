package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"agentflow/internal/domain"
	"agentflow/internal/spacetimelinestore"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var _ spacetimelinestore.Store = (*SpacesRepo)(nil)

func (r *SpacesRepo) TimelineRoom(ctx context.Context, roomID string) (domain.ChatRoom, error) {
	room, err := collaborationRoom(r.DB.WithContext(ctx), strings.TrimSpace(roomID))
	return room, timelineReadError(err)
}

func timelineReadError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return spacetimelinestore.ErrNotFound
	}
	return err
}

func (r *SpacesRepo) SpaceThreadSummaries(ctx context.Context, roomID string) ([]spacetimelinestore.ThreadSummary, error) {
	var rows []struct {
		ID, SpaceID, RunID string
		Payload            []byte
		MessageCount       int
	}
	err := r.DB.WithContext(ctx).Table("space_threads AS t").
		Select(`t.id, t.space_id, t.run_id, t.payload,
			(SELECT COUNT(*) FROM chat_messages AS m WHERE m.room_id = t.space_id AND m.thread_id = t.id) AS message_count`).
		Where("t.space_id = ?", roomID).Order("t.created_at").Order("t.id").Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	out := make([]spacetimelinestore.ThreadSummary, 0, len(rows))
	for _, row := range rows {
		thread, err := decodeSpaceThread(spaceThreadRow{ID: row.ID, SpaceID: row.SpaceID, RunID: row.RunID, Payload: row.Payload})
		if err != nil {
			return nil, err
		}
		out = append(out, spacetimelinestore.ThreadSummary{SpaceThread: thread, Count: row.MessageCount})
	}
	return out, nil
}

func decodeSpaceThread(row spaceThreadRow) (domain.SpaceThread, error) {
	var thread domain.SpaceThread
	if err := json.Unmarshal(row.Payload, &thread); err != nil {
		return domain.SpaceThread{}, fmt.Errorf("decode room thread %q: %w", row.ID, err)
	}
	if thread.ID != row.ID || thread.SpaceID != row.SpaceID || thread.RunID != row.RunID {
		return domain.SpaceThread{}, fmt.Errorf("room thread %q has inconsistent scope", row.ID)
	}
	return thread, nil
}

func readSpaceThread(db *gorm.DB, roomID, id string) (domain.SpaceThread, error) {
	var row spaceThreadRow
	if err := db.Where("id = ? AND space_id = ?", id, roomID).Take(&row).Error; err != nil {
		return domain.SpaceThread{}, timelineReadError(err)
	}
	return decodeSpaceThread(row)
}

func (r *SpacesRepo) EnsureSpaceThread(ctx context.Context, projectID string, proposed domain.SpaceThread) (domain.SpaceThread, error) {
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Lock the room before resolving either anchor. There is no unique
		// constraint on run_id or the legacy message anchor in payload.
		room, err := collaborationRoom(tx.Clauses(clause.Locking{Strength: "UPDATE"}), proposed.SpaceID)
		if err != nil {
			return timelineReadError(err)
		}
		if room.ProjectID != projectID {
			return spacetimelinestore.ErrNotFound
		}
		proposed.Title = strings.TrimSpace(proposed.Title)
		if proposed.MessageID != "" {
			existing, title, err := resolveMessageThread(tx, room.ID, proposed.MessageID)
			if err != nil {
				return err
			}
			if existing.ID != "" {
				proposed = existing
				return nil
			}
			if proposed.Title == "" {
				proposed.Title = title
			}
		}
		if proposed.RunID != "" {
			existing, title, err := resolveRunThread(tx, room.ID, proposed.RunID)
			if err != nil {
				return err
			}
			if existing.ID != "" {
				proposed = existing
				return nil
			}
			if proposed.Title == "" {
				proposed.Title = title
			}
			proposed.MessageID = ""
		}
		if proposed.Title == "" || utf8.RuneCountInString(proposed.Title) > 80 {
			return spacetimelinestore.ErrInvalidTitle
		}
		proposed.CreatedAt = time.Now().UTC()
		return tx.Create(&spaceThreadRow{ID: proposed.ID, SpaceID: room.ID, RunID: proposed.RunID,
			Payload: mustJSON(proposed), Created: timePtr(proposed.CreatedAt)}).Error
	})
	if err != nil {
		return domain.SpaceThread{}, err
	}
	return proposed, nil
}

func resolveMessageThread(db *gorm.DB, roomID, originID string) (domain.SpaceThread, string, error) {
	var row chatMessageRow
	err := db.Where("id = ? AND room_id = ?", originID, roomID).Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.SpaceThread{}, "", spacetimelinestore.ErrInvalidOrigin
	}
	if err != nil {
		return domain.SpaceThread{}, "", err
	}
	origin, err := decodeSpaceTimelineMessage(row)
	if err != nil {
		return domain.SpaceThread{}, "", err
	}
	if origin.ThreadID != "" {
		return domain.SpaceThread{}, "", spacetimelinestore.ErrInvalidOrigin
	}
	// Message anchors predate an indexed column. Scan only this room and
	// retain the original oldest-first reuse behavior.
	var rows []spaceThreadRow
	if err := db.Where("space_id = ?", roomID).Order("created_at").Order("id").Find(&rows).Error; err != nil {
		return domain.SpaceThread{}, "", err
	}
	for _, row := range rows {
		thread, err := decodeSpaceThread(row)
		if err != nil {
			return domain.SpaceThread{}, "", err
		}
		if thread.MessageID == origin.ID {
			return thread, "", nil
		}
	}
	title := strings.Join(strings.Fields(origin.Body), " ")
	if runes := []rune(title); len(runes) > 40 {
		title = string(runes[:40]) + "…"
	}
	return domain.SpaceThread{}, title, nil
}

func resolveRunThread(db *gorm.DB, roomID, runID string) (domain.SpaceThread, string, error) {
	var row spaceThreadRow
	err := db.Where("space_id = ? AND run_id = ?", roomID, runID).Order("created_at").Order("id").Take(&row).Error
	if err == nil {
		thread, err := decodeSpaceThread(row)
		return thread, "", err
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return domain.SpaceThread{}, "", err
	}
	dispatches, err := readSpaceDispatches(db, roomID)
	if err != nil {
		return domain.SpaceThread{}, "", err
	}
	for i := len(dispatches) - 1; i >= 0; i-- {
		msg := dispatches[i]
		if msg.RunID != runID {
			continue
		}
		title := msg.WorkflowName
		if strings.TrimSpace(title) == "" {
			title = msg.WorkflowID
		}
		return domain.SpaceThread{}, title, nil
	}
	return domain.SpaceThread{}, "", spacetimelinestore.ErrInvalidRun
}

func (r *SpacesRepo) SpaceDispatches(ctx context.Context, roomID string) ([]domain.ChatMessage, error) {
	return readSpaceDispatches(r.DB.WithContext(ctx), roomID)
}

func readSpaceDispatches(db *gorm.DB, roomID string) ([]domain.ChatMessage, error) {
	var rows []chatMessageRow
	if err := db.Where("room_id = ? AND kind = ?", roomID, domain.ChatKindDispatch).Order("created_at").Order("id").Find(&rows).Error; err != nil {
		return nil, err
	}
	return decodeSpaceTimeline(rows)
}

func (r *SpacesRepo) SpaceTimeline(ctx context.Context, roomID, threadID string, limit int) ([]domain.ChatMessage, error) {
	db := r.DB.WithContext(ctx)
	query := db.Where("room_id = ?", roomID)
	if threadID == "" {
		query = query.Where("(thread_id = '' OR thread_id IS NULL)")
	} else {
		if _, err := readSpaceThread(db, roomID, threadID); err != nil {
			return nil, err
		}
		query = query.Where("thread_id = ?", threadID)
	}
	if limit <= 0 || limit > 200 {
		limit = 200
	}
	var rows []chatMessageRow
	if err := query.Order("created_at desc").Order("id desc").Limit(limit).Find(&rows).Error; err != nil {
		return nil, err
	}
	// The SQL limit selects the newest page. Render it oldest-first.
	slices.Reverse(rows)
	return decodeSpaceTimeline(rows)
}

func decodeSpaceTimeline(rows []chatMessageRow) ([]domain.ChatMessage, error) {
	out := make([]domain.ChatMessage, 0, len(rows))
	for _, row := range rows {
		msg, err := decodeSpaceTimelineMessage(row)
		if err != nil {
			return nil, err
		}
		out = append(out, msg)
	}
	return out, nil
}

func decodeSpaceTimelineMessage(row chatMessageRow) (domain.ChatMessage, error) {
	msg, ok := decodeChatMessage(row)
	if !ok {
		return domain.ChatMessage{}, fmt.Errorf("decode timeline message %q", row.ID)
	}
	if msg.ID != row.ID || msg.RoomID != row.RoomID || msg.ThreadID != row.ThreadID {
		return domain.ChatMessage{}, fmt.Errorf("timeline message %q has inconsistent scope", row.ID)
	}
	return msg, nil
}

func (r *SpacesRepo) PostSpaceMessage(ctx context.Context, projectID string, msg domain.ChatMessage) (domain.ChatMessage, error) {
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		room, err := collaborationRoom(tx.Clauses(clause.Locking{Strength: "UPDATE"}), msg.RoomID)
		if err != nil {
			return timelineReadError(err)
		}
		if room.ProjectID != projectID {
			return spacetimelinestore.ErrNotFound
		}
		if msg.ThreadID != "" {
			if _, err := readSpaceThread(tx, room.ID, msg.ThreadID); err != nil {
				return err
			}
		}
		now := time.Now().UTC()
		if msg.CreatedAt.IsZero() {
			msg.CreatedAt = now
		}
		if err := touchCollaborationRoom(tx, room, now); err != nil {
			return err
		}
		return tx.Create(&chatMessageRow{ID: msg.ID, RoomID: room.ID, UserID: msg.UserID, Kind: msg.Kind,
			IssueID: msg.IssueID, ThreadID: msg.ThreadID, Payload: mustJSON(msg), Created: timePtr(msg.CreatedAt)}).Error
	})
	if err != nil {
		return domain.ChatMessage{}, err
	}
	return msg, nil
}
