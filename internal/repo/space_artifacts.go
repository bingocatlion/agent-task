package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/spaceartifactstore"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var _ spaceartifactstore.Store = (*SpacesRepo)(nil)

func (r *SpacesRepo) ArtifactRoom(ctx context.Context, roomID string) (domain.ChatRoom, error) {
	return artifactRoom(r.DB.WithContext(ctx), strings.TrimSpace(roomID))
}

func artifactRoom(db *gorm.DB, id string) (domain.ChatRoom, error) {
	var row chatRoomRow
	if err := db.Where("id = ?", id).Take(&row).Error; err != nil {
		return domain.ChatRoom{}, spaceArtifactReadError(err)
	}
	var room domain.ChatRoom
	if err := json.Unmarshal(row.Payload, &room); err != nil {
		return domain.ChatRoom{}, fmt.Errorf("decode artifact room %q: %w", id, err)
	}
	if room.ID != row.ID || room.ProjectID != row.ProjectID {
		return domain.ChatRoom{}, fmt.Errorf("artifact room %q has inconsistent scope", id)
	}
	return room, nil
}

func (r *SpacesRepo) SpaceArtifacts(ctx context.Context, spaceID string) ([]domain.SpaceArtifact, error) {
	spaceID = strings.TrimSpace(spaceID)
	var rows []spaceArtifactRow
	if err := r.DB.WithContext(ctx).Where("space_id = ?", spaceID).Order("created_at").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.SpaceArtifact, 0, len(rows))
	for _, row := range rows {
		item, err := decodeSpaceArtifact(row.Payload, spaceID, row.ID)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func (r *SpacesRepo) SpaceArtifact(ctx context.Context, spaceID, id string) (domain.SpaceArtifact, error) {
	spaceID, id = strings.TrimSpace(spaceID), strings.TrimSpace(id)
	var row spaceArtifactRow
	if err := r.DB.WithContext(ctx).Where("id = ? AND space_id = ?", id, spaceID).Take(&row).Error; err != nil {
		return domain.SpaceArtifact{}, spaceArtifactReadError(err)
	}
	return decodeSpaceArtifact(row.Payload, spaceID, row.ID)
}

func (r *SpacesRepo) SpaceArtifactRevisions(ctx context.Context, spaceID, id string) ([]domain.SpaceArtifact, error) {
	var rows []spaceArtifactRevisionRow
	if err := r.DB.WithContext(ctx).Where("artifact_id = ? AND space_id = ?", id, spaceID).Order("version desc").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]domain.SpaceArtifact, 0, len(rows))
	for _, row := range rows {
		item, err := decodeSpaceArtifact(row.Payload, spaceID, row.ArtifactID)
		if err != nil {
			return nil, err
		}
		item.Body = ""
		out = append(out, item)
	}
	return out, nil
}

func (r *SpacesRepo) SpaceArtifactRevision(ctx context.Context, spaceID, id string, version int) (domain.SpaceArtifact, error) {
	var row spaceArtifactRevisionRow
	if err := r.DB.WithContext(ctx).Where("artifact_id = ? AND space_id = ? AND version = ?", id, spaceID, version).Take(&row).Error; err != nil {
		return domain.SpaceArtifact{}, spaceArtifactReadError(err)
	}
	return decodeSpaceArtifact(row.Payload, spaceID, row.ArtifactID)
}

func decodeSpaceArtifact(payload []byte, spaceID, id string) (domain.SpaceArtifact, error) {
	var item domain.SpaceArtifact
	if err := json.Unmarshal(payload, &item); err != nil {
		return domain.SpaceArtifact{}, fmt.Errorf("decode artifact %q: %w", id, err)
	}
	if item.ID != id || item.SpaceID != spaceID {
		return domain.SpaceArtifact{}, fmt.Errorf("artifact %q has inconsistent scope", id)
	}
	return item, nil
}

func spaceArtifactReadError(err error) error {
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return spaceartifactstore.ErrNotFound
	}
	return err
}

func (r *SpacesRepo) WriteSpaceArtifact(ctx context.Context, projectID string, item domain.SpaceArtifact, baseVersion int, announcement *domain.ChatMessage) (domain.SpaceArtifact, error) {
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		room, err := artifactRoom(tx.Clauses(clause.Locking{Strength: "UPDATE"}), item.SpaceID)
		if err != nil {
			return err
		}
		if room.ProjectID != projectID {
			return spaceartifactstore.ErrNotFound
		}

		now := time.Now().UTC()
		var row spaceArtifactRow
		err = tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("id = ?", item.ID).Take(&row).Error
		creating := errors.Is(err, gorm.ErrRecordNotFound)
		switch {
		case creating:
			if baseVersion != 0 {
				return spaceartifactstore.ErrConflict
			}
			item.Version, item.CreatedAt = 1, now
		case err != nil:
			return err
		default:
			if row.SpaceID != item.SpaceID {
				return spaceartifactstore.ErrNotFound
			}
			old, err := decodeSpaceArtifact(row.Payload, row.SpaceID, row.ID)
			if err != nil {
				return err
			}
			if baseVersion == 0 || baseVersion != old.Version {
				return spaceartifactstore.ErrConflict
			}
			item.Version, item.CreatedAt = old.Version+1, old.CreatedAt
		}
		item.UpdatedAt = now
		if err := writeSpaceArtifactVersion(tx, item, creating); err != nil {
			return err
		}
		if announcement == nil {
			return nil
		}

		msg := *announcement
		msg.RoomID, msg.ArtifactID, msg.ArtifactVersion = room.ID, item.ID, item.Version
		msg.CreatedAt = now
		if err := putChatMessage(tx, msg); err != nil {
			return err
		}
		room.UpdatedAt = now
		return tx.Model(&chatRoomRow{}).Where("id = ?", room.ID).
			Updates(map[string]any{"payload": mustJSON(room), "updated_at": timePtr(now)}).Error
	})
	if err != nil {
		return domain.SpaceArtifact{}, err
	}
	return item, nil
}

func writeSpaceArtifactVersion(tx *gorm.DB, item domain.SpaceArtifact, creating bool) error {
	row := spaceArtifactRow{ID: item.ID, SpaceID: item.SpaceID, Kind: item.Kind, Version: item.Version,
		Payload: mustJSON(item), Created: timePtr(item.CreatedAt), Updated: timePtr(item.UpdatedAt)}
	if creating {
		if err := tx.Create(&row).Error; err != nil {
			if errors.Is(err, gorm.ErrDuplicatedKey) {
				return spaceartifactstore.ErrConflict
			}
			return err
		}
	} else if err := tx.Model(&spaceArtifactRow{}).Where("id = ? AND space_id = ?", row.ID, row.SpaceID).Updates(map[string]any{
		"kind": row.Kind, "version": row.Version, "payload": row.Payload, "updated_at": row.Updated,
	}).Error; err != nil {
		return err
	}
	return tx.Create(&spaceArtifactRevisionRow{ArtifactID: item.ID, Version: item.Version, SpaceID: item.SpaceID,
		Payload: row.Payload, Created: row.Updated}).Error
}

// DeleteSpaceArtifact removes the scoped artifact and its history together.
func (r *SpacesRepo) DeleteSpaceArtifact(ctx context.Context, spaceID, id string) error {
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Where("id = ? AND space_id = ?", id, spaceID).Delete(&spaceArtifactRow{})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return spaceartifactstore.ErrNotFound
		}
		return tx.Where("artifact_id = ? AND space_id = ?", id, spaceID).Delete(&spaceArtifactRevisionRow{}).Error
	})
}
