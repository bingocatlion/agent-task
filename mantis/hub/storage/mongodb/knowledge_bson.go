// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	knowledgeCreatedSubmillisField = "created_submillis"
	memoryDeletedSubmillisField    = "deleted_submillis"
)

type knowledgeCreationBSON[T any] struct {
	Row       T   `bson:",inline"`
	Remainder int `bson:"created_submillis,omitempty"`
}

type documentBSONFields documentRevision

func (doc documentRevision) MarshalBSON() ([]byte, error) {
	return bson.Marshal(knowledgeCreationBSON[documentBSONFields]{
		Row: documentBSONFields(doc), Remainder: timelineRemainder(doc.Meta.Created),
	})
}

func (doc *documentRevision) UnmarshalBSON(raw []byte) error {
	var stored knowledgeCreationBSON[documentBSONFields]
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	at, err := restoreTimelineTime(stored.Row.Meta.Created, stored.Remainder)
	if err != nil {
		return err
	}
	stored.Row.Meta.Created = at
	*doc = documentRevision(stored.Row)
	return nil
}

type memoryRevisionBSONFields memoryRevision

func (doc memoryRevision) MarshalBSON() ([]byte, error) {
	return bson.Marshal(knowledgeCreationBSON[memoryRevisionBSONFields]{
		Row: memoryRevisionBSONFields(doc), Remainder: timelineRemainder(doc.Created),
	})
}

func (doc *memoryRevision) UnmarshalBSON(raw []byte) error {
	var stored knowledgeCreationBSON[memoryRevisionBSONFields]
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	at, err := restoreTimelineTime(stored.Row.Created, stored.Remainder)
	if err != nil {
		return err
	}
	stored.Row.Created = at
	*doc = memoryRevision(stored.Row)
	return nil
}

type memoryFileConflictBSONFields memoryFileConflict

type memoryFileConflictBSON struct {
	Row      memoryFileConflictBSONFields `bson:",inline"`
	Created  int                          `bson:"created_submillis,omitempty"`
	Resolved int                          `bson:"resolved_submillis,omitempty"`
}

func (doc memoryFileConflict) MarshalBSON() ([]byte, error) {
	stored := memoryFileConflictBSON{
		Row: memoryFileConflictBSONFields(doc), Created: timelineRemainder(doc.Candidate.CreatedAt),
	}
	if doc.ResolvedAt != nil {
		stored.Resolved = timelineRemainder(*doc.ResolvedAt)
	}
	return bson.Marshal(stored)
}

func (doc *memoryFileConflict) UnmarshalBSON(raw []byte) error {
	var stored memoryFileConflictBSON
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	at, err := restoreTimelineTime(stored.Row.Candidate.CreatedAt, stored.Created)
	if err != nil {
		return err
	}
	stored.Row.Candidate.CreatedAt = at
	var resolved time.Time
	if stored.Row.ResolvedAt != nil {
		resolved = *stored.Row.ResolvedAt
	}
	resolved, err = restoreTimelineTime(resolved, stored.Resolved)
	if err != nil {
		return err
	}
	if stored.Row.ResolvedAt != nil {
		stored.Row.ResolvedAt = &resolved
	}
	*doc = memoryFileConflict(stored.Row)
	return nil
}

type memoryFilePinBSONFields archivedMemoryFilePin

type memoryFilePinBSON struct {
	Row       memoryFilePinBSONFields `bson:",inline"`
	Remainder int                     `bson:"pinned_submillis,omitempty"`
}

func (doc archivedMemoryFilePin) MarshalBSON() ([]byte, error) {
	return bson.Marshal(memoryFilePinBSON{Row: memoryFilePinBSONFields(doc), Remainder: timelineRemainder(doc.PinnedAt)})
}

func (doc *archivedMemoryFilePin) UnmarshalBSON(raw []byte) error {
	var stored memoryFilePinBSON
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	at, err := restoreTimelineTime(stored.Row.PinnedAt, stored.Remainder)
	if err != nil {
		return err
	}
	stored.Row.PinnedAt = at
	*doc = archivedMemoryFilePin(stored.Row)
	return nil
}

// Preserve legacy bindings for native millisecond records. An imported remainder
// is part of the authenticated envelope address whenever it is present.
func withKnowledgeCreationTime(fields []any, created time.Time) []any {
	if timelineRemainder(created) != 0 {
		return append(fields, created.UTC().Format(time.RFC3339Nano))
	}
	return fields
}
