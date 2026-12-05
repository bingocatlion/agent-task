// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// The BSON date remains queryable by MongoDB. The optional remainder retains
// provenance from stores that have finer granularity than BSON dates.
func timelineRemainder(at time.Time) int {
	return at.Nanosecond() % int(time.Millisecond)
}

func restoreTimelineTime(at time.Time, remainder int) (time.Time, error) {
	if remainder < 0 || remainder >= int(time.Millisecond) || (at.IsZero() && remainder != 0) {
		return time.Time{}, errors.New("MongoDB timeline contains an invalid submillisecond timestamp")
	}
	return at.UTC().Add(time.Duration(remainder)), nil
}

func restoreOptionalTimelineTime(at *time.Time, remainder int) (*time.Time, error) {
	if at == nil {
		if remainder != 0 {
			return nil, errors.New("MongoDB timestamp metadata has no corresponding date")
		}
		return nil, nil
	}
	value, err := restoreTimelineTime(*at, remainder)
	if err != nil {
		return nil, err
	}
	return &value, nil
}

// Earlier MongoDB archives can contain precise receipts for millisecond records.
func receiptTimeAtStoredPrecision(stored, received time.Time) time.Time {
	if timelineRemainder(stored) == 0 {
		received = received.Truncate(time.Millisecond)
	}
	return received.UTC()
}

type eventBSONFields eventDocument

type eventBSON struct {
	Event     eventBSONFields `bson:",inline"`
	Remainder int             `bson:"at_submillis,omitempty"`
}

func (doc eventDocument) MarshalBSON() ([]byte, error) {
	return bson.Marshal(eventBSON{Event: eventBSONFields(doc), Remainder: timelineRemainder(doc.Value.At)})
}

func (doc *eventDocument) UnmarshalBSON(raw []byte) error {
	var stored eventBSON
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	at, err := restoreTimelineTime(stored.Event.Value.At, stored.Remainder)
	if err != nil {
		return err
	}
	stored.Event.Value.At = at
	*doc = eventDocument(stored.Event)
	return nil
}

const checkpointRemainderField = "saved_at_submillis"

type checkpointBSONFields checkpointDocument

type checkpointBSON struct {
	Checkpoint checkpointBSONFields `bson:",inline"`
	Remainder  int                  `bson:"saved_at_submillis,omitempty"`
}

func (doc checkpointDocument) MarshalBSON() ([]byte, error) {
	return bson.Marshal(checkpointBSON{Checkpoint: checkpointBSONFields(doc), Remainder: timelineRemainder(doc.SavedAt)})
}

func (doc *checkpointDocument) UnmarshalBSON(raw []byte) error {
	var stored checkpointBSON
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	at, err := restoreTimelineTime(stored.Checkpoint.SavedAt, stored.Remainder)
	if err != nil {
		return err
	}
	stored.Checkpoint.SavedAt = at
	*doc = checkpointDocument(stored.Checkpoint)
	return nil
}

const taskHistoryTimeField = "history_time"

type taskNoteTime struct {
	ID        int64 `bson:"id"`
	Remainder int   `bson:"submillis"`
}

type taskHistoryTime struct {
	Notes      []taskNoteTime `bson:"notes,omitempty"`
	Checkpoint int            `bson:"checkpoint,omitempty"`
}

type taskBSONFields taskDocument

type taskBSON struct {
	Task    taskBSONFields   `bson:",inline"`
	History *taskHistoryTime `bson:"history_time,omitempty"`
}

func (doc taskDocument) MarshalBSON() ([]byte, error) {
	return bson.Marshal(taskBSON{Task: taskBSONFields(doc), History: taskHistoryRemainders(doc.Value)})
}

func (doc *taskDocument) UnmarshalBSON(raw []byte) error {
	var stored taskBSON
	if err := bson.Unmarshal(raw, &stored); err != nil {
		return err
	}
	if stored.History != nil {
		if err := restoreTaskHistoryTimes(&stored.Task.Value, *stored.History); err != nil {
			return err
		}
	}
	*doc = taskDocument(stored.Task)
	return nil
}

func taskHistoryRemainders(task storage.RuntimeTask) *taskHistoryTime {
	var history taskHistoryTime
	for _, note := range task.Notes {
		if remainder := timelineRemainder(note.Created); remainder != 0 {
			history.Notes = append(history.Notes, taskNoteTime{ID: note.ID, Remainder: remainder})
		}
	}
	if task.Checkpoint != nil {
		history.Checkpoint = timelineRemainder(task.Checkpoint.SavedAt)
	}
	if len(history.Notes) == 0 && history.Checkpoint == 0 {
		return nil
	}
	return &history
}

func restoreTaskHistoryTimes(task *storage.RuntimeTask, history taskHistoryTime) error {
	next := 0
	for i, note := range task.Notes {
		if next >= len(history.Notes) || history.Notes[next].ID != note.ID {
			continue
		}
		at, err := restoreTimelineTime(note.Created, history.Notes[next].Remainder)
		if err != nil {
			return err
		}
		task.Notes[i].Created = at
		next++
	}
	if next != len(history.Notes) {
		return errors.New("MongoDB task timeline has unmatched timestamp metadata")
	}
	if history.Checkpoint == 0 {
		return nil
	}
	if task.Checkpoint == nil {
		return errors.New("MongoDB task timestamp metadata has no corresponding checkpoint")
	}
	at, err := restoreTimelineTime(task.Checkpoint.SavedAt, history.Checkpoint)
	if err != nil {
		return err
	}
	task.Checkpoint.SavedAt = at
	return nil
}
