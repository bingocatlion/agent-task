// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func TestMongoTimelineBSONPreservesSourcePrecision(t *testing.T) {
	at := time.Date(2026, 12, 4, 15, 30, 0, 123456000, time.UTC)
	event := eventDocument{Value: storage.RuntimeProjectEvent{At: at}}
	var restoredEvent eventDocument
	raw := roundTripTimelineBSON(t, event, &restoredEvent)
	if date := raw.Lookup("value", "at"); date.Type != bson.TypeDateTime || date.DateTime() != at.UnixMilli() {
		t.Fatalf("event no longer has a queryable BSON date: %v", date.Type)
	}
	if !restoredEvent.Value.At.Equal(at) {
		t.Errorf("event time lost precision: got %s, want %s", restoredEvent.Value.At.Format(time.RFC3339Nano), at.Format(time.RFC3339Nano))
	}
	checkpoint := checkpointDocument{SavedAt: at}
	var restoredCheckpoint checkpointDocument
	roundTripTimelineBSON(t, checkpoint, &restoredCheckpoint)
	if !restoredCheckpoint.SavedAt.Equal(at) {
		t.Errorf("checkpoint version lost precision: got %s, want %s", restoredCheckpoint.SavedAt.Format(time.RFC3339Nano), at.Format(time.RFC3339Nano))
	}
	task := taskDocument{Value: storage.RuntimeTask{
		Notes:      []storage.RuntimeNote{{ID: 1, Created: at}},
		Checkpoint: &storage.TaskCheckpoint{Version: 1, SavedAt: at},
	}}
	var restoredTask taskDocument
	roundTripTimelineBSON(t, task, &restoredTask)
	if !restoredTask.Value.Notes[0].Created.Equal(at) || !restoredTask.Value.Checkpoint.SavedAt.Equal(at) {
		t.Errorf("task history lost precision: note %s, head %s, want %s", restoredTask.Value.Notes[0].Created.Format(time.RFC3339Nano),
			restoredTask.Value.Checkpoint.SavedAt.Format(time.RFC3339Nano), at.Format(time.RFC3339Nano))
	}
}

func TestMongoTimelineBSONReadsExistingDatesAndRejectsMalformedRemainders(t *testing.T) {
	at := time.Date(2026, 12, 4, 15, 30, 0, 123000000, time.UTC)
	old := eventBSONFields{Value: storage.RuntimeProjectEvent{At: at}}
	var event eventDocument
	roundTripTimelineBSON(t, old, &event)
	if !event.Value.At.Equal(at) {
		t.Fatalf("existing BSON date changed: %s", event.Value.At)
	}
	raw, err := bson.Marshal(eventBSON{Event: old, Remainder: int(time.Millisecond)})
	if err != nil {
		t.Fatal(err)
	}
	if err := bson.Unmarshal(raw, &event); err == nil {
		t.Fatal("out-of-range submillisecond remainder was accepted")
	}
}

func roundTripTimelineBSON(t *testing.T, input, output any) bson.Raw {
	t.Helper()
	raw, err := bson.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	if err := bson.Unmarshal(raw, output); err != nil {
		t.Fatal(err)
	}
	return bson.Raw(raw)
}

func TestMongoTimelinePreservesImportedNotesWhenWritingNewCheckpoint(t *testing.T) {
	at := time.Date(2026, 12, 4, 15, 30, 0, 123456000, time.UTC)
	task := taskDocument{Value: storage.RuntimeTask{
		Notes:      []storage.RuntimeNote{{ID: 1, Created: at}},
		Checkpoint: &storage.TaskCheckpoint{Version: 2, SavedAt: at.Add(time.Second).Truncate(time.Millisecond)},
	}}
	store, commands := mockTaskStore(t, bson.D{{Key: "ok", Value: 1}, {Key: "n", Value: 1}})
	if err := store.writeLeaseTask(t.Context(), task); err != nil {
		t.Fatal(err)
	}
	update := (*commands)[0].Command.Lookup("updates").Array().Index(0).Document().Lookup("u").Document()
	set := update.Lookup("$set").Document()
	raw, err := bson.Marshal(bson.D{
		{Key: "value", Value: set.Lookup("value").Document()},
		{Key: taskHistoryTimeField, Value: set.Lookup(taskHistoryTimeField).Document()},
	})
	if err != nil {
		t.Fatal(err)
	}
	var written taskDocument
	if err := bson.Unmarshal(raw, &written); err != nil {
		t.Fatal(err)
	}
	if !written.Value.Notes[0].Created.Equal(at) || !written.Value.Checkpoint.SavedAt.Equal(task.Value.Checkpoint.SavedAt) {
		t.Fatalf("task update changed historical or current time: %+v", written.Value)
	}
}
