// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoRuntimeArchive_CheckpointCoverage(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*taskDocument, []checkpointDocument) []checkpointDocument
	}{
		{name: "complete history"},
		{"history gap", func(_ *taskDocument, history []checkpointDocument) []checkpointDocument { return history[1:] }},
		{"missing history", func(_ *taskDocument, _ []checkpointDocument) []checkpointDocument { return nil }},
		{"orphan history", func(task *taskDocument, history []checkpointDocument) []checkpointDocument {
			task.Value.Checkpoint = nil
			return history
		}},
		{"mismatching head", func(task *taskDocument, history []checkpointDocument) []checkpointDocument {
			task.Value.Checkpoint.Snapshot.NextStep = "Different latest snapshot"
			return history
		}},
		{"unknown author", func(_ *taskDocument, history []checkpointDocument) []checkpointDocument {
			history[1].Author = "unknown"
			return history
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			// given
			tenant, rows := runtimeArchiveFixture()
			task := rows[taskCollection][0].(taskDocument)
			at := time.Unix(1700000000, 0).UTC()
			first := checkpointDocument{ID: checkpointID{Task: task.ID, Version: 1}, Author: "builder",
				Snapshot: storage.TaskSnapshot{NextStep: "First snapshot"}, SavedAt: at}
			last := checkpointDocument{ID: checkpointID{Task: task.ID, Version: 2}, Author: "builder",
				Snapshot: storage.TaskSnapshot{NextStep: "Latest snapshot"}, SavedAt: at.Add(time.Second)}
			task.Value.Checkpoint = &storage.TaskCheckpoint{Version: 2, Author: last.Author, Snapshot: last.Snapshot, SavedAt: last.SavedAt}
			history := []checkpointDocument{last, first}
			if test.edit != nil {
				history = test.edit(&task, history)
			}
			rows[taskCollection][0] = task
			for _, checkpoint := range history {
				rows[checkpointCollection] = append(rows[checkpointCollection], checkpoint)
			}
			data := encodeRuntimeArchive(t, rows)

			// when
			archive, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(data), int64(len(data)), tenant)

			// then
			if test.edit != nil {
				if err == nil || !strings.Contains(err.Error(), "checkpoint") || archive.Tenant != "" {
					t.Fatalf("invalid checkpoint history survived preflight: %q %v", archive.Tenant, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			image := archive.CutoverProjection(at, nil)
			if len(image.History.Checkpoints) != 2 || image.History.Checkpoints[0].Checkpoint.Version != 1 ||
				image.History.Checkpoints[1].Checkpoint.Snapshot.NextStep != last.Snapshot.NextStep || image.Unmapped[checkpointCollection] != 0 {
				t.Fatalf("checkpoint projection lost history or ordering: %v", image.History.Checkpoints)
			}
		})
	}
}
