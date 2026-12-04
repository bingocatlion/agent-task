// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestMongoRuntimeArchive_RequiresConsistentReviewState(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*taskDocument, *taskDocument, *writebackIntent)
		want   string
	}{
		{name: "valid archive"},
		{"preference for another agent", func(task, _ *taskDocument, _ *writebackIntent) {
			task.Preference.Agent = "owner"
		}, "rework preference"},
		{"orphan preference", func(task, _ *taskDocument, _ *writebackIntent) {
			task.Submission, task.Value.Revision = nil, 0
		}, "rework preference"},
		{"wrong checklist revision", func(_, _ *taskDocument, intent *writebackIntent) { intent.Revision++ }, "writeback"},
		{"wrong checklist change", func(_, _ *taskDocument, intent *writebackIntent) { intent.ID.Change = "other" }, "writeback"},
		{"already synced checklist", func(_, task *taskDocument, _ *writebackIntent) { task.Value.SyncStatus = "synced" }, "writeback"},
	} {
		t.Run(test.name, func(t *testing.T) {
			// given
			tenant, rows := runtimeArchiveFixture()
			at := time.Unix(1700000010, 0).UTC()
			rejected := rows[taskCollection][0].(taskDocument)
			rejected.Value.Status = "todo"
			rejected.Preference = &taskPreference{Agent: rejected.Submission.Agent, Until: at.Add(time.Minute)}
			approved := rows[taskCollection][1].(taskDocument)
			approved.Value.Status, approved.Value.Revision = "done", 1
			approved.Submission = &taskSubmission{Agent: rejected.Submission.Agent, CredentialDigest: rejected.Submission.CredentialDigest, Revision: 1}
			intent := writebackIntent{ID: writebackID{Scope: approved.ID.Scope, Change: approved.Value.Change, Task: approved.ID.Task},
				SpecKey: approved.Value.Key, Revision: approved.Value.Revision}
			if test.mutate != nil {
				test.mutate(&rejected, &approved, &intent)
			}
			rows[taskCollection][0], rows[taskCollection][1] = rejected, approved
			rows[writebackCollection] = []any{intent}
			raw := encodeRuntimeArchive(t, rows)

			// when
			archive, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(raw), int64(len(raw)), tenant)

			// then
			if test.want != "" {
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("invalid review state survived projection: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			image := archive.CutoverProjection(at, nil)
			if len(image.Preferences) != 1 || len(image.Execution.PendingWritebacks) != 1 ||
				image.Preferences[0].CredentialDigest != rejected.Submission.CredentialDigest ||
				image.Execution.PendingWritebacks[0].TaskID != approved.ID.Task ||
				image.Unmapped["tasks.preference"] != 0 || image.Unmapped[writebackCollection] != 0 {
				t.Fatal("archive did not preserve review rework and OpenSpec writeback")
			}
		})
	}
}
