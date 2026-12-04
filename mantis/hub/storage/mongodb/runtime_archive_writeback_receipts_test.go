// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestMongoRuntimeArchive_ProjectsHistoricalWritebackReceipts(t *testing.T) {
	for _, test := range []struct {
		name       string
		editRecord func(*storage.TaskWritebackRecord)
		editRow    func(*taskResultReceipt)
	}{
		{name: "valid historical source"},
		{name: "wrong plan key", editRow: func(r *taskResultReceipt) { r.ID.Kind = "writeback:unknown" }},
		{name: "ordinary principal", editRow: func(r *taskResultReceipt) { r.ID.Principal = "builder" }},
		{name: "wrong fingerprint", editRow: func(r *taskResultReceipt) { r.Fingerprint = strings.Repeat("e", 64) }},
		{name: "mismatching file digest", editRecord: func(r *storage.TaskWritebackRecord) { r.Receipt.FileSHA256 = strings.Repeat("e", 64) }},
		{name: "future submission", editRecord: func(r *storage.TaskWritebackRecord) { r.Report.Tasks[0].Revision++ }},
		{name: "different source path", editRecord: func(r *storage.TaskWritebackRecord) { r.Report.Path = "elsewhere/tasks.md" }},
		{name: "foreign fingerprint mode", editRecord: func(r *storage.TaskWritebackRecord) { r.SQLiteFingerprint = true }},
	} {
		t.Run(test.name, func(t *testing.T) {
			// given
			tenant, rows := runtimeArchiveFixture()
			task := rows[taskCollection][1].(taskDocument)
			task.Value.Status, task.Value.Revision, task.Value.SyncStatus = "done", 1, "synced"
			task.Submission = &taskSubmission{Agent: "builder", CredentialDigest: strings.Repeat("a", 64), Revision: 1}
			rows[taskCollection][1] = task
			at := time.Unix(1700000010, 0).UTC()
			file := strings.Repeat("b", 64)
			source := &storage.TaskPlanSource{RepositoryID: "repo", Remote: "example.test/mantis/app",
				SourceSHA256: strings.Repeat("e", 64), Path: "openspec/changes/delivery/tasks.md"}
			record := storage.TaskWritebackRecord{Report: storage.TaskWritebackReport{
				TaskWritebackAccess: storage.TaskWritebackAccess{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: "build"}, Change: "delivery"},
				ConfirmationID:      "proof", Outcome: "confirmed", FileSHA256: file, RepositoryID: source.RepositoryID, Path: source.Path,
				Tasks: []storage.ApprovedTask{{TaskID: task.ID.Task, SpecKey: task.Value.Key, Revision: 1, Fingerprint: task.Fingerprint, Source: source}},
			}, Receipt: storage.TaskWritebackReceipt{Acknowledged: 1, Outcome: "confirmed", FileSHA256: file, RecordedAt: at}}
			if test.editRecord != nil {
				test.editRecord(&record)
			}
			report, err := json.Marshal(record.Report)
			if err != nil {
				t.Fatal(err)
			}
			body, err := json.Marshal(record)
			if err != nil {
				t.Fatal(err)
			}
			prior := taskResultReceipt{ID: writebackReceiptID(writebackPlanID(record.Report.TaskWritebackAccess), "proof"),
				Count: 1, Fingerprint: digestCredential(string(report)), Body: body}
			if test.editRow != nil {
				test.editRow(&prior)
			}
			rows[receiptCollection] = append(rows[receiptCollection], prior)
			raw := encodeRuntimeArchive(t, rows)

			// when
			archive, _, _, err := ProjectCatalogRuntime(t.Context(), bytes.NewReader(raw), int64(len(raw)), tenant)

			// then
			if test.editRecord != nil || test.editRow != nil {
				if err == nil || !strings.Contains(err.Error(), "writeback receipt") {
					t.Fatalf("invalid writeback receipt survived projection: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			image := archive.CutoverProjection(at, nil)
			if len(image.Execution.Writebacks) != 1 || image.Execution.Writebacks[0].Fingerprint != prior.Fingerprint ||
				*image.Execution.Writebacks[0].Record.Report.Tasks[0].Source != *source {
				t.Fatal("archive changed the historical checklist confirmation")
			}
		})
	}
}
