// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile"
	"mantis.local/mantis/openspecfile/codec"
)

func TestScyllaRepositoryLinkRecoversAfterLostPublicationReply(t *testing.T) {
	db, writer, key, _ := runtimeFixture(t)
	peer := &TenantStore{db: db}
	ctx := t.Context()
	cmd := storage.RepositoryLinkCommand{Binding: storage.RuntimeRepository{ID: "repo", Project: key.Project,
		Remote: "example.test/team/service", OpenSpecRoot: "spec"}, RequestID: "link-original"}
	db.failBeforeCAS = true
	_, err := writer.ApplyRuntimeRepositoryLink(ctx, key, testOwnerBearer, cmd)
	assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	if repos, err := peer.ListRuntimeRepositories(ctx, key, testOwnerBearer, ""); err != nil || len(repos) != 0 {
		t.Fatalf("prepublication failure left a visible binding: %+v (%v)", repos, err)
	}
	db.loseCASReply = true
	committed, err := writer.ApplyRuntimeRepositoryLink(ctx, key, testOwnerBearer, cmd)
	if err != nil || committed != cmd.Binding {
		t.Fatalf("original call did not recover the committed repository: %v", err)
	}
	if linked, err := peer.ApplyRuntimeRepositoryLink(ctx, key, testOwnerBearer, cmd); err != nil || linked != committed {
		t.Fatalf("peer replay did not recover the committed repository: %v", err)
	}
	cmd.Binding.OpenSpecRoot = "elsewhere"
	_, err = peer.ApplyRuntimeRepositoryLink(ctx, key, testOwnerBearer, cmd)
	assertRuntimeFault(t, err, "CONFLICT")
	board, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, 0, true)
	if err != nil || len(board.Items) != 1 || board.Items[0].Kind != "repository_linked" {
		t.Fatalf("repository replay changed project events: %+v (%v)", board.Items, err)
	}
}

func TestScyllaApprovedChecklistWritesBackAndReconcilesLostConfirmation(t *testing.T) {
	// given
	db, store, project, other := runtimeFixture(t)
	ctx := t.Context()
	const original = "\xef\xbb\xbf## Release\r\n- [x] 1.1 Prepare\r\n- [ ] 1.2 Deploy\r\n- [ ] 1.3 Verify\r\n"
	binding := storage.RuntimeRepository{ID: "repo", Project: project.Project, Remote: "example.test/team/service", OpenSpecRoot: "spec"}
	if _, err := store.LinkRuntimeRepository(ctx, project, testOwnerBearer, binding); err != nil {
		t.Fatal(err)
	}
	alias := binding
	alias.ID = "alias"
	if same, err := store.LinkRuntimeRepository(ctx, project, testOwnerBearer, alias); err != nil || same != binding {
		t.Fatalf("same coordinates did not return original binding: %+v %v", same, err)
	}
	bindings, err := store.ListRuntimeRepositories(ctx, project, testAgentBearer, binding.ID)
	if err != nil || len(bindings) != 1 || bindings[0] != binding {
		t.Fatalf("authorized repository read: %+v %v", bindings, err)
	}
	in := checklistImport(t, project, "release", original, true)
	in.RepositoryID, in.Digest = binding.ID, codec.Digest(original)
	foreign := in
	foreign.ProjectKey = other
	_, err = store.ImportRuntimePlan(ctx, foreign)
	assertRuntimeFault(t, err, "NOT_FOUND")
	rows, err := store.ImportRuntimePlan(ctx, in)
	if err != nil || len(rows) != 3 {
		t.Fatalf("bound checklist import: %+v %v", rows, err)
	}
	access := storage.TaskWritebackAccess{ProjectKey: project, Credential: testOwnerBearer, Change: in.Change}
	pending, err := store.PendingWriteback(ctx, access)
	if err != nil || len(pending) != 0 {
		t.Fatalf("unreviewed entries unexpectedly eligible for writeback: %+v %v", pending, err)
	}

	// when
	submission := submitForReview(t, store, project, rows[1].ID, "verified")
	_, err = store.Review(ctx, storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: project, TaskID: rows[1].ID,
		Credential: testOwnerBearer}, Verdict: "approve", Revision: submission.SubmissionRevision, RequestID: "approve"})
	if err != nil {
		t.Fatal(err)
	}
	pending, err = store.PendingWriteback(ctx, access)
	source := storage.TaskPlanSource{RepositoryID: binding.ID, Remote: binding.Remote, Path: "spec/changes/release/tasks.md", SourceSHA256: in.Digest}
	if err != nil || len(pending) != 1 || pending[0].Source == nil || *pending[0].Source != source ||
		pending[0].TaskID != rows[1].ID || pending[0].SpecKey != "1.2" || pending[0].Revision != submission.SubmissionRevision ||
		pending[0].Fingerprint != in.Entries[1].Fingerprint {
		t.Fatalf("approved coordinates: %+v %v", pending, err)
	}
	worker := access
	worker.Credential = testAgentBearer
	_, err = store.PendingWriteback(ctx, worker)
	assertRuntimeFault(t, err, "FORBIDDEN")
	path := filepath.Join(t.TempDir(), "tasks.md")
	edited := strings.Replace(original, "Deploy", "Different task", 1)
	if err := os.WriteFile(path, []byte(edited), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = openspecfile.PreviewWriteback(path, storage.PendingChecklistTasks(pending))
	var conflict *openspecfile.Conflict
	if !errors.As(err, &conflict) || len(conflict.Mismatches) != 1 || conflict.Mismatches[0].Reason != "edited" {
		t.Fatalf("edited checklist was not rejected: %v", err)
	}
	report := storage.TaskWritebackReport{TaskWritebackAccess: access, Tasks: pending, ConfirmationID: "edited",
		Outcome: "conflict", FileSHA256: conflict.Fingerprint, RepositoryID: binding.ID, Path: source.Path, Mismatches: conflict.Mismatches}
	if receipt, err := store.RecordWriteback(ctx, report); err != nil || receipt.Outcome != "conflict" {
		t.Fatalf("save conflict: %+v %v", receipt, err)
	}
	row, err := store.ReadRuntimeTask(ctx, storage.TaskAccess{ProjectKey: project, Credential: testOwnerBearer, TaskID: rows[1].ID})
	if err != nil || row.SyncStatus != "conflict" {
		t.Fatalf("conflict not recorded on the approved task: %+v %v", row, err)
	}
	unchanged, err := os.ReadFile(path)
	if err != nil || string(unchanged) != edited {
		t.Fatalf("conflict touched the edited file: %q %v", unchanged, err)
	}
	if err := os.WriteFile(path, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	preview, err := openspecfile.PreviewWriteback(path, storage.PendingChecklistTasks(pending))
	if err != nil || len(preview.Changes) != 1 {
		t.Fatalf("preview: %+v %v", preview, err)
	}
	if changed, err := preview.Apply(); err != nil || changed != 1 {
		t.Fatalf("apply: %d %v", changed, err)
	}

	// then
	report = storage.TaskWritebackReport{TaskWritebackAccess: access, Tasks: pending, ConfirmationID: "applied",
		Outcome: "confirmed", FileSHA256: preview.AfterSHA256, RepositoryID: binding.ID, Path: "another/tasks.md"}
	_, err = store.RecordWriteback(ctx, report)
	assertRuntimeFault(t, err, "CONFLICT")
	report.Path = source.Path
	report.Tasks[0].Revision++
	_, err = store.RecordWriteback(ctx, report)
	assertRuntimeFault(t, err, "CONFLICT")
	report.Tasks[0].Revision--
	db.loseCASReply = true
	receipt, err := store.RecordWriteback(ctx, report)
	if err != nil || receipt.Acknowledged != 1 || receipt.Outcome != "confirmed" || receipt.FileSHA256 != preview.AfterSHA256 ||
		receipt.RecordedAt.IsZero() {
		t.Fatalf("lost CAS acknowledgment did not reconcile: %+v %v", receipt, err)
	}
	peer := &TenantStore{db: db}
	saved, err := peer.ReadWritebackReceipt(ctx, access, report.ConfirmationID)
	if err != nil || saved.Report.Credential != "" || !reflect.DeepEqual(receipt, saved.Receipt) ||
		!reflect.DeepEqual(saved.Report.Tasks, pending) {
		t.Fatalf("stored receipt: %+v %v", saved, err)
	}
	replay, err := peer.RecordWriteback(ctx, report)
	if err != nil || !reflect.DeepEqual(replay, receipt) {
		t.Fatalf("confirmation replay: %+v %v", replay, err)
	}
	report.FileSHA256 = codec.Digest("changed report")
	_, err = peer.RecordWriteback(ctx, report)
	assertRuntimeFault(t, err, "CONFLICT")
	pending, err = peer.PendingWriteback(ctx, access)
	if err != nil || len(pending) != 0 {
		t.Fatalf("confirmed task remains pending: %+v %v", pending, err)
	}
	written, err := os.ReadFile(path)
	if err != nil || string(written) != strings.Replace(original, "[ ] 1.2", "[x] 1.2", 1) {
		t.Fatalf("writeback changed more than the approved task marker: %q %v", written, err)
	}
}
