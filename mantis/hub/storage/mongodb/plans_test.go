// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/openspecfile"
	"mantis.local/mantis/openspecfile/codec"
)

func TestMongoRepositoryChecklistWritebackUsesWorkspaceFile(t *testing.T) {
	ctx := t.Context()
	const owner = "fixture-owner"
	binding := storage.RuntimeRepository{ID: "repo-1", Project: claimProject.Project, Remote: "github.com/example/sample", OpenSpecRoot: "specs"}
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(repositoryCollection), ok, ok)...)
	linked, err := store.LinkRuntimeRepository(ctx, claimProject, owner, binding)
	if err != nil || linked != binding {
		t.Fatalf("could not link repository: %+v (%v)", linked, err)
	}
	repo := handoffReceiptFromInsert[repositoryBinding](t, (*commands)[4].Command)
	alias := binding
	alias.ID = "different-id"
	peer, aliasCommands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(repositoryCollection, repo), ok)...)
	linked, err = peer.LinkRuntimeRepository(ctx, claimProject, owner, alias)
	if err != nil || linked != binding || (*aliasCommands)[4].CommandName != "commitTransaction" {
		t.Fatalf("relink did not return the stable repository: %+v (%v)", linked, err)
	}

	original := "# Implementation\r\n- [ ] 1.1 Build the shell\r\n- [ ] 1.2 Test the result\r\n"
	filename := filepath.Join(t.TempDir(), "tasks.md")
	if err := os.WriteFile(filename, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}
	parsed, err := openspecfile.Parse([]byte(original), true)
	if err != nil {
		t.Fatal(err)
	}
	in := storage.RuntimePlanImport{ProjectKey: claimProject, Credential: owner, Change: "feature", RepositoryID: linked.ID,
		Digest: digestCredential(original), Entries: []codec.Entry{parsed[0].Entry, parsed[1].Entry}}
	imported := append(ownerReviewFence(), findTasksReply(planCollection), findTasksReply(repositoryCollection, repo),
		findTasksReply(taskCollection), ok, ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, imported...)
	tasks, err := store.ImportRuntimePlan(ctx, in)
	if err != nil || len(tasks) != 2 || len(tasks[1].Dependencies) != 1 || tasks[1].Dependencies[0].ID != tasks[0].ID ||
		tasks[1].Dependencies[0].Satisfied {
		t.Fatalf("checklist task and dependency import failed: %+v (%v)", tasks, err)
	}
	first := firstInsertedMongoDocument[taskDocument](t, (*seen)[6].Command)
	edge := handoffReceiptFromInsert[dependencyEdge](t, (*seen)[7].Command)
	planFields := mongoUpdateFields(t, (*seen)[8].Command).Lookup("$set").Document()
	if first.Value.ID != tasks[0].ID || first.Fingerprint != parsed[0].Entry.Fingerprint ||
		first.Position != 8 || first.Ordinal != 1 || edge.ID.Prerequisite != first.ID.Task || edge.Source != "openspec" ||
		planFields.Lookup("repository_id").StringValue() != linked.ID || planFields.Lookup("source_sha256").StringValue() != in.Digest ||
		planFields.Lookup("import_version").AsInt64() != 1 ||
		(*seen)[11].CommandName != "commitTransaction" {
		t.Fatal("the import did not persist the source proof, stable order and scoped dependency")
	}

	first.Value.Status, first.Value.Revision = "review", 1
	first.Submission = &taskSubmission{Agent: "worker", Revision: 1, CredentialDigest: digestCredential("fixture-worker")}
	review := storage.TaskReview{TaskAccess: storage.TaskAccess{ProjectKey: claimProject, TaskID: first.Value.ID, Credential: owner},
		Verdict: "approve", Revision: 1, RequestID: "review-1"}
	store, reviewCommands := mockTaskStore(t, append(ownerReviewFence(), findTasksReply(receiptCollection), findTasksReply(taskCollection, first),
		ok, ok, ok, ok, findTasksReply(dependencyCollection), ok, ok)...)
	approved, err := store.Review(ctx, review)
	if err != nil || approved.Task == nil || approved.Task.SyncStatus != "pending" {
		t.Fatalf("could not approve imported task: %+v (%v)", approved, err)
	}
	first.Value = *approved.Task
	queued := handoffReceiptFromInsert[writebackIntent](t, (*reviewCommands)[5].Command)
	plan := planBinding{RepositoryID: linked.ID, SourceSHA256: in.Digest}
	access := storage.TaskWritebackAccess{ProjectKey: claimProject, Change: in.Change, Credential: owner}
	store, _ = mockTaskStore(t, append(ownerReviewFence(), findTasksReply(planCollection, plan), findTasksReply(repositoryCollection, repo),
		findTasksReply(writebackCollection, queued), findTasksReply(taskCollection, first), ok)...)
	pending, err := store.PendingWriteback(ctx, access)
	if err != nil || len(pending) != 1 || pending[0].Source == nil {
		t.Fatalf("could not read pending workspace proof: %+v (%v)", pending, err)
	}
	preview, err := openspecfile.PreviewWriteback(filename, storage.PendingChecklistTasks(pending))
	if err != nil {
		t.Fatal(err)
	}
	count, err := preview.Apply()
	content, readErr := os.ReadFile(filename)
	if err != nil || readErr != nil || count != 1 ||
		string(content) != strings.Replace(original, "- [ ] 1.1", "- [x] 1.1", 1) {
		t.Fatalf("expected exactly the approved checkbox to change: %q (%v, %v)", content, err, readErr)
	}
	report := storage.TaskWritebackReport{TaskWritebackAccess: access, ConfirmationID: "confirmed-1",
		FileSHA256: preview.AfterSHA256, RepositoryID: linked.ID, Path: pending[0].Source.Path, Tasks: pending, Outcome: "confirmed"}
	store, _ = mockTaskStore(t, append(writebackReportReplies(report, repo), findTasksReply(taskCollection, first), findTasksReply(writebackCollection, queued),
		ok, ok, ok, ok, ok, ok)...)
	receipt, err := store.RecordWriteback(ctx, report)
	if err != nil || receipt.Acknowledged != 1 || receipt.FileSHA256 != digestCredential(string(content)) {
		t.Fatalf("confirmed file did not match the stored receipt: %+v (%v)", receipt, err)
	}
}

func TestMongoReimportPreservesStateAndRejectsChangedChecklists(t *testing.T) {
	in, row, _, repo := writebackFixture()
	row.Value.SyncStatus = "conflict"
	plan := planDocument{ID: writebackPlanID(in.TaskWritebackAccess),
		Binding: planBinding{RepositoryID: repo.ID.Repo, SourceSHA256: in.Tasks[0].Source.SourceSHA256}, Goal: "Original goal"}
	input := storage.RuntimePlanImport{ProjectKey: in.ProjectKey, Credential: in.Credential, Change: in.Change,
		RepositoryID: repo.ID.Repo, Digest: strings.Repeat("e", 64),
		Entries: []codec.Entry{{Key: row.Value.Key, Title: "Task", Fingerprint: row.Fingerprint}}}
	prefix := append(ownerReviewFence(), findTasksReply(planCollection, plan), findTasksReply(repositoryCollection, repo), findTasksReply(taskCollection, row))
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(prefix[:6:6], findTasksReply(dependencyCollection), findTasksReply(dependencyCollection), ok, ok, ok, ok)...)
	replayed, err := store.ImportRuntimePlan(t.Context(), input)
	if err != nil || len(replayed) != 1 || replayed[0].ID != row.ID.Task || replayed[0].SyncStatus != "conflict" ||
		(*commands)[8].Command.Lookup("update").StringValue() != planCollection {
		t.Fatalf("reimport overwrote the approved task: %+v (%v)", replayed, err)
	}
	input.Entries[0].Fingerprint = strings.Repeat("f", 64)
	store, commands = mockTaskStore(t, append(prefix[:6:6], ok)...)
	_, err = store.ImportRuntimePlan(t.Context(), input)
	assertClaimFault(t, err, "CONFLICT")
	if (*commands)[6].CommandName != "abortTransaction" {
		t.Fatal("edited checklist could proceed to writes")
	}
	input.Entries[0].Fingerprint = row.Fingerprint
	input.Entries[0].Key = "9.1"
	store, commands = mockTaskStore(t, append(prefix[:6:6], ok)...)
	_, err = store.ImportRuntimePlan(t.Context(), input)
	assertClaimFault(t, err, "CONFLICT")
	if (*commands)[6].CommandName != "abortTransaction" {
		t.Fatal("truncated bound checklist could proceed to writes")
	}
}

func firstInsertedMongoDocument[T any](t *testing.T, command bson.Raw) T {
	t.Helper()
	var row T
	docs, err := command.Lookup("documents").Array().Values()
	if err != nil || len(docs) == 0 {
		t.Fatal("missing inserted documents")
	}
	if err := bson.Unmarshal(docs[0].Document(), &row); err != nil {
		t.Fatal(err)
	}
	return row
}
