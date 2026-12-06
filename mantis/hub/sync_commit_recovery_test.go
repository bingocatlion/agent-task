// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"encoding/base64"
	"reflect"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestSQLiteAgentSync_ReconcilesOriginalReceipts_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Sync worker", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := peer.Authenticate(ctx, issued.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	presence := IdentityInput{PresenceInput: PresenceInput{Machine: "worker-one", Model: "model-one"}, RequestID: "first-report"}
	later := IdentityInput{PresenceInput: PresenceInput{Machine: "worker-two", Model: "model-two"}, RequestID: "second-report"}
	lost := fail(func() {
		if _, err := peer.reportIdentityInput(ctx, actor, later); err != nil {
			t.Fatal(err)
		}
	})
	report := checkSQLiteCommandCommit(t, "report identity", peer, lost, func(s *Store) (IdentityReport, error) {
		return s.reportIdentityInput(ctx, actor, presence)
	})
	current, err := peer.Agents(ctx, owner, project)
	if err != nil || len(current) != 1 || current[0].Machine != later.Machine || current[0].Model != later.Model ||
		report.PresenceReceipt == nil || report.PresenceReceipt.Machine != presence.Machine {
		t.Fatalf("identity readback changed current presence or lost the original receipt: %v", err)
	}

	const slug = "sync-rules"
	if _, err := writer.PublishRule(ctx, owner, RuleInput{Slug: slug, Body: "Check initial rules."}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.BindRule(ctx, owner, RuleBinding{Project: project, Slug: slug}); err != nil {
		t.Fatal(err)
	}
	scope := RuleSyncScope{Project: project, Machine: "worker-one", WorkspaceID: strings.Repeat("a", 64), Target: "codex"}
	status, err := writer.GetRuleSyncStatus(ctx, actor, scope)
	if err != nil || status.State != "unreported" {
		t.Fatalf("could not read the initial rule manifest: %v", err)
	}
	zero := int64(0)
	initial := RuleSyncReport{RuleSyncScope: scope, RequestID: "first-sync", ManifestDigest: status.CurrentDigest, ExpectedRevision: &zero}
	var laterSync RuleSyncReceipt
	lost = fail(func() {
		if _, err := peer.PublishRule(ctx, owner, RuleInput{Slug: slug, Body: "Check current rules."}); err != nil {
			t.Fatal(err)
		}
		status, err := peer.GetRuleSyncStatus(ctx, actor, scope)
		if err != nil || status.State != "out_of_date" {
			t.Fatalf("new publication did not supersede the first manifest: %v", err)
		}
		one := int64(1)
		laterSync, err = peer.ReportRuleSync(ctx, actor, RuleSyncReport{
			RuleSyncScope: scope, RequestID: "second-sync", ManifestDigest: status.CurrentDigest, ExpectedRevision: &one,
		})
		if err != nil {
			t.Fatal(err)
		}
	})
	firstSync := checkSQLiteCommandCommit(t, "report installed rules", peer, lost, func(s *Store) (RuleSyncReceipt, error) {
		return s.ReportRuleSync(ctx, actor, initial)
	})
	final, err := peer.GetRuleSyncStatus(ctx, actor, scope)
	if err != nil || firstSync.Revision != 1 || firstSync.ManifestDigest != initial.ManifestDigest ||
		final.Receipt == nil || !reflect.DeepEqual(*final.Receipt, laterSync) || final.State != "current" {
		t.Fatalf("old sync readback replaced the current receipt: %v", err)
	}
	countOwnerProvisioningEvents(t, writer, "rule.synced", 2)

	lost = fail(func() {
		if err := peer.RevokeAgent(ctx, owner, actor.ID); err != nil {
			t.Fatal(err)
		}
	})
	presence.RequestID = "revoked-before-readback"
	if out, err := lost.reportIdentityInput(ctx, actor, presence); PublicFault(err).Code != "UNAUTHORIZED" || out.PresenceReceipt != nil {
		t.Errorf("revoked Agent should receive no presence receipt: %v", err)
	}
}

func TestSQLiteKnowledgeWrites_ReconcileOriginalReceipts_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	doc := DocumentInput{DocumentRef: DocumentRef{DocumentScope: DocumentScope{Project: project}, Name: "developer-guide"},
		Content: base64.StdEncoding.EncodeToString([]byte("Original handbook")), RequestID: "handbook"}
	checkSQLiteCommandCommit(t, "save handbook", peer, fail(func() {}), func(s *Store) (DocumentMeta, error) {
		return s.PutDocument(ctx, owner, doc)
	})
	memory := MemoryInput{MemoryQuery: MemoryQuery{Project: project, Key: "repair-notes"}, Body: "Original repair notes", RequestID: "remember"}
	next := memory
	next.RequestID, next.Body = "remember-later", "Updated repair notes"
	lost := fail(func() {
		if _, err := peer.PutMemory(ctx, owner, next); err != nil {
			t.Fatal(err)
		}
	})
	saved := checkSQLiteCommandCommit(t, "save memory", peer, lost, func(s *Store) (Memory, error) {
		return s.PutMemory(ctx, owner, memory)
	})
	ref := saved.ref()
	ref.Version = 0
	current, err := peer.GetMemory(ctx, owner, ref)
	if err != nil || saved.Body != memory.Body || current.Version != 2 || current.Body != next.Body {
		t.Fatalf("readback replaced newer memory: %v", err)
	}
	memory.RequestID, memory.Body = "retired-before-readback", "Retired repair notes"
	lost = fail(func() {
		if _, err := peer.DeleteMemory(ctx, owner, MemoryDeleteInput{MemoryRef: ref, ExpectedVersion: 3, RequestID: "retire-notes"}); err != nil {
			t.Fatal(err)
		}
	})
	if out, err := lost.PutMemory(ctx, owner, memory); PublicFault(err).Code != "NOT_FOUND" || out.Body != "" {
		t.Errorf("retired memory should stay hidden during readback: %v", err)
	}
	countOwnerProvisioningEvents(t, writer, "document_saved", 1)
}

func TestSQLiteWorkspaceMaintenance_ReconcilesOriginalReceipts_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	file := MemoryFileRef{Project: project, Machine: "worker-one", LogicalPath: "AGENTS.md"}
	input := MemoryFileInput{MemoryFileRef: file, Content: "First workspace copy", RequestID: "file-backup"}
	first := checkSQLiteCommandCommit(t, "save workspace file", peer, fail(func() {}), func(s *Store) (Memory, error) {
		return s.PutMemoryFile(ctx, owner, input)
	})
	for _, content := range []string{"Second workspace copy", "Third workspace copy"} {
		if _, err := writer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: content}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writer.db.ExecContext(ctx, "UPDATE memories SET created=?+version WHERE project=? AND scope='file'",
		writer.now().Add(-2*time.Hour).UnixMilli(), project); err != nil {
		t.Fatal(err)
	}
	pinned := true
	versioned := file
	versioned.Version = first.Version
	pin := MemoryFilePinInput{MemoryFileRef: versioned, Pinned: &pinned, RequestID: "pin-first"}
	lost := fail(func() {
		unpinned := false
		if _, err := peer.PinMemoryFile(ctx, owner, MemoryFilePinInput{MemoryFileRef: versioned, Pinned: &unpinned, RequestID: "unpin-first"}); err != nil {
			t.Fatal(err)
		}
	})
	checkSQLiteCommandCommit(t, "pin workspace version", peer, lost, func(s *Store) (MemoryFilePinInput, error) {
		return s.PinMemoryFile(ctx, owner, pin)
	})
	policy := MemoryFileRetentionInput{Project: project, FileKeepVersions: 1, FileMaxAgeHours: 1, Limit: 1, Apply: true, RequestID: "retain-once"}
	report := checkSQLiteCommandCommit(t, "apply workspace retention", peer, fail(func() {}), func(s *Store) (MemoryFileRetentionReport, error) {
		return s.RetainMemoryFiles(ctx, owner, policy)
	})
	if report.FileVersions != 1 {
		t.Fatalf("cleanup should remove exactly one unpinned version: %+v", report)
	}
	if _, err := peer.GetMemoryFile(ctx, owner, versioned); PublicFault(err).Code != "NOT_FOUND" {
		t.Fatalf("old pin readback undid unpin: %v", err)
	}
	versioned.Version++
	if _, err := peer.GetMemoryFile(ctx, owner, versioned); err != nil {
		t.Fatalf("readback pruned an extra version: %v", err)
	}
	checkSQLiteCommandCommit(t, "rebuild memory index", peer, fail(func() {}), func(s *Store) (MemorySearchIndexReport, error) {
		return s.RebuildMemorySearch(ctx, owner, MemorySearchRebuild{Project: project, RequestID: "rebuild-index"})
	})
	countOwnerProvisioningEvents(t, writer, storage.MemoryFilePinEvent, 2)
	countOwnerProvisioningEvents(t, writer, "knowledge_retention_applied", 1)
	countOwnerProvisioningEvents(t, writer, storage.MemorySearchRebuiltEvent, 1)
}

func TestSQLiteDocumentReadback_RejectsLostLease_WhenCommitReplyIsLost(t *testing.T) {
	ctx := t.Context()
	writer, peer, fail, owner := openProjectEnrollmentReceiptFixture(t)
	const project = "demo"
	if _, err := writer.CreateProject(ctx, owner, Project{ID: project}); err != nil {
		t.Fatal(err)
	}
	issued, err := writer.CreateAgent(ctx, owner, AgentInput{Project: project, Name: "Reviewer", Scope: "write"})
	if err != nil {
		t.Fatal(err)
	}
	actor, err := peer.Authenticate(ctx, issued.Token, "")
	if err != nil {
		t.Fatal(err)
	}
	task, err := writer.CreateTask(ctx, owner, CreateTaskInput{Project: project, RequestID: "create-task",
		TaskDraft: TaskDraft{Title: "Review handbook"}})
	if err != nil {
		t.Fatal(err)
	}
	claim, err := writer.ClaimTask(ctx, actor, ClaimTaskInput{Project: project, TaskID: task.ID})
	if err != nil || claim == nil {
		t.Fatalf("could not claim a task for the document: %v", err)
	}
	ref := DocumentRef{DocumentScope: DocumentScope{Project: project, TaskID: task.ID}, Name: "review-evidence"}
	input := DocumentInput{DocumentRef: ref, Content: base64.StdEncoding.EncodeToString([]byte("Task evidence")),
		ClaimToken: claim.Token, RequestID: "document-before-release"}
	lost := fail(func() {
		if _, err := peer.ReleaseTask(ctx, actor, ReleaseTaskInput{Project: project, TaskID: task.ID, ClaimToken: claim.Token,
			LeaseGeneration: claim.LeaseGeneration, RequestID: "release", Reason: "Handing off the review"}); err != nil {
			t.Fatal(err)
		}
	})
	if out, err := lost.PutDocument(ctx, actor, input); PublicFault(err).Code != "LEASE_LOST" || out.Version != 0 {
		t.Fatalf("lost lease should fence document readback: %v", err)
	}
	record, err := peer.GetDocument(ctx, owner, ref)
	if err != nil || record.Version != 1 || string(record.Content) != "Task evidence" {
		t.Fatalf("the original document commit was not preserved: %v", err)
	}
	countOwnerProvisioningEvents(t, writer, "document_saved", 1)
}
