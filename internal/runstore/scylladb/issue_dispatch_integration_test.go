// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
)

type scyllaIssueDispatchFixture struct {
	coordinatorFixture
	left, right *IssueDispatches
}

func testScyllaIssueDispatches(t *testing.T) scyllaIssueDispatchFixture {
	t.Helper()
	return testScyllaIssueDispatchesWithCatalog(t, false)
}

func testScyllaIssueDispatchesWithCatalog(t *testing.T, withImports bool) scyllaIssueDispatchFixture {
	t.Helper()
	return testScyllaIssueDispatchesWithReplication(t, withImports, 1)
}

func testScyllaIssueDispatchesWithReplication(t *testing.T, withImports bool, replication int) scyllaIssueDispatchFixture {
	t.Helper()
	f := testFixedAdmissionCoordinatorWithReplication(t, replication)
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	if withImports {
		upgraded, err := ApplyCatalogWithMySQLIssueDispatch(f.ctx, f.first.runs.session, keyspace)
		if err != nil || upgraded.Version != catalogMySQLIssueDispatchVersion {
			t.Fatalf("install optional Issue dispatch import catalog: %+v %v", upgraded, err)
		}
	}
	return openTestScyllaIssueDispatches(t, f, keyspace)
}

func openTestScyllaIssueDispatches(t *testing.T, f coordinatorFixture, keyspace string) scyllaIssueDispatchFixture {
	t.Helper()
	open := func(coordinator *FixedAdmissionCoordinator) *IssueDispatches {
		t.Helper()
		issues, err := OpenIssuesRepo(f.ctx, coordinator.runs.session, keyspace, coordinator.runners.projects, coordinator.runners.accounts)
		if err != nil {
			t.Fatal(err)
		}
		tasks, err := OpenRunnerTasksRepo(f.ctx, coordinator.runs.session, keyspace, coordinator.runners)
		if err != nil {
			t.Fatal(err)
		}
		store, err := NewIssueDispatches(issues, coordinator, tasks, nil)
		if err != nil {
			t.Fatal(err)
		}
		return store
	}
	return scyllaIssueDispatchFixture{coordinatorFixture: f, left: open(f.first), right: open(f.peer)}
}

func (f scyllaIssueDispatchFixture) prepareFixtureDispatch(t *testing.T, issueID, key, mode string, actorID int64) (issuestore.DispatchCommand, domain.Run) {
	t.Helper()
	issue, digest, err := f.left.issues.IssueDispatchSource(f.ctx, issueID, f.project.ID)
	if err != nil {
		t.Fatal(err)
	}
	intent := issuestore.DispatchIntent{IssueID: issueID, ProjectID: f.project.ID, Key: key, Mode: mode,
		ActorID: actorID, Fingerprint: issueDispatchDigest([]byte(key + "/" + mode))}
	run, _ := coordinatorRun(key, f.owner)
	run.Input = "original frozen input"
	run.ExecutionContext.IssueID, run.ExecutionContext.TaskID = issueID, intent.TaskID(run.WorkflowID)
	run.ExecutionContext.RunnerWorkspaceLayout, run.ExecutionContext.IssueNumber = domain.RunnerWorkspaceLayoutShared, issue.Number
	run.WorkflowSnapshot.ProjectID, run.WorkflowSnapshot.Status = f.project.ID, "published"
	step := &run.WorkflowSnapshot.Nodes[0]
	step.Type, step.ScriptLanguage, step.Script = "script", "shell", "printf fixture-output"
	return issuestore.DispatchCommand{DispatchIntent: intent, SourceDigest: digest, TriggerOrigin: "manual"}, run
}

func (f scyllaIssueDispatchFixture) seedIssue(t *testing.T, issueID string) {
	t.Helper()
	issue := domain.Issue{ID: issueID, ProjectID: f.project.ID, Title: "Disposable Issue dispatch", Status: "todo", AssigneeUserID: f.owner}
	if err := f.left.issues.PutIssueForScope(f.ctx, issue, "", false); err != nil {
		t.Fatal(err)
	}
}

func (f scyllaIssueDispatchFixture) prepareFixtureReceipt(t *testing.T, store *IssueDispatches,
	command issuestore.DispatchCommand, proposed domain.Run,
) (scyllaIssueRecord, scyllaIssueDispatchReceipt) {
	t.Helper()
	row, issue, err := store.dispatchIssue(f.ctx, command.DispatchIntent)
	if err != nil {
		t.Fatal(err)
	}
	draft, err := prepareScyllaIssueDispatchRun(command.DispatchIntent, proposed)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encodeRunGraph(draft)
	if err != nil {
		t.Fatal(err)
	}
	binding, err := store.issues.freezeIssueDispatchBinding(f.ctx, issue, draft.WorkflowID)
	if err != nil {
		t.Fatal(err)
	}
	receipt := scyllaIssueDispatchReceipt{Intent: command.DispatchIntent, HeadRevision: row.revision, SourceDigest: command.SourceDigest,
		State: issueDispatchReserved, Task: issueDispatchTask(issue, command.DispatchIntent, draft, row.now), Draft: encoded, Binding: binding}
	return row, receipt
}

func (f scyllaIssueDispatchFixture) reconcileFixtureIssue(t *testing.T, issueID string) {
	t.Helper()
	cursor := IssueDispatchRecoveryCursor{bucket: issueDispatchRecoveryBucket(issueID)}
	if err := f.right.ReconcileIssueDispatches(f.ctx, &cursor); err != nil {
		t.Fatal(err)
	}
}

func TestScyllaExecutionIssueDispatchRecoveryFencesExpiredHeadAcrossPages(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	const issueID = "issue-dispatch-abandoned"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "old-producer", "primary", f.actor)
	head, stale := f.prepareFixtureReceipt(t, f.left, command, draft)
	bucket := issueDispatchRecoveryBucket(issueID)
	expired := head.now.Add(-2 * issueDispatchStageTimeout).UnixMilli()
	query := "INSERT INTO " + f.left.recovery + " (bucket,issue_id,head_revision,request_key,created_ms) VALUES (?,?,?,?,?)"
	for i := range issueDispatchRecoveryPage + 1 {
		key := fmt.Sprintf("abandoned-%02d", i)
		if i == 0 {
			key = command.Key
		}
		if err := f.left.issues.query(f.ctx, query, bucket, issueID, head.revision, key, expired).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	cursor := IssueDispatchRecoveryCursor{bucket: bucket}
	if err := f.right.ReconcileIssueDispatches(f.ctx, &cursor); err != nil {
		t.Fatal(err)
	}
	if cursor.bucket != bucket || cursor.after.issue != issueID {
		t.Fatalf("full page did not leave a continuation at this Issue: %+v", cursor)
	}
	remaining, err := f.left.readIssueDispatchRecoveryPage(f.ctx, cursor)
	if err != nil || len(remaining) != 1 {
		t.Fatalf("continuation did not preserve the remaining staged row: count=%d err=%v", len(remaining), err)
	}
	if ok, err := f.left.issues.beginIssueDispatch(f.ctx, head, stale); err != nil || ok {
		t.Fatalf("original producer committed against a fenced Issue revision: applied=%t err=%v", ok, err)
	}
	if err := f.right.ReconcileIssueDispatches(f.ctx, &cursor); err != nil {
		t.Fatal(err)
	}
	remaining, err = f.left.readIssueDispatchRecoveryPage(f.ctx, IssueDispatchRecoveryCursor{bucket: bucket})
	if err != nil || len(remaining) != 0 || cursor.bucket != (bucket+1)%issueDispatchRecoveryBuckets || cursor.after != (issueDispatchCandidate{}) {
		t.Fatalf("drained bucket did not reset the continuation: count=%d cursor=%+v err=%v", len(remaining), cursor, err)
	}
	current, _, err := f.right.dispatchIssue(f.ctx, command.DispatchIntent)
	if err != nil || current.revision != head.revision+1 || current.executionPending != 0 || current.dispatchKey != "" {
		t.Fatalf("recovery changed the Issue beyond fencing its obsolete revision: revision=%d pending=%d err=%v", current.revision, current.executionPending, err)
	}
	if _, err := f.right.LookupIssueDispatch(f.ctx, command.DispatchIntent); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("abandoned staged rows created an Issue dispatch receipt: %v", err)
	}
}

func TestScyllaExecutionIssueDispatchRecoveryPreservesFreshStage(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	const issueID = "issue-dispatch-fresh-stage"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "fresh-producer", "primary", f.actor)
	head, receipt := f.prepareFixtureReceipt(t, f.left, command, draft)
	if err := f.left.stageIssueDispatchRecovery(f.ctx, receipt); err != nil {
		t.Fatal(err)
	}
	bucket := IssueDispatchRecoveryCursor{bucket: issueDispatchRecoveryBucket(issueID)}
	f.reconcileFixtureIssue(t, issueID)
	remaining, err := f.left.readIssueDispatchRecoveryPage(f.ctx, bucket)
	if err != nil || len(remaining) != 1 || remaining[0].revision != head.revision || remaining[0].key != command.Key {
		t.Fatalf("peer recovery dropped a fresh stage before the producer could commit: %+v %v", remaining, err)
	}
	if ok, err := f.left.issues.beginIssueDispatch(f.ctx, head, receipt); err != nil || !ok {
		t.Fatalf("producer could not commit after recovery left its fresh stage alone: applied=%t err=%v", ok, err)
	}
	f.reconcileFixtureIssue(t, issueID)
	result, err := f.right.LookupIssueDispatch(f.ctx, command.DispatchIntent)
	if err != nil || result.Run.ID != receipt.Task.RunID || result.Task.ID != receipt.Task.ID || result.Run.Input != draft.Input {
		t.Fatalf("recovery did not preserve the producer's original Run and Task: run=%q task=%q err=%v", result.Run.ID, result.Task.ID, err)
	}
}

func TestScyllaExecutionIssueDispatchRecoversOriginalPublication(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	const issueID = "issue-dispatch-stages"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "primary-key", "primary", f.actor)
	row, receipt := f.prepareFixtureReceipt(t, f.left, command, draft)
	if _, err := f.first.runs.SealRunDispatch(f.project.ID, command.RunDispatchKey()); !errors.Is(err, runstore.ErrRunDispatchRequired) {
		t.Fatalf("ordinary seal accepted reserved private key: %v", err)
	}
	if _, _, err := f.first.runs.CreateFixedAdmissionRun(f.ctx, draft, runstore.Dispatch{ProjectID: f.project.ID,
		DispatchKey: command.RunDispatchKey(), Fingerprint: command.Fingerprint}); !errors.Is(err, runstore.ErrRunDispatchRequired) {
		t.Fatalf("ordinary allocator accepted private Issue link: %v", err)
	}
	if err := f.left.stageIssueDispatchRecovery(f.ctx, receipt); err != nil {
		t.Fatal(err)
	}
	changedDraft := draft
	changedDraft.Input = "the second preparation must not replace original input"
	peerRow, losing := f.prepareFixtureReceipt(t, f.right, command, changedDraft)
	if ok, err := f.left.issues.beginIssueDispatch(f.ctx, row, receipt); err != nil || !ok {
		t.Fatalf("reserve original Issue: %t, %v", ok, err)
	}
	if ok, err := f.right.issues.beginIssueDispatch(f.ctx, peerRow, losing); err != nil || ok {
		t.Fatalf("same-key different draft won a stale Issue CAS: %t, %v", ok, err)
	}
	if ok, err := f.right.issues.recoverIssueDispatchCommit(f.ctx, losing, errors.New("simulated lost reply")); ok || !errors.Is(err, ErrIssueContentCommitUnknown) {
		t.Fatalf("matching IDs masked a different durable draft: %t, %v", ok, err)
	}
	reserved, found, err := f.right.issues.readIssueDispatch(f.ctx, issueID, command.Key)
	if err != nil || !found || reserved.State != issueDispatchReserved || reserved.Task.ID != receipt.Task.ID {
		t.Fatalf("read original reserved Issue: %t, %v", found, err)
	}
	row, issue, err := f.right.dispatchIssue(f.ctx, command.DispatchIntent)
	if err != nil {
		t.Fatal(err)
	}
	denial, err := f.right.checkReservedIssueDispatch(f.ctx, row, issue, reserved)
	if err != nil || denial != "" {
		t.Fatalf("authorize native Run at takeover: denial=%q err=%v", denial, err)
	}
	if ok, err := f.right.issues.decideIssueDispatch(f.ctx, row, reserved, ""); err != nil || !ok {
		t.Fatalf("arm original reservation: %t, %v", ok, err)
	}
	armed, found, err := f.right.issues.readIssueDispatch(f.ctx, issueID, command.Key)
	if err != nil || !found || armed.State != issueDispatchArmed {
		t.Fatalf("missing durable arm decision: %t, %v", found, err)
	}
	newHead, _, err := f.right.dispatchIssue(f.ctx, command.DispatchIntent)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := f.left.issues.decideIssueDispatch(f.ctx, newHead, reserved, "actor"); err != nil || ok {
		t.Fatalf("stale denial unwound an armed Issue command: %t, %v", ok, err)
	}
	stored, err := f.first.runs.allocateIssueDispatch(f.ctx, f.left.issues, armed)
	if err != nil || stored.Input != draft.Input || stored.ID != receipt.Task.RunID {
		t.Fatalf("canonical allocation did not retain the original frozen Run: %v", err)
	}
	if err := f.peer.recoverPreparedRuns(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	if _, found, err := f.peer.queue.ReadTicket(f.ctx, coordinatorRunner, stored.ID); err != nil || found {
		t.Fatalf("generic Worker queued before Issue publication: found=%t err=%v", found, err)
	}
	if runs, err := f.right.IssueDispatchRuns(f.ctx, issueID, f.project.ID); err != nil || len(runs) != 0 {
		t.Fatalf("unpublished native Run appeared in Issue history: %d, %v", len(runs), err)
	}
	f.verifyIssueRecoveryResult(t, command, receipt, stored.ID, draft.Input)
}

func (f scyllaIssueDispatchFixture) verifyIssueRecoveryResult(t *testing.T, command issuestore.DispatchCommand,
	receipt scyllaIssueDispatchReceipt, runID, input string,
) {
	t.Helper()
	issueID := command.IssueID
	closure, err := NewIssueExecutionClosure(f.right.issues, f.peer.runs, f.right.tasks)
	if err != nil {
		t.Fatal(err)
	}
	actor, found, err := f.right.issues.accounts.Identity(f.actor)
	if err != nil || !found {
		t.Fatalf("fixture actor missing: %t, %v", found, err)
	}
	if _, err := closure.CloseExecutionIssue(f.ctx, issueID, f.project.ID, issuestore.ClosureActor{ID: f.actor, Login: actor.LoginName}); !errors.Is(err, issuestore.ErrIssueCloseBusy) {
		t.Fatalf("partially published linked Run did not fence closure: %v", err)
	}
	f.reconcileFixtureIssue(t, issueID)
	result, err := f.left.LookupIssueDispatch(f.ctx, command.DispatchIntent)
	if err != nil || result.Task.ID != receipt.Task.ID || result.Task.RunID != runID || result.Run.Input != input {
		t.Fatalf("lost response did not replay exact Task and Run: %v", err)
	}
	ticket := f.ticket(t, result.Run, FixedAdmissionQueued)
	if runs, err := f.right.IssueDispatchRuns(f.ctx, issueID, f.project.ID); err != nil || len(runs) != 1 || runs[0].ID != runID {
		t.Fatalf("published Issue history did not contain exact original Run: %d, %v", len(runs), err)
	}
	conflict := command.DispatchIntent
	conflict.Fingerprint = issueDispatchDigest([]byte("different request input"))
	if _, err := f.right.LookupIssueDispatch(f.ctx, conflict); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("same key accepted changed fingerprint: %v", err)
	}
	duplicate, duplicateDraft := f.prepareFixtureDispatch(t, issueID, "duplicate-primary", "primary", f.actor)
	if _, err := f.right.CreateIssueDispatchedRun(f.ctx, duplicate, duplicateDraft); !errors.Is(err, issuestore.ErrDispatchAlreadyStarted) {
		t.Fatalf("a separate key replaced the existing primary workflow lane: %v", err)
	}
	settleScyllaIssueFixtureRun(t, f.ctx, f.peer.queue, f.peer.runs, ticket)
	f.reconcileFixtureIssue(t, issueID)
	row, issue, err := f.right.dispatchIssue(f.ctx, command.DispatchIntent)
	if err != nil || issue.LatestTaskID != receipt.Task.ID || issue.Status != "blocked" || len(issue.Operations) != 1 || row.executionPending != 0 {
		t.Fatalf("exact terminal Task did not settle the latest Issue once: status=%q pending=%d err=%v", issue.Status, row.executionPending, err)
	}
	rerun, rerunDraft := f.prepareFixtureDispatch(t, issueID, "known-explicit-rerun", "rerun", f.actor)
	newResult, err := f.right.CreateIssueDispatchedRun(f.ctx, rerun, rerunDraft)
	if err != nil || newResult.Task.RunID == result.Task.RunID || newResult.Task.ID == result.Task.ID {
		t.Fatalf("explicit rerun did not get a separate durable identity: %v", err)
	}
}

func TestScyllaExecutionIssueDispatchHistoryRequiresMatchingPublication(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	const issueID = "issue-dispatch-history-proof"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "history-original", "primary", f.actor)
	first, err := f.left.CreateIssueDispatchedRun(f.ctx, command, draft)
	if err != nil {
		t.Fatal(err)
	}
	ticket := f.ticket(t, first.Run, FixedAdmissionQueued)
	settleScyllaIssueFixtureRun(t, f.ctx, f.peer.queue, f.peer.runs, ticket)
	f.reconcileFixtureIssue(t, issueID)
	command, draft = f.prepareFixtureDispatch(t, issueID, "history-rerun", "rerun", f.actor)
	second, err := f.right.CreateIssueDispatchedRun(f.ctx, command, draft)
	if err != nil {
		t.Fatal(err)
	}
	if history, err := f.right.IssueDispatchRuns(f.ctx, issueID, "different-project"); history != nil || !errors.Is(err, issuestore.ErrIssueScopeChanged) {
		t.Fatalf("history was disclosed to a stale project scope: %v", err)
	}
	verifyHistory := func() {
		t.Helper()
		history, err := f.right.IssueDispatchRuns(f.ctx, issueID, f.project.ID)
		if err != nil || len(history) != 2 || history[0].ID != second.Run.ID || history[1].ID != first.Run.ID ||
			history[0].ExecutionContext.TaskID != second.Task.ID || history[1].ExecutionContext.TaskID != first.Task.ID {
			t.Fatalf("expected the original and rerun histories in newest-first order: count=%d err=%v", len(history), err)
		}
	}
	verifyHistory()

	proof, found, err := f.left.issues.readIssueExecutionLink(f.ctx, issueID, issueDispatchPublicationKind, first.Run.ID)
	if err != nil || !found {
		t.Fatalf("first publication proof missing: %t %v", found, err)
	}
	writeProof := func(link issueExecutionLink) {
		t.Helper()
		query := "UPDATE " + f.left.issues.authority + " SET payload=? WHERE issue_id=? AND kind=? AND entry_id=?"
		if err := f.left.issues.query(f.ctx, query, marshalImportedIssueFixture(t, link), issueID, issueDispatchPublicationKind, first.Run.ID).DefaultTimestamp(false).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	invalid := proof
	invalid.TaskID = second.Task.ID
	writeProof(invalid)
	if history, err := f.right.IssueDispatchRuns(f.ctx, issueID, f.project.ID); history != nil || !errors.Is(err, errIssueContentInvalid) {
		t.Fatalf("history returned a partial list with mismatched publication: %v", err)
	}
	writeProof(proof)
	verifyHistory()
}

func TestScyllaExecutionIssueDispatchRevocationClearsOwnPendingClaim(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	const issueID = "issue-dispatch-revoked"
	f.seedIssue(t, issueID)
	prerequisite, invalidRun := f.prepareFixtureDispatch(t, issueID, "too-early-rerun", "rerun", f.actor)
	if _, err := f.left.CreateIssueDispatchedRun(f.ctx, prerequisite, invalidRun); !errors.Is(err, issuestore.ErrDispatchRerunMissing) {
		t.Fatalf("rerun without original history returned %v", err)
	}
	command, draft := f.prepareFixtureDispatch(t, issueID, "revoked-key", "primary", f.actor)
	row, receipt := f.prepareFixtureReceipt(t, f.left, command, draft)
	if err := f.left.stageIssueDispatchRecovery(f.ctx, receipt); err != nil {
		t.Fatal(err)
	}
	if ok, err := f.left.issues.beginIssueDispatch(f.ctx, row, receipt); err != nil || !ok {
		t.Fatalf("reserve original as an authorized writer: %t, %v", ok, err)
	}
	project, current, err := f.peer.runners.projects.ReadProject(f.ctx, f.project.ID)
	if err != nil || !current || !project.HasWritableMember(f.actor) {
		t.Fatalf("fixture actor did not start as a current writer: exists=%t err=%v", current, err)
	}
	project.Members = []domain.ProjectMember{}
	if err := f.peer.runners.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	removed, current, err := f.first.runners.projects.ReadProject(f.ctx, f.project.ID)
	if err != nil || !current || removed.HasWritableMember(f.actor) {
		t.Fatalf("peer authority did not revoke the fixture writer: exists=%t err=%v", current, err)
	}
	f.reconcileFixtureIssue(t, issueID)
	denied, found, err := f.right.issues.readIssueDispatch(f.ctx, issueID, command.Key)
	if err != nil || !found || denied.State != issueDispatchDenied || denied.Denial != "actor" || denied.Task.RunID != receipt.Task.RunID {
		t.Fatalf("revoked writer receipt: found=%t state=%q reason=%q run=%q err=%v", found, denied.State, denied.Denial, denied.Task.RunID, err)
	}
	if _, err := f.peer.runs.readDispatchCommand(f.ctx, f.project.ID, command.RunDispatchKey()); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("denied receipt allocated a canonical Run: %v", err)
	}
	row, _, err = f.right.dispatchIssue(f.ctx, command.DispatchIntent)
	if err != nil || row.executionPending != 0 || row.executionLinks != 0 || row.dispatchKey != "" {
		t.Fatalf("durable denial stranded or removed unrelated Issue state: pending=%d links=%d err=%v", row.executionPending, row.executionLinks, err)
	}
	if _, err := f.left.LookupIssueDispatch(f.ctx, command.DispatchIntent); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("revoked actor recovered a protected dispatch: %v", err)
	}
	ownerCommand, ownerDraft := f.prepareFixtureDispatch(t, issueID, "owner-recovery-key", "primary", f.owner)
	result, err := f.right.CreateIssueDispatchedRun(f.ctx, ownerCommand, ownerDraft)
	if err != nil || result.Task.RunID == denied.Task.RunID || result.Task.ID != denied.Task.ID {
		t.Fatalf("denied command permanently consumed its unused primary lane: %v", err)
	}
}

func TestScyllaExecutionIssueDispatchRebindsOnlyUnchangedUnusedDefault(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	const unusedWorkflow = "unused-original-workflow"
	seed := func(t *testing.T, id string) {
		t.Helper()
		issue := domain.Issue{ID: id, ProjectID: f.project.ID, Title: "Disposable workflow override", Status: "todo",
			AssigneeUserID: f.owner, WorkflowID: unusedWorkflow,
			SOPBindings: []domain.IssueSOPBinding{{ID: "stable-binding", WorkflowID: unusedWorkflow, Order: 1, AssigneeUserID: f.owner}}}
		if err := f.left.issues.PutIssueForScope(f.ctx, issue, "", false); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("unused_default", func(t *testing.T) {
		const issueID = "unused-default-issue"
		seed(t, issueID)
		command, draft := f.prepareFixtureDispatch(t, issueID, "unused-default", "primary", f.actor)
		result, err := f.right.CreateIssueDispatchedRun(f.ctx, command, draft)
		if err != nil {
			t.Fatal(err)
		}
		_, issue, err := f.left.dispatchIssue(f.ctx, command.DispatchIntent)
		if err != nil || issue.WorkflowID != draft.WorkflowID || issue.LatestTaskID != result.Task.ID || len(issue.SOPBindings) != 1 ||
			issue.SOPBindings[0].WorkflowID != draft.WorkflowID || issue.SOPBindings[0].ID != "stable-binding" || issue.SOPBindings[0].AssigneeUserID != f.owner {
			t.Fatalf("unused default or its binding did not follow the original issued Workflow: workflow=%q err=%v", issue.WorkflowID, err)
		}
		second, override := f.prepareFixtureDispatch(t, issueID, "preserve-used-default", "primary", f.actor)
		override.WorkflowID, override.WorkflowSnapshot.ID = "another-explicit-workflow", "another-explicit-workflow"
		override.ExecutionContext.TaskID = second.TaskID(override.WorkflowID)
		if _, err := f.right.CreateIssueDispatchedRun(f.ctx, second, override); err != nil {
			t.Fatal(err)
		}
		_, issue, err = f.left.dispatchIssue(f.ctx, second.DispatchIntent)
		if err != nil || issue.WorkflowID != draft.WorkflowID || issue.SOPBindings[0].WorkflowID != draft.WorkflowID {
			t.Fatalf("dispatched workflow lane lost its existing default binding: workflow=%q err=%v", issue.WorkflowID, err)
		}
	})
	t.Run("binding_changed_after_arm", func(t *testing.T) {
		const issueID, newBinding = "changed-default-issue", "explicit-later-workflow"
		seed(t, issueID)
		command, draft := f.prepareFixtureDispatch(t, issueID, "changed-default", "primary", f.actor)
		row, receipt := f.prepareFixtureReceipt(t, f.left, command, draft)
		if err := f.left.stageIssueDispatchRecovery(f.ctx, receipt); err != nil {
			t.Fatal(err)
		}
		if ok, err := f.left.issues.beginIssueDispatch(f.ctx, row, receipt); err != nil || !ok {
			t.Fatalf("reserve exact unused default snapshot: %t, %v", ok, err)
		}
		reserved, found, err := f.right.issues.readIssueDispatch(f.ctx, issueID, command.Key)
		if err != nil || !found {
			t.Fatalf("read exact reservation: %t, %v", found, err)
		}
		row, issue, err := f.right.dispatchIssue(f.ctx, command.DispatchIntent)
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := f.right.issues.decideIssueDispatch(f.ctx, row, reserved, ""); err != nil || !ok {
			t.Fatalf("arm exact prepared default: %t, %v", ok, err)
		}
		issue.WorkflowID, issue.SOPBindings[0].WorkflowID = newBinding, newBinding
		if err := f.left.issues.PutIssueForScope(f.ctx, issue, f.project.ID, true); err != nil {
			t.Fatal(err)
		}
		result, err := f.right.LookupIssueDispatch(f.ctx, command.DispatchIntent)
		if err != nil || result.Run.WorkflowID != draft.WorkflowID || result.Task.ID != receipt.Task.ID {
			t.Fatalf("original armed Workflow and Task changed after editing the binding: %v", err)
		}
		_, issue, err = f.left.dispatchIssue(f.ctx, command.DispatchIntent)
		if err != nil || issue.WorkflowID != newBinding || issue.SOPBindings[0].WorkflowID != newBinding || issue.LatestTaskID != receipt.Task.ID {
			t.Fatalf("publication replaced a newer explicit binding or lost its Task: workflow=%q err=%v", issue.WorkflowID, err)
		}
	})
}
