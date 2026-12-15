// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionIssueClosureUpgradesOriginalRunHistory(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	for _, step := range plan[4:catalogNativeCheckpointVersion] {
		receipt, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
			t.Fatal(err)
		}
		if err := db.seal(ctx, receipt); err != nil {
			t.Fatal(err)
		}
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != catalogNativeCheckpointVersion || len(before.Pending) != len(plan)-catalogNativeCheckpointVersion ||
		before.Pending[0].Version != catalogIssueExecutionVersion {
		t.Fatalf("source catalog version: %d, %v", before.Version, err)
	}
	const project, issueID, viewerLogin = "issue-history-project", "issue-with-original-runs", "history-fixture-viewer"
	accounts := &AccountsRepo{session: session, table: qualifiedTable(keyspace, accountsTable)}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "history-fixture-owner"})
	if err != nil {
		t.Fatal(err)
	}
	viewer, err := accounts.RefreshIdentity(domain.User{LoginName: viewerLogin})
	if err != nil {
		t.Fatal(err)
	}
	projects := &ProjectsRepo{session: session, projects: qualifiedTable(keyspace, projectTable),
		candidates: qualifiedTable(keyspace, projectCandidateTable), repositoryDirectory: qualifiedTable(keyspace, repositoryDirectoryTable)}
	if err := projects.PutProject(domain.Project{ID: project, Name: "Original Issue history", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}); err != nil {
		t.Fatal(err)
	}
	issues := &IssuesRepo{session: session, authority: qualifiedTable(keyspace, issueContentTable)}
	issue := domain.Issue{ID: issueID, ProjectID: project, Number: 1, Title: "Preserve original associations", Status: "todo",
		LatestTaskID: "history-task-32", CreatedAt: time.Now().UTC(), UpdatedAt: time.Now().UTC(), AssigneeUserID: owner.ID}
	payload, err := json.Marshal(issue)
	if err != nil {
		t.Fatal(err)
	}
	inserted, err := issues.commitIssue(ctx, scyllaIssueRecord{}, issue, payload, nil, false)
	if err != nil || !inserted {
		t.Fatalf("seed original Issue: %t, %v", inserted, err)
	}
	legacyRuns := versionedRunsRepo(session, keyspace, catalogNativeCheckpointVersion)
	queue := &FixedAdmissionQueue{session: session, table: qualifiedTable(keyspace, fixedAdmissionQueueTable), heldIndex: true}
	const settledBeforeUpgrade, totalHistory = 24, 33
	queued := make([]FixedAdmissionTicket, 0, totalHistory)
	for number := range totalHistory {
		run := scyllaRunFixture(project)
		run.Status, run.ExecutionContext.ResponsibleUserID = "queued", owner.ID
		run.ExecutionContext.IssueID, run.ExecutionContext.TaskID = issueID, fmt.Sprintf("history-task-%d", number)
		run.ExecutionContext.ExecutionRunnerID = fmt.Sprintf("original-history-runner-%d", number)
		dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: fmt.Sprintf("issue-history-%d", number), Fingerprint: fmt.Sprintf("fingerprint-%d", number)}
		if number == 1 {
			saved, created, err := legacyRuns.CreateDispatchedRunContext(ctx, run, dispatch)
			if err != nil || !created {
				t.Fatalf("create legacy no-ticket Run: %t, %v", created, err)
			}
			if cancelled, err := legacyRuns.CancelQueuedRun(saved.ID); err != nil || !cancelled {
				t.Fatalf("settle legacy no-ticket Run: %t, %v", cancelled, err)
			}
			queued = append(queued, FixedAdmissionTicket{RunID: saved.ID})
			continue
		}
		saved, created, err := legacyRuns.CreateFixedAdmissionRun(ctx, run, dispatch)
		if err != nil || !created {
			t.Fatalf("create v16 run %d: %t, %v", number, created, err)
		}
		ticket, err := queue.Enqueue(ctx, run.ExecutionContext.ExecutionRunnerID, saved.ID, admissionOperation(saved.ID, 1, "fixture-enqueue"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := legacyRuns.AttachFixedRunTicket(ctx, ticket); err != nil {
			t.Fatal(err)
		}
		if number < settledBeforeUpgrade {
			settleScyllaIssueFixtureRun(t, ctx, queue, legacyRuns, ticket)
		}
		queued = append(queued, ticket)
	}
	if err := legacyRuns.DeleteRun(queued[0].RunID); err != nil {
		t.Fatal(err)
	}
	readRunProof := func(id string) [32]byte {
		t.Helper()
		address, err := commandAddress(id)
		if err != nil {
			t.Fatal(err)
		}
		var raw []byte
		var version, written int64
		var operation gocql.UUID
		query := "SELECT run_payload,command_version,operation_id,writetime(run_payload) FROM " + legacyRuns.table + " WHERE command_id=?"
		if err := legacyRuns.query(ctx, query, address).Consistency(gocql.LocalSerial).Scan(&raw, &version, &operation, &written); err != nil {
			t.Fatal(err)
		}
		return sha256.Sum256(fmt.Appendf(raw, "|%d|%s|%d", version, operation, written))
	}
	deletedBefore, queuedBefore := readRunProof(queued[0].RunID), readRunProof(queued[32].RunID)
	step := plan[catalogIssueExecutionVersion-1]
	prepared, err := db.prepare(ctx, step)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
		t.Fatal(err)
	}
	if err := db.populateIssueExecutionHistory(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenRunsRepo(ctx, session, keyspace); err == nil {
		t.Fatal("new Run authority opened before the v17 receipt was applied")
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	upgraded, err := ApplyCatalog(ctx, peer, keyspace, false)
	if err != nil || upgraded.Version != len(plan) || len(upgraded.Pending) != 0 || !slices.Equal(upgraded.History[:before.Version], before.History) ||
		upgraded.History[before.Version].BatchID != prepared.batch {
		t.Fatalf("resume v17 and preserve migration receipts: %d, %v", upgraded.Version, err)
	}
	if deletedBefore != readRunProof(queued[0].RunID) || queuedBefore != readRunProof(queued[32].RunID) {
		t.Fatal("v17 changed the original deleted or queued Run authority")
	}
	beforeClose, found, err := issues.issueRecord(ctx, issueID, issueExecution)
	if err != nil || !found || beforeClose.executionLinks != totalHistory || beforeClose.executionPending != totalHistory-settledBeforeUpgrade {
		t.Fatalf("migration rewrote or omitted associations: links=%d pending=%d err=%v", beforeClose.executionLinks, beforeClose.executionPending, err)
	}
	readLink, found, err := issues.readIssueExecutionLink(ctx, issueID, issueExecutionHistoryKind, queued[0].RunID)
	if err != nil || !found || readLink.Fingerprint != "fingerprint-0" || readLink.DispatchKey != "issue-history-0" || readLink.TaskID != "history-task-0" {
		t.Fatalf("original deleted linkage was not retained: %+v, %v", readLink, err)
	}
	closure, runs := openScyllaIssueClosureFixture(t, ctx, peer, keyspace)
	ownerActor := issuestore.ClosureActor{ID: owner.ID, Name: owner.LoginName, Login: owner.LoginName}
	viewerActor := issuestore.ClosureActor{ID: viewer.ID, Name: viewerLogin, Login: viewerLogin, PlatformAdmin: true}
	if _, err := closure.CloseExecutionIssue(ctx, issueID, project, viewerActor); !errors.Is(err, issuestore.ErrIssueEditForbidden) {
		t.Fatalf("viewer or supplied admin flag granted close: %v", err)
	}
	if _, err := closure.CloseExecutionIssue(ctx, issueID, project, ownerActor); !errors.Is(err, issuestore.ErrIssueCloseBusy) {
		t.Fatalf("queued linked runs did not hold close: %v", err)
	}
	newRun := scyllaRunFixture(project)
	newRun.ExecutionContext.IssueID, newRun.ExecutionContext.TaskID = issueID, "unsanctioned-task"
	if _, _, err := runs.CreateDispatchedRunContext(ctx, newRun, runstore.Dispatch{ProjectID: project, DispatchKey: "unsanctioned", Fingerprint: "fu"}); !errors.Is(err, runstore.ErrRunDispatchRequired) {
		t.Fatalf("generic v17 command accepted a linked Issue: %v", err)
	}
	for _, ticket := range queued[settledBeforeUpgrade:] {
		settleScyllaIssueFixtureRun(t, ctx, queue, runs, ticket)
	}
	closed, err := closure.CloseExecutionIssue(ctx, issueID, project, ownerActor)
	if err != nil || closed.Status != "closed" || closed.CloseSource != "manual" || closed.AutomationState != "ignored" ||
		closed.CompletedAt.IsZero() || len(closed.Operations) != 1 || closed.Operations[0].ActorUserID != owner.ID {
		t.Fatalf("33 original settled runs did not permit one manual close: status=%q audit=%d err=%v", closed.Status, len(closed.Operations), err)
	}
	afterClose, _, err := issues.issueRecord(ctx, issueID, issueExecution)
	if err != nil || afterClose.executionPending != 0 || afterClose.executionLinks != totalHistory {
		t.Fatalf("settling pending pages lost the retained history: links=%d pending=%d err=%v", afterClose.executionLinks, afterClose.executionPending, err)
	}
	closedAgain, err := closure.CloseExecutionIssue(ctx, issueID, project, ownerActor)
	if err != nil || !slices.Equal(closed.Operations, closedAgain.Operations) {
		t.Fatalf("repeat close appended another audit operation: %v", err)
	}
	reopened, err := closure.ReopenExecutionIssue(ctx, issueID, project, ownerActor)
	if err != nil || reopened.Status != "todo" || reopened.CloseSource != "" || !reopened.CompletedAt.IsZero() || len(reopened.Operations) != 2 {
		t.Fatalf("reopen did not preserve original history and audit: status=%q err=%v", reopened.Status, err)
	}
	if _, err := runs.RunForDispatch(project, "issue-history-0", "fingerprint-0"); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("original deleted replay changed after Issue closure: %v", err)
	}
}

func settleScyllaIssueFixtureRun(t *testing.T, ctx context.Context, queue *FixedAdmissionQueue, runs *RunsRepo, ticket FixedAdmissionTicket) {
	t.Helper()
	rejected, err := queue.Reject(ctx, ticket, admissionOperation(ticket.RunID, ticket.Epoch, "fixture-reject"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := runs.SettleFixedRunAdmission(ctx, rejected, "Disposable rejected admission"); err != nil {
		t.Fatal(err)
	}
}

func openScyllaIssueClosureFixture(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) (issuestore.Closure, *RunsRepo) {
	t.Helper()
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := OpenIssuesRepo(ctx, session, keyspace, projects, accounts)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	tasks := &RunnerTasksRepo{session: session, authority: qualifiedTable(keyspace, taskAuthorityTable), byRun: qualifiedTable(keyspace, taskByRunTable)}
	closure, err := NewIssueExecutionClosure(issues, runs, tasks)
	if err != nil {
		t.Fatal(err)
	}
	return closure, runs
}
