// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessNativeIssueEvidenceIncludesSettledOriginalAttempts(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	session := f.first.runs.session
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	directory, err := ApplyBusinessDomainCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, directory, catalogMySQLIssueDispatchVersion, err)
	assignments, err := ApplyBusinessDomainAssignmentCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, assignments, directory.Version+1, err)
	writer, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const businessDomain = "native-issue-example"
	if err := writer.domains.PutBusinessDomain(domain.BusinessDomain{ID: businessDomain, Name: "Native Issue", Active: true, ViewerIDs: []int64{f.actor}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.SetProjectBusinessDomain(ctx, BusinessDomainAssignmentRequest{ProjectID: f.project.ID, TargetID: businessDomain, ActorID: f.owner,
		OwnerOnly: true, OperationID: "e71d0000-0000-4000-8000-000000000001"}); err != nil {
		t.Fatal(err)
	}
	scopes, err := OpenBusinessReportScopesRepo(ctx, f.peer.runs.session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := NewBusinessNativeIssueEvidenceRepo(scopes, f.right.issues, f.peer.runs, f.right.tasks, f.peer.queue)
	if err != nil {
		t.Fatal(err)
	}
	actor, found, err := f.right.issues.accounts.Identity(f.actor)
	if err != nil || !found {
		t.Fatalf("fixture actor missing: %t %v", found, err)
	}
	viewer := projectstore.BusinessReportActor{UserID: actor.ID, LoginName: actor.LoginName}
	const issueID = "business-native-issue"
	f.seedIssue(t, issueID)
	command, draft := f.prepareFixtureDispatch(t, issueID, "original-attempt", "primary", f.actor)
	draft.Events = []domain.RunEvent{{ID: "original-queued", Type: "run.queued", Message: "Disposable queue details", Timestamp: time.Now().UTC()}}
	first, err := f.left.CreateIssueDispatchedRun(ctx, command, draft)
	if err != nil {
		t.Fatal(err)
	}
	if result, err := reader.ReadBusinessNativeIssueEvidence(ctx, businessDomain, viewer, f.project.ID, issueID); !errors.Is(err, errBusinessNativeIssueUnavailable) || len(result.Attempts) != 0 {
		t.Fatalf("an outstanding attempt was returned as settled: %+v %v", result, err)
	}
	settleScyllaIssueFixtureRun(t, ctx, f.peer.queue, f.peer.runs, f.ticket(t, first.Run, FixedAdmissionQueued))
	f.reconcileFixtureIssue(t, issueID)
	rerun, rerunDraft := f.prepareFixtureDispatch(t, issueID, "second-attempt", "rerun", f.actor)
	rerunDraft.Events = []domain.RunEvent{{ID: "rerun-queued", Type: "run.queued", Message: "Disposable queue details", Timestamp: time.Now().UTC()}}
	second, err := f.left.CreateIssueDispatchedRun(ctx, rerun, rerunDraft)
	if err != nil {
		t.Fatal(err)
	}
	settleScyllaIssueFixtureRun(t, ctx, f.peer.queue, f.peer.runs, f.ticket(t, second.Run, FixedAdmissionQueued))
	f.reconcileFixtureIssue(t, issueID)

	result, err := reader.ReadBusinessNativeIssueEvidence(ctx, businessDomain, viewer, f.project.ID, issueID)
	if err != nil || result.Issue.ID != issueID || result.IssueRevision <= 0 || len(result.Attempts) != 2 {
		t.Fatalf("could not prove both native Issue attempts: count=%d revision=%d err=%v", len(result.Attempts), result.IssueRevision, err)
	}
	window := first.Run.CreatedAt.Add(time.Nanosecond)
	if !slices.ContainsFunc(result.Attempts, func(attempt BusinessNativeIssueAttempt) bool {
		return attempt.Run.ID == first.Run.ID && attempt.Run.CreatedAt.Before(window)
	}) || !slices.ContainsFunc(result.Attempts, func(attempt BusinessNativeIssueAttempt) bool { return attempt.Run.ID == second.Run.ID }) {
		t.Fatal("later rerun excluded the original pre-window attempt")
	}
	for _, attempt := range result.Attempts {
		if attempt.SettlementStatus != FixedAdmissionRejected || attempt.SettlementVersion <= 0 || attempt.RunVersion <= 0 ||
			attempt.Run.ExecutionContext.ExecutionRunnerID != coordinatorRunner || attempt.Run.Status != "failed" ||
			attempt.Run.Input != "" || len(attempt.Run.Artifacts) != 0 || len(attempt.RunnerTasks) != 0 {
			t.Fatalf("unexpected native attribution or report projection for %q", attempt.Run.ID)
		}
		if len(attempt.Run.Events) == 0 || attempt.Run.Events[0].Type != "run.queued" ||
			attempt.Run.Events[0].RunID != attempt.Run.ID || attempt.Run.Events[0].Message != "" || attempt.Run.Events[0].Timestamp.IsZero() {
			t.Fatalf("queued event was omitted, undated or leaked its details for %q", attempt.Run.ID)
		}
	}

	// Simulate a missing projection row while retaining the authoritative
	// Issue head count. Downstream readers must not treat one surviving row
	// as the complete history or substitute a zero attempt result.
	query := "DELETE FROM " + f.left.issues.authority + " WHERE issue_id=? AND kind=? AND entry_id=?"
	if err := session.QueryWithContext(ctx, query, issueID, issueExecutionHistoryKind, first.Run.ID).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if result, err := reader.ReadBusinessNativeIssueEvidence(ctx, businessDomain, viewer, f.project.ID, issueID); !errors.Is(err, errBusinessNativeIssueUnavailable) || len(result.Attempts) != 0 {
		t.Fatalf("missing original attempt yielded partial evidence: count=%d err=%v", len(result.Attempts), err)
	}
}

func TestScyllaBusinessNativeIssueRejectsChangedRunnerTaskProof(t *testing.T) {
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	result := fixedNativeScriptResult{RunnerAttempt: 2, TaskVersion: 5, TaskOperation: op, EventCursor: 7}
	proof := businessNativeTaskProof{id: "task", runner: "runner", node: "node", version: result.TaskVersion,
		operation: result.TaskOperation, script: &result}
	valid := scyllaTaskRow{id: "task", runner: "runner", run: "run", node: "node", status: domain.RunnerTaskSuccess,
		attempt: 2, version: 5, operation: op, eventCursor: 7, completed: 30}
	if !proof.matches("run", valid) {
		t.Fatal("exact task proof failed")
	}
	for _, mutate := range []func(*scyllaTaskRow){
		func(row *scyllaTaskRow) { row.runner = "different" },
		func(row *scyllaTaskRow) { row.version++ },
		func(row *scyllaTaskRow) { row.eventCursor++ },
		func(row *scyllaTaskRow) { row.leaseExpired = true },
	} {
		bad := valid
		mutate(&bad)
		if proof.matches("run", bad) {
			t.Fatal("changed Runner authority retained the settlement proof")
		}
	}
}
