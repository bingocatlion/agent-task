// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessNativeProjectEvidenceRequiresEverySettledIssue(t *testing.T) {
	f := testScyllaIssueDispatches(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f.ctx = ctx
	session := f.first.runs.session
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	const firstID, secondID = "project-evidence-first", "project-evidence-second"
	f.seedIssue(t, firstID)

	directory, err := ApplyBusinessDomainCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, directory, catalogMySQLIssueDispatchVersion, err)
	assignments, err := ApplyBusinessDomainAssignmentCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, assignments, directory.Version+1, err)
	projects, err := ApplyBusinessReportProjectCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, projects, assignments.Version+1, err)
	issues, err := ApplyBusinessReportIssueCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, issues, projects.Version+1, err)

	f.left.issues = openBusinessReportIssueFixture(t, ctx, session, keyspace)
	peer := f.peer.runs.session
	f.right.issues = openBusinessReportIssueFixture(t, ctx, peer, keyspace)
	f.seedIssue(t, secondID)
	writer, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const businessDomain = "native-project-evidence"
	if err := writer.domains.PutBusinessDomain(domain.BusinessDomain{ID: businessDomain, Name: "Native project", Active: true, ViewerIDs: []int64{f.actor}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.SetProjectBusinessDomain(ctx, BusinessDomainAssignmentRequest{ProjectID: f.project.ID, TargetID: businessDomain,
		ActorID: f.owner, OwnerOnly: true, OperationID: "e71d0000-0000-4000-8000-000000000002"}); err != nil {
		t.Fatal(err)
	}
	scopes, err := OpenBusinessReportScopesRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	native, err := NewBusinessNativeIssueEvidenceRepo(scopes, f.right.issues, f.peer.runs, f.right.tasks, f.peer.queue)
	if err != nil {
		t.Fatal(err)
	}
	repo, err := NewBusinessNativeProjectEvidenceRepo(native)
	if err != nil {
		t.Fatal(err)
	}
	actor, found, err := f.right.issues.accounts.Identity(f.actor)
	if err != nil || !found {
		t.Fatalf("fixture actor missing: %t %v", found, err)
	}
	viewer := projectstore.BusinessReportActor{UserID: actor.ID, LoginName: actor.LoginName}
	read := func() (BusinessNativeProjectEvidence, error) {
		return repo.ReadBusinessNativeProjectEvidence(ctx, businessDomain, viewer, f.project.ID)
	}
	expectUnavailable := func(reason error) {
		t.Helper()
		out, err := read()
		if !errors.Is(err, errBusinessNativeProjectUnavailable) || !errors.Is(err, reason) || out.ProjectID != "" || out.Issues != nil {
			t.Fatalf("project returned partial evidence, count=%d err=%v", len(out.Issues), err)
		}
	}
	create := func(id, key string) domain.Run {
		t.Helper()
		command, draft := f.prepareFixtureDispatch(t, id, key, "primary", f.actor)
		draft.Events = []domain.RunEvent{{ID: key + "-queued", Type: "run.queued", Timestamp: time.Now().UTC()}}
		created, err := f.left.CreateIssueDispatchedRun(ctx, command, draft)
		if err != nil {
			t.Fatal(err)
		}
		return created.Run
	}
	settle := func(id string, run domain.Run) {
		t.Helper()
		settleScyllaIssueFixtureRun(t, ctx, f.peer.queue, f.peer.runs, f.ticket(t, run, FixedAdmissionQueued))
		f.reconcileFixtureIssue(t, id)
	}
	first := create(firstID, "project-evidence-run-a")
	settle(firstID, first)
	second := create(secondID, "project-evidence-run-b")
	expectUnavailable(errBusinessNativeIssueUnavailable)
	settle(secondID, second)

	out, err := read()
	if err != nil || out.ProjectID != f.project.ID || len(out.Issues) != 2 {
		t.Fatalf("could not prove both Issue histories, count=%d err=%v", len(out.Issues), err)
	}
	for i, expected := range []struct{ issue, run string }{{firstID, first.ID}, {secondID, second.ID}} {
		issue := out.Issues[i]
		if issue.Issue.ID != expected.issue || issue.Issue.ProjectID != f.project.ID || issue.IssueRevision <= 0 ||
			len(issue.Attempts) != 1 || issue.Attempts[0].Run.ID != expected.run ||
			issue.Attempts[0].SettlementStatus != FixedAdmissionRejected ||
			issue.Attempts[0].Run.ExecutionContext.ExecutionRunnerID != coordinatorRunner {
			t.Fatalf("wrong Issue, Run or settlement at position %d", i)
		}
	}
	const foreign = "native-evidence-foreign"
	if err := f.left.issues.projects.PutProject(domain.Project{ID: foreign, Name: foreign, OwnerID: f.owner}); err != nil {
		t.Fatal(err)
	}
	if result, err := repo.ReadBusinessNativeProjectEvidence(ctx, businessDomain, viewer, foreign); !errors.Is(err, errBusinessReportDenied) ||
		result.ProjectID != "" || result.Issues != nil {
		t.Fatalf("same account could read an unrelated project: %+v %v", result, err)
	}

	before, err := repo.readScopedProject(ctx, f.project.ID)
	if err != nil {
		t.Fatal(err)
	}
	const entrant = "project-evidence-new-entry"
	f.seedIssue(t, entrant)
	if err := repo.revalidateScopedProject(ctx, f.project.ID, before); !errors.Is(err, errBusinessNativeProjectUnavailable) {
		t.Fatalf("new Issue did not invalidate the previous complete witness: %v", err)
	}

	// Leave the Issue's authoritative link count intact while losing one
	// historical link. The settled evidence for the other Issue cannot escape.
	query := "DELETE FROM " + f.left.issues.authority + " WHERE issue_id=? AND kind=? AND entry_id=?"
	if err := session.QueryWithContext(ctx, query, secondID, issueExecutionHistoryKind, second.ID).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	expectUnavailable(errBusinessNativeIssueUnavailable)

	// Reject an oversized bucket before loading candidates. A report cannot
	// use the first page of a project whose full witness exceeds its budget.
	ledger := f.left.issues.reportCatalog.bucket(f.project.ID, businessReportIssueBucket(firstID))
	query = "UPDATE " + ledger.table + " SET entry_count=? WHERE scope=? AND entry_kind=? AND issue_id=?"
	if err := session.QueryWithContext(ctx, query, int64(businessNativeProjectMaxCandidates+1), ledger.key,
		businessReportProjectLedger, businessReportProjectCountKey).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	expectUnavailable(errBusinessNativeProjectLimit)
}
