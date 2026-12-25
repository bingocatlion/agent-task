// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessNativeMRRequiresCompleteDeliveryEvidence(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	f := testScyllaIssueDispatchesWithReplication(t, true, replication)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	f.ctx = ctx
	session, peer := f.first.runs.session, f.peer.runs.session
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	base, err := AuditCatalog(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
		ApplyBusinessDomainCatalog, ApplyBusinessDomainAssignmentCatalog, ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
		ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
		ApplyInsightManagementCatalog, ApplyNativeMRObservationsCatalog, ApplyNativeMRDiscoveryCatalog,
	} {
		next, err := apply(ctx, session, keyspace)
		assertScyllaCatalogInstalled(t, next, base.Version+1, err)
		base = next
	}
	f.left.issues = openBusinessReportIssueFixture(t, ctx, session, keyspace)
	f.right.issues = openBusinessReportIssueFixture(t, ctx, peer, keyspace)
	left, right, repos, leftBlobs, rightBlobs := nativeMRFixtureRepos(t, f, keyspace)
	evidence, err := NewBusinessNativeMREvidenceRepo(right)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := OpenBusinessDomainAssignmentsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const businessDomain = "native-mr-evidence"
	if err := writer.domains.PutBusinessDomain(domain.BusinessDomain{ID: businessDomain, Name: "Native MR evidence", Active: true, ViewerIDs: []int64{f.actor}}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.SetProjectBusinessDomain(ctx, BusinessDomainAssignmentRequest{ProjectID: f.project.ID, TargetID: businessDomain,
		ActorID: f.owner, OwnerOnly: true, OperationID: "e71d0000-0000-4000-8000-000000000003"}); err != nil {
		t.Fatal(err)
	}
	const foreign = "native-mr-foreign"
	if err := f.left.issues.projects.PutProject(domain.Project{ID: foreign, Name: foreign, OwnerID: f.owner}); err != nil {
		t.Fatal(err)
	}
	const secondProject = "native-mr-second-project"
	if err := f.left.issues.projects.PutProject(domain.Project{ID: secondProject, Name: "Second native MR project", OwnerID: f.owner}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.SetProjectBusinessDomain(ctx, BusinessDomainAssignmentRequest{ProjectID: secondProject, TargetID: businessDomain,
		ActorID: f.owner, OwnerOnly: true, OperationID: "e71d0000-0000-4000-8000-000000000004"}); err != nil {
		t.Fatal(err)
	}
	actor, found, err := f.right.issues.accounts.Identity(f.actor)
	if err != nil || !found {
		t.Fatalf("fixture viewer missing: %t %v", found, err)
	}
	viewer := projectstore.BusinessReportActor{UserID: actor.ID, LoginName: actor.LoginName}
	read := func(projectID string) (BusinessNativeMREvidence, error) {
		return evidence.ReadBusinessNativeMREvidence(ctx, businessDomain, viewer, projectID)
	}
	if out, err := read(f.project.ID); err != nil || len(out.Scope.Projects) != 1 || out.Delivery.States == nil || len(out.Delivery.States) != 0 {
		t.Fatalf("an empty authoritative Issue roster did not prove empty native delivery: %v", err)
	}
	if out, err := read(foreign); !errors.Is(err, errBusinessReportDenied) || out.Delivery.States != nil {
		t.Fatalf("domain viewer gained evidence for a foreign project: %v", err)
	}
	lexicalOwner := projectstore.BusinessReportActor{UserID: f.owner, LoginName: viewer.LoginName}
	if out, err := evidence.ReadBusinessNativeMREvidence(ctx, businessDomain, lexicalOwner, ""); !errors.Is(err, errBusinessReportDenied) || out.Delivery.States != nil {
		t.Fatalf("mismatched actor identity gained native MR evidence: %v", err)
	}
	repoActor := repositorystore.Actor{UserID: f.owner}
	makeRepo := func(id string) domain.Repository {
		t.Helper()
		repository, err := repos.SaveRepository(ctx, domain.Repository{ID: id, ProjectID: f.project.ID, Provider: domain.RepositoryProviderHTTPS,
			Name: id, CloneURL: "https://github.com/native-mr/" + id + ".git", DefaultBranch: "main"}, domain.Repository{}, repoActor)
		if err != nil {
			t.Fatal(err)
		}
		return repository
	}
	repository, additional := makeRepo("disposable"), makeRepo("companion")
	const reviewURL = "https://github.com/native-mr/disposable/pull/12"
	input := settleNativeMRFixtureRun(t, f, repository, leftBlobs, rightBlobs, reviewURL)
	expectUnavailable := func(reason error, stage string) {
		t.Helper()
		out, err := read("")
		if !errors.Is(err, errBusinessNativeMRUnavailable) || reason != nil && !errors.Is(err, reason) ||
			out.Delivery.States != nil || out.Delivery.Runs != nil || out.Delivery.Issues != nil {
			logNativeMRFailureStage(t, err)
			t.Fatalf("incomplete delivery evidence produced a partial input: %v", err)
		}
		if stage != "" {
			var proof nativeMRProofError
			if !errors.As(err, &proof) || proof.stage != stage {
				logNativeMRFailureStage(t, err)
				t.Fatalf("expected the exact provider proof refusal at %s", stage)
			}
		}
	}
	expectUnavailable(errNativeMRUnavailable, "receipt_missing")
	poll, err := left.PrepareNativeMRPoll(ctx, input)
	if err != nil {
		logNativeMRFailureStage(t, err)
		t.Fatal(err)
	}
	clock := time.Now().UTC()
	merged := deliverystore.MRObservation{State: "merged", Target: "main", CheckedAt: clock, MergedAt: clock}
	if err := left.RecordNativeMRObservation(ctx, poll, poll.Remote(), poll.Claim().WorkBranch, merged); err != nil {
		t.Fatal(err)
	}
	proved, err := read("")
	if err != nil || len(proved.Scope.Projects) != 2 || len(proved.Delivery.States) != 1 || len(proved.Delivery.Runs) != 1 || len(proved.Delivery.Issues) != 1 ||
		len(proved.Delivery.Refs[input.RunID]) != 1 || proved.Delivery.Refs[input.RunID][0].URL != reviewURL ||
		!proved.Delivery.States[0].MergedAt.Equal(clock) || proved.Delivery.States[0].IssueID != input.IssueID {
		logNativeMRFailureStage(t, err)
		t.Fatalf("complete domain lost original Run, Issue, provider or merge clock evidence: %v", err)
	}
	aggregate := analyticsreport.BusinessDeliveryInput{Projects: proved.Scope.Projects, Domains: proved.Scope.Domains,
		Evidence: proved.Delivery, Filter: domain.AnalyticsFilter{ProjectIDs: []string{f.project.ID, secondProject}, From: clock, To: clock.Add(time.Hour)}}
	var summary domain.BusinessDomainReport
	if err := aggregate.PopulateDelivery(&summary); err != nil || summary.DeliveryMetrics.MergedMRs != 1 ||
		len(summary.BusinessDomains) != 1 || summary.BusinessDomains[0].DeliveryMetrics.MergedMRs != 1 {
		t.Fatalf("shared report did not count the proved merge at the inclusive window boundary: %v", err)
	}

	candidates := f.left.issues.nativeMRCandidates
	applyInsightRosterFixtureCAS(t, ctx, session, "DELETE FROM "+candidates.table+" WHERE bucket=? AND run_id=? IF EXISTS",
		nativeMRCandidateBucket(input.RunID), input.RunID)
	expectUnavailable(gocql.ErrNotFound, "")
	if err := candidates.stage(ctx, input); err != nil {
		t.Fatal(err)
	}
	const externalIssue = "native-mr-issue-without-source"
	if err := f.left.issues.PutIssueForScope(ctx, domain.Issue{ID: externalIssue, ProjectID: secondProject, Title: externalIssue, Status: "todo",
		DeliveryMRURL: "https://github.com/native-mr/disposable/pull/14", DeliveryMRState: "opened"}, "", false); err != nil {
		t.Fatal(err)
	}
	expectUnavailable(errBusinessNativeMRUnlinked, "")
	if _, err := f.left.issues.PatchIssue(externalIssue, func(issue *domain.Issue) error { issue.SetDeliveryMRs(nil); return nil }); err != nil {
		t.Fatal(err)
	}
	budget := businessNativeProjectBudget{attempts: businessNativeProjectMaxAttempts}
	data := analyticsreport.DeliveryEvidence{Events: map[string][]domain.RunEvent{}, Refs: map[string][]domain.DeliveryMR{}}
	seen := make(map[domain.MRDeliveryKey]struct{})
	before, err := evidence.readProject(ctx, f.project.ID, &budget, &data, seen)
	if err != nil {
		t.Fatal(err)
	}
	peerBefore, err := evidence.readProject(ctx, secondProject, &budget, &data, seen)
	if err != nil {
		t.Fatal(err)
	}
	current, err := left.PrepareNativeMRPoll(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	merged.CheckedAt = clock.Add(time.Second)
	if err := left.RecordNativeMRObservation(ctx, current, current.Remote(), current.Claim().WorkBranch, merged); err != nil {
		t.Fatal(err)
	}
	var changed nativeMRProofError
	if err := evidence.revalidateProjects(ctx, []businessNativeMRProjectRead{peerBefore, before}); !errors.As(err, &changed) || changed.stage != "receipt_recheck" {
		t.Fatalf("a provider receipt replacement escaped the report read barrier: %v", err)
	}
	publication := evidence.projects.native.runs.mySQLRunPublications
	applyInsightRosterFixtureCAS(t, ctx, session, "INSERT INTO "+publication+" (project_id,batch_id) VALUES (?,?) IF NOT EXISTS",
		f.project.ID, gocql.TimeUUID())
	expectUnavailable(errBusinessNativeMRImported, "")
	applyInsightRosterFixtureCAS(t, ctx, session, "DELETE FROM "+publication+" WHERE project_id=? IF EXISTS", f.project.ID)

	// A new directory version invalidates the historical receipt even when
	// the remapped repository keeps the same provider URL.
	changedRepo := repository
	changedRepo.Name = "Renamed repository"
	if _, err := repos.SaveRepository(ctx, changedRepo, repository, repoActor); err != nil {
		t.Fatal(err)
	}
	expectUnavailable(errNativeMRUnavailable, "receipt_stale")
	current, err = left.PrepareNativeMRPoll(ctx, input)
	if err != nil {
		logNativeMRFailureStage(t, err)
		t.Fatal(err)
	}
	merged.CheckedAt = clock.Add(2 * time.Second)
	if err := left.RecordNativeMRObservation(ctx, current, current.Remote(), current.Claim().WorkBranch, merged); err != nil {
		t.Fatal(err)
	}
	if _, err := read(""); err != nil {
		t.Fatalf("a verified fresh observation did not restore the original binding: %v", err)
	}

	command, draft := prepareNativeMRFixtureDispatch(t, f, changedRepo, "native-mr-multiple-checkouts", "multiple-checkout-attempt")
	draft.Repositories = append(draft.Repositories, domain.RepositoryContext{RepositoryID: additional.ID, Name: additional.Name,
		Provider: additional.Provider, CloneURL: additional.CloneURL, DefaultBranch: "main", BaseBranch: "main",
		WorkBranch: "companion-work", WorkspaceDir: "companion"})
	settleNativeMRFixtureDraft(t, f, command, draft, leftBlobs, rightBlobs, "https://github.com/native-mr/disposable/pull/13")
	expectUnavailable(errBusinessNativeMRUnsupported, "")
}
