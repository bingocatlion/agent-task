// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/analyticsreport"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/insightstore"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

func TestScyllaBusinessReportPreservesFrozenMetricPhases(t *testing.T) {
	start := time.Date(2026, time.May, 1, 12, 0, 0, 0, time.UTC)
	end := start.Add(9 * time.Second)
	issue := domain.Issue{ID: "metric-issue", ProjectID: "metric-project", Title: "Phase proof"}
	workflow := domain.WorkflowDefinition{ID: "metric-workflow", ProjectID: issue.ProjectID, Tags: []string{"generic-product"},
		Revision: 3, PublishedRevision: 3, Nodes: []domain.WorkflowNode{
			{ID: "first", Type: "agent", Name: "Brief", TaskPrompt: "private fixture prompt"},
			{ID: "second", Type: "agent", Name: "Work", MetricStage: "development", TaskPrompt: "private fixture prompt"},
			{ID: "third", Type: "agent", Name: "Check", MetricStage: "testing", TaskPrompt: "private fixture prompt"},
		}}
	run := domain.Run{ID: "metric-run", WorkflowID: workflow.ID, WorkflowSnapshot: workflow,
		CreatedAt: start, UpdatedAt: end, Status: "succeeded", Input: "private fixture input",
		ExecutionContext: domain.TelemetryContext{ProjectID: issue.ProjectID, IssueID: issue.ID},
		Nodes: map[string]*domain.NodeRun{
			"first":  {NodeID: "first", Status: "succeeded", StartedAt: start, FinishedAt: start.Add(2 * time.Second)},
			"second": {NodeID: "second", Status: "succeeded", StartedAt: start.Add(2 * time.Second), FinishedAt: start.Add(6 * time.Second)},
			"third":  {NodeID: "third", Status: "succeeded", StartedAt: start.Add(6 * time.Second), FinishedAt: end},
		}}
	projected, err := projectBusinessNativeRun(run, end)
	if err != nil {
		t.Fatal(err)
	}
	if projected.Input != "" || !slices.EqualFunc(projected.WorkflowSnapshot.Nodes, workflow.Nodes, func(got, original domain.WorkflowNode) bool {
		return got.ID == original.ID && got.Name == original.Name && got.Type == original.Type &&
			got.MetricStage == original.MetricStage && got.TaskPrompt == ""
	}) {
		t.Fatal("Scylla report evidence dropped metric metadata or retained private workflow content")
	}
	if projected.WorkflowSnapshot.Revision != workflow.Revision || projected.WorkflowSnapshot.SOPLane != domain.SOPLaneProduct {
		t.Fatal("Scylla report evidence lost the frozen revision or inferred lane")
	}
	rows, _ := analyticsreport.BuildDeliveries(end, []domain.Run{projected}, nil, map[string]domain.Issue{issue.ID: issue}, nil, nil)
	if len(rows) != 1 || rows[0].ClarificationDurationMs != 2000 || rows[0].DevelopmentDurationMs != 4000 ||
		rows[0].TestDurationMs != 3000 || rows[0].UnclassifiedPhaseNodes != 0 {
		t.Fatalf("Scylla report phase attribution did not use the frozen workflow: %+v", rows)
	}
	if len(rows[0].PhaseEvidence) != 3 || rows[0].PhaseSamples.Inferred != 1 {
		t.Fatalf("Scylla report confused inferred and explicit phase samples: %+v", rows[0].PhaseEvidence)
	}
}

func TestScyllaExecutionBusinessReportEvidenceSealsRunMRAndInsight(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	f := testScyllaIssueDispatchesWithReplication(t, false, replication)
	ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
	defer cancel()
	f.ctx = ctx
	session, peer := f.first.runs.session, f.peer.runs.session
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
		ApplyBusinessDomainCatalog, ApplyBusinessDomainAssignmentCatalog, ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
		ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
		ApplyInsightManagementCatalog, ApplyNativeMRObservationsCatalog, ApplyNativeMRDiscoveryCatalog, ApplyBusinessReportRunCatalog,
	} {
		if _, err := apply(ctx, session, keyspace); err != nil {
			t.Fatal(err)
		}
	}
	open := func(instance *FixedAdmissionCoordinator, previous *IssueDispatches) (*FixedAdmissionCoordinator, *IssueDispatches) {
		t.Helper()
		session := instance.runs.session
		runs, err := OpenRunsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		coordinator, err := OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, instance.runners)
		if err != nil {
			t.Fatal(err)
		}
		issues := openBusinessReportIssueFixture(t, ctx, session, keyspace)
		dispatches, err := NewIssueDispatches(issues, coordinator, previous.tasks, nil)
		if err != nil {
			t.Fatal(err)
		}
		return coordinator, dispatches
	}
	f.first, f.left = open(f.first, f.left)
	f.peer, f.right = open(f.peer, f.right)
	leftMR, rightMR, repositories, leftBlobs, rightBlobs := nativeMRFixtureRepos(t, f, keyspace)
	writer := openInsightWriteFixture(t, ctx, session, keyspace)
	management, err := OpenInsightManagementRepo(ctx, session, keyspace, writer.sources)
	if err != nil {
		t.Fatal(err)
	}
	const sourceID = "project-report-source"
	hash := insightPayloadDigest([]byte(sourceID))
	owner := projectstore.BusinessReportActor{UserID: f.owner, LoginName: "fixed-admission-owner"}
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := management.CreateInsightSourceForActor(ctx, insightstore.ManagementActor{UserID: owner.UserID, LoginName: owner.LoginName},
		domain.InsightSource{ID: sourceID, ProjectID: f.project.ID, Name: sourceID, CreatedAt: now, ExpiresAt: now.Add(time.Hour),
			UserMappings: map[string]int64{"owner": owner.UserID}}, hash); err != nil {
		t.Fatal(err)
	}
	commitInsight := func(id string, finished time.Time) {
		t.Helper()
		value := domain.InsightExecution{ID: id, ExternalExecutionID: "external-" + id, ExternalUserID: "owner", Type: "workflow_execution",
			Workflow: domain.InsightWorkflow{ID: "fixture", Name: "Project report"}, StartedAt: finished.Add(-time.Minute),
			FinishedAt: finished, Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "fixture", Model: "test", InputTokens: 3, CostStatus: "unknown"}}}
		if replay, err := writer.CommitInsightExecution(ctx, sourceID, hash, value); err != nil || replay {
			t.Fatalf("record Insight report observation: %v", err)
		}
	}
	commitInsight("report-original", now)
	standalone := settleReportStandaloneFixture(t, f, leftBlobs, rightBlobs)
	proposal, dispatch := projectAutoProposal("report-unstarted-auto", f.actor, true)
	proposal.Events = []domain.RunEvent{{ID: "report-auto-queued", Type: "run.queued", Timestamp: time.Now().UTC()}}
	auto, created, err := f.first.Submit(ctx, proposal, dispatch)
	if err != nil || !created {
		t.Fatalf("submit project-auto Run: %v", err)
	}
	if cancelled, err := f.first.CancelUnstarted(ctx, auto.ID); err != nil || cancelled.Status != "cancelled" {
		t.Fatalf("cancel project-auto before placement: %v", err)
	}
	const abandonedKey = "report-autoplacement-recovery"
	ghost, ghostDispatch := projectAutoProposal(abandonedKey, f.actor, true)
	ghost.ID, err = RunIDForDispatch(f.project.ID, abandonedKey)
	if err != nil {
		t.Fatal(err)
	}
	ghost.QueueEnteredAt = time.Now().Add(-3 * projectAutoStageWindow)
	if err := f.first.runs.stageProjectAutoCandidate(ctx, ghost, ghostDispatch.DispatchKey); err != nil {
		t.Fatal(err)
	}
	if _, found, err := f.first.runs.readProjectAutoCandidate(ctx, projectAutoCandidate{projectID: ghostDispatch.ProjectID,
		dispatchKey: ghostDispatch.DispatchKey, runID: ghost.ID, queuedNS: ghost.QueueEnteredAt.UnixNano()}); err != nil || found {
		t.Fatal(err)
	}
	if command, err := f.peer.runs.readDispatchCommand(ctx, f.project.ID, abandonedKey); err != nil || command.state != commandAbandoned {
		t.Fatalf("recovery did not persist the abandoned command: %v", err)
	}
	const repoID = "projection-repository"
	const reviewURL = "https://github.com/native-mr/projection/pull/34"
	repository, err := repositories.SaveRepository(ctx, domain.Repository{ID: repoID, ProjectID: f.project.ID,
		Name: "Projection repository", CloneURL: "https://github.com/native-mr/projection.git", Provider: domain.RepositoryProviderHTTPS,
		DefaultBranch: "main"}, domain.Repository{}, repositorystore.Actor{UserID: owner.UserID})
	if err != nil {
		t.Fatal(err)
	}
	mr := settleNativeMRFixtureRun(t, f, repository, leftBlobs, rightBlobs, reviewURL)
	catalog, err := OpenBusinessReportRunCatalogRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	mrs, err := NewBusinessNativeMREvidenceRepo(rightMR)
	if err != nil {
		t.Fatal(err)
	}
	history, err := NewInsightProjectHistoryRepo(openInsightWriteFixture(t, ctx, peer, keyspace), catalog.scopes)
	if err != nil {
		t.Fatal(err)
	}
	external, err := NewBusinessInsightEvidenceRepo(history)
	if err != nil {
		t.Fatal(err)
	}
	evidence, err := NewBusinessReportExecutionEvidenceRepo(catalog, mrs, external)
	if err != nil {
		t.Fatal(err)
	}
	filter := domain.AnalyticsFilter{From: now, To: now.Add(time.Hour)}
	read := func() (BusinessReportExecutionEvidence, error) {
		return evidence.ReadBusinessReportExecutionEvidence(ctx, "unclassified", filter, owner)
	}
	wrongActor := projectstore.BusinessReportActor{UserID: f.actor, LoginName: owner.LoginName}
	if out, err := evidence.ReadBusinessReportExecutionEvidence(ctx, "unclassified", filter, wrongActor); !errors.Is(err, errBusinessReportDenied) || out.Delivery.Runs != nil || out.External != nil {
		t.Fatalf("mismatched account gained project report input: %v", err)
	}
	expectUnavailable := func(reason error) {
		t.Helper()
		result, err := read()
		if !errors.Is(err, errBusinessReportEvidenceUnavailable) || !errors.Is(err, reason) ||
			result.External != nil || result.Delivery.Runs != nil || result.Delivery.States != nil {
			logNativeMRFailureStage(t, err)
			t.Fatalf("unproved project source leaked a partial report input: %v", err)
		}
	}
	expectUnavailable(errNativeMRUnavailable)
	poll, err := leftMR.PrepareNativeMRPoll(ctx, mr)
	if err != nil {
		logNativeMRFailureStage(t, err)
		t.Fatal(err)
	}
	mergedAt := time.Now().UTC()
	if err := leftMR.RecordNativeMRObservation(ctx, poll, poll.Remote(), poll.Claim().WorkBranch,
		deliverystore.MRObservation{State: "merged", Target: "main", MergedAt: mergedAt, CheckedAt: mergedAt}); err != nil {
		t.Fatal(err)
	}
	proved, err := read()
	if err != nil || len(proved.Delivery.Runs) != 3 || len(proved.Delivery.States) != 1 || len(proved.External) != 1 ||
		!matchesReportExecution(proved, standalone.ID, "succeeded") || !matchesReportExecution(proved, auto.ID, "cancelled") ||
		!matchesReportExecution(proved, mr.RunID, "succeeded") || proved.Delivery.States[0].MRURL != reviewURL ||
		!proved.Delivery.States[0].MergedAt.Equal(mergedAt) || !proved.External[0].Value.FinishedAt.Equal(now) {
		logNativeMRFailureStage(t, err)
		t.Fatalf("complete input omitted native execution, provider or Insight evidence: %v", err)
	}
	input := analyticsreport.BusinessDeliveryInput{Projects: proved.Scope.Projects, Domains: proved.Scope.Domains, Filter: proved.Filter,
		Evidence: proved.Delivery, External: proved.External}
	var aggregate domain.BusinessDomainReport
	if err := input.PopulateDelivery(&aggregate); err != nil || aggregate.DeliveryMetrics.MergedMRs != 1 || len(aggregate.Projects) != 1 || aggregate.Projects[0].Runs != 4 {
		t.Fatalf("shared aggregation did not consume every verified native and Insight execution exactly once: %v", err)
	}

	scope, err := catalog.scopes.readScope(ctx, "unclassified", owner)
	if err != nil {
		t.Fatal(err)
	}
	before, err := evidence.readScope(ctx, scope.scope, filter)
	if err != nil {
		t.Fatal(err)
	}
	commitInsight("report-later", now.Add(time.Second))
	if err := evidence.revalidate(ctx, before); !errors.Is(err, errBusinessInsightUnavailable) {
		t.Fatalf("concurrent Insight append survived the common read bracket: %v", err)
	}
	before, err = evidence.readScope(ctx, scope.scope, filter)
	if err != nil {
		t.Fatal(err)
	}
	unknown, command := coordinatorRun("new-unsettled-report-run", owner.UserID)
	unknown.Events = []domain.RunEvent{{ID: "report-late-queued", Type: "run.queued", Timestamp: time.Now().UTC()}}
	published, created, err := f.first.runs.CreateDispatchedRunContext(ctx, unknown, command)
	if err != nil || !created {
		t.Fatalf("publish an independent unsettled Run: %v", err)
	}
	if err := evidence.revalidate(ctx, before); !errors.Is(err, errBusinessReportRunCatalog) {
		t.Fatalf("late standalone Run escaped the common report read bracket: %v", err)
	}
	expectUnavailable(errBusinessReportRunUnproved)
	if cancelled, err := f.first.runs.CancelQueuedRun(published.ID); err != nil || !cancelled {
		t.Fatalf("cancel late standalone Run without executing it: %v", err)
	}
	if restored, err := read(); err != nil || !matchesReportExecution(restored, published.ID, "cancelled") {
		t.Fatalf("proved no-work standalone did not restore the combined input: %v", err)
	}
	if err := f.first.runs.DeleteRun(published.ID); err != nil {
		t.Fatal(err)
	}
	expectUnavailable(errBusinessReportRunUnproved)
}

func matchesReportExecution(result BusinessReportExecutionEvidence, id, status string) bool {
	return slices.ContainsFunc(result.Delivery.Runs, func(run domain.Run) bool { return run.ID == id && run.Status == status })
}

func settleReportStandaloneFixture(t *testing.T, f scyllaIssueDispatchFixture, leftBlobs, rightBlobs *ArtifactsRepo) domain.Run {
	t.Helper()
	proposal, dispatch := projectAutoProposal("report-settled-standalone", f.owner, false)
	proposal.Events = []domain.RunEvent{{ID: "report-standalone-queued", Type: "run.queued", Timestamp: time.Now().UTC()}}
	run, created, err := f.first.Submit(f.ctx, proposal, dispatch)
	if err != nil || !created {
		t.Fatalf("submit native standalone: %v", err)
	}
	held := workerHeldTicket(t, f.coordinatorFixture, run)
	claims, err := OpenFixedWorkerClaims(f.first)
	if err != nil {
		t.Fatal(err)
	}
	guard := testWorkerClaimGuard(t, run.ID, 1)
	grant, err := claims.Claim(f.ctx, held, "report-standalone-worker", guard, 25*time.Second, time.Minute)
	if err != nil || !grant.Live {
		t.Fatalf("claim native standalone: %v", err)
	}
	fence := FixedWorkerLeaseFence{FirstClaim: guard, WorkerID: grant.WorkerID, Generation: grant.Generation}
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := f.first.runs.PrepareFixedNativeScript(f.ctx, fence, task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.left.tasks.PutRunnerTask(intent.Task); err != nil {
		t.Fatal(err)
	}
	claimed, found, err := f.right.tasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found || claimed.ID != task.ID {
		t.Fatalf("claim standalone Runner task: %v", err)
	}
	if err := f.right.tasks.StartRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	exit, identity := 0, strings.Repeat("c", 64)
	if err := f.right.tasks.CompleteRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, domain.RunnerTaskSuccess,
		&exit, "", "", nil, &domain.RunnerTaskOutputs{WorkspaceIdentity: identity}, time.Now()); err != nil {
		t.Fatal(err)
	}
	if completed, err := f.first.runs.CompleteFixedNativeScript(f.ctx, fence, f.left.tasks, leftBlobs); err != nil || completed.Status != "succeeded" {
		t.Fatalf("settle native standalone script: %v", err)
	}
	cleanupCheckpointFixture(t, fixedNativeScriptFixture{coordinatorFixture: f.coordinatorFixture, firstTasks: f.left.tasks,
		peerTasks: f.right.tasks, firstBlobs: leftBlobs, peerBlobs: rightBlobs, task: task, fence: fence}, run.ID, identity)
	return run
}
