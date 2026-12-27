// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionRunFamilyHandoffFreezesOriginalLease(t *testing.T) {
	_, session, keyspace := testScyllaCatalog(t)
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Minute)
	defer stop()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	reference := installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	families, err := applyCatalog(ctx, session, keyspace, false, runFamilyCatalogSuffix)
	assertScyllaCatalogInstalled(t, families, reference.Version+1, err)
	if _, err := applyCatalog(ctx, session, keyspace, false, runFamilyHandoffSuffix); err == nil {
		t.Fatal("handoff catalog bypassed its child lookup predecessor")
	}
	children, err := applyCatalog(ctx, session, keyspace, false, runFamilyChildrenSuffix)
	assertScyllaCatalogInstalled(t, children, families.Version+1, err)
	installed, err := applyCatalog(ctx, session, keyspace, false, runFamilyHandoffSuffix)
	assertScyllaCatalogInstalled(t, installed, children.Version+1, err)
	observation, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !slices.Equal(observation.History, installed.History) ||
		!slices.Equal(observation.History[:children.Version], children.History) {
		t.Fatalf("handoff changed or lost the preceding schema audit: %v", err)
	}
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	writer, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := OpenRunsRepo(ctx, second, keyspace)
	if err != nil || !peer.familyHandoff || !peer.families.requireSource || peer.families.children == "" {
		t.Fatalf("peer cannot read audited handoffs: %v", err)
	}
	queue, err := OpenFixedAdmissionQueue(ctx, second, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	held, grant, dispatch := prepareFamilyHandoffFixture(t, ctx, session, keyspace, writer, queue)
	fence := FixedWorkerLeaseFence{FirstClaim: grant.Guard, WorkerID: grant.WorkerID, Generation: grant.Generation}
	old, err := writer.loadFixedWorkerLeaseCommand(ctx, fence.FirstClaim, true)
	if err != nil {
		t.Fatal(err)
	}
	wrongFence := fence
	wrongFence.WorkerID = "other-worker"
	op := newFixedRunTestOp(t)
	if _, err := peer.BeginRunFamilyHandoff(ctx, wrongFence, op); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("a different Worker prepared the family handoff: %v", err)
	}
	handle, err := writer.BeginRunFamilyHandoff(ctx, fence, op)
	if err != nil || handle.RunID != held.RunID || handle.Operation != op {
		t.Fatalf("handoff did not freeze the original source: %+v, %v", handle, err)
	}
	if _, err := peer.families.readHead(ctx, held.RunID); !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("test did not interrupt the original Worker before destination write: %v", err)
	}
	if _, err := peer.ValidateCurrentFixedWorkerLease(ctx, fence); !errors.Is(err, ErrRunFamilyOwnsExecution) {
		t.Fatalf("legacy Worker validated its execution lease after handoff: %v", err)
	}
	late := old
	late.version++
	late.operation = newFixedRunTestOp(t)
	late.run.LeaseUntil = late.run.LeaseUntil.Add(time.Minute)
	if applied, err := writer.applyRunMutation(ctx, late, old.version, nil, nil, nil, true, runMutation{condition: liveLease}); applied || err != nil {
		t.Fatalf("stale in-flight source write was not fenced: %t, %v", applied, err)
	}
	if handle, err := peer.BeginRunFamilyHandoff(ctx, fence, op); err != nil || handle.Operation != op {
		t.Fatalf("same authorization did not replay the original handoff: %+v, %v", handle, err)
	}
	if _, err := peer.BeginRunFamilyHandoff(ctx, fence, newFixedRunTestOp(t)); !errors.Is(err, ErrRunFamilyHandoffConflict) {
		t.Fatalf("a new operation superseded the persisted handoff: %v", err)
	}
	replayed, err := peer.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || replayed.ID != held.RunID || replayed.OwnerInstanceID != "" || !replayed.LeaseUntil.IsZero() {
		t.Fatalf("dispatch replay during handoff lost its identity or exposed a Worker lease: %q, %v", replayed.ID, err)
	}
	detail, err := peer.ReadRunSnapshot(held.RunID)
	if err != nil || detail.ID != replayed.ID || detail.Revision != replayed.Revision || detail.OwnerInstanceID != "" ||
		!detail.LeaseUntil.IsZero() || detail.Nodes["call-child"] == nil || detail.Nodes["call-child"].Status != "pending" {
		t.Fatalf("direct Run read during handoff differed from dispatch replay: %q, %v", detail.ID, err)
	}
	if _, err := peer.families.readHead(ctx, held.RunID); !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("a public Run read published the family head: %v", err)
	}
	if _, err := peer.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, "wrong"); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("a conflicting dispatch key resolved during the handoff: %v", err)
	}
	recovered, err := peer.ReadRunFamilyHandoff(ctx, held.RunID)
	if err != nil || recovered != handle {
		t.Fatalf("successor could not resolve the durable handle: %+v, %v", recovered, err)
	}
	if _, err := peer.ResumeRunFamilyHandoff(ctx, RunFamilyHandoff{RunID: held.RunID, Operation: newFixedRunTestOp(t)}); !errors.Is(err, ErrRunFamilyHandoffConflict) {
		t.Fatalf("a different operation initialized the destination: %v", err)
	}
	if err := peer.families.initialize(ctx, old.run); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("the destination accepted an unfenced source graph: %v", err)
	}
	type resumed struct {
		run domain.Run
		err error
	}
	start := make(chan struct{})
	results := make(chan resumed, 2)
	for _, store := range []*RunsRepo{writer, peer} {
		go func() {
			<-start
			run, err := store.ResumeRunFamilyHandoff(ctx, recovered)
			results <- resumed{run, err}
		}()
	}
	close(start)
	for range 2 {
		got := <-results
		if got.err != nil || got.run.ID != held.RunID || got.run.OwnerInstanceID != fence.WorkerID ||
			got.run.Generation != fence.Generation || !got.run.LeaseUntil.Equal(old.run.LeaseUntil) {
			t.Fatalf("competing recovery replaced or extended the original lease: %q/%d, %v", got.run.ID, got.run.Generation, got.err)
		}
	}
	expireScyllaFamilyFixtureLease(t, ctx, peer.families, held.RunID)
	taken, err := peer.families.takeOver(ctx, held.RunID, "successor", fence.Generation, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	next, err := writer.ResumeRunFamilyHandoff(ctx, handle)
	if err != nil || next.Generation != taken.Generation || next.OwnerInstanceID != taken.Owner || !next.LeaseUntil.Equal(taken.Until) {
		t.Fatalf("replaying the old handoff restored the old lease after takeover: %q/%d, %v", next.OwnerInstanceID, next.Generation, err)
	}
	if err := writer.families.writeGraph(ctx, held.RunID, next, fence.WorkerID, fence.Generation); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("the original Worker could write the destination after takeover: %v", err)
	}
	coord := &FixedAdmissionCoordinator{runs: peer, queue: queue}
	if run, err := coord.ReplayFixedDispatch(ctx, dispatch); err != nil || run.ID != held.RunID {
		t.Fatalf("fixed dispatch did not replay the same destination root: %q, %v", run.ID, err)
	}
	ticket, found, err := queue.ReadTicket(ctx, held.RunnerID, held.RunID)
	load, loadErr := queue.Load(ctx, held.RunnerID)
	if err != nil || loadErr != nil || !found || ticket != held || load.OccupiedRuns != 1 {
		t.Fatalf("handoff duplicated or released the original Runner slot: %+v/%+v, %v, %v", ticket, load, err, loadErr)
	}
	removeGraph := "DELETE FROM " + peer.families.table + " WHERE root_id=? AND kind=? AND entry_id=?"
	if err := peer.session.Query(removeGraph, held.RunID, runFamilyGraphKind, held.RunID).
		WithContext(ctx).Consistency(gocql.LocalQuorum).Exec(); err != nil {
		t.Fatal(err)
	}
	if run, err := peer.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint); run.ID != "" || !errors.Is(err, ErrRunFamilyHandoffConflict) {
		t.Fatalf("a missing authoritative graph was masked by the stale source projection: %q, %v", run.ID, err)
	}
	if run, err := peer.ResumeRunFamilyHandoff(ctx, handle); run.ID != "" || !errors.Is(err, ErrRunFamilyHandoffConflict) {
		t.Fatalf("a completed handoff was silently reinitialized after graph loss: %q, %v", run.ID, err)
	}
}

func prepareFamilyHandoffFixture(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string,
	store *RunsRepo, queue *FixedAdmissionQueue,
) (FixedAdmissionTicket, FixedWorkerClaim, runstore.Dispatch) {
	t.Helper()
	run, dispatch := createFamilyHandoffRun(t, ctx, session, keyspace, store)
	runner := run.ExecutionContext.ExecutionRunnerID
	queued := enqueueFixedRunTest(t, ctx, queue, runner, run.ID)
	if _, err := store.AttachFixedRunTicket(ctx, queued); err != nil {
		t.Fatal(err)
	}
	held := reserveFixedRunTest(t, ctx, queue, queued)
	if _, err := store.ConfirmFixedRunHeld(ctx, held); err != nil {
		t.Fatal(err)
	}
	guard := WorkerClaimGuard{RunID: held.RunID, OperationID: newFixedRunTestOp(t), Epoch: 1}
	if _, err := store.PrepareFixedWorkerClaim(ctx, held, "original-worker", guard, 25*time.Second); err != nil {
		t.Fatal(err)
	}
	grant, err := store.grantFixedWorkerClaim(ctx, guard, time.Minute, time.Time{})
	if err != nil || !grant.Live {
		t.Fatalf("original Worker did not acquire the Runner slot: %v", err)
	}
	return held, grant, dispatch
}

func createFamilyHandoffRun(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string, store *RunsRepo) (domain.Run, runstore.Dispatch) {
	t.Helper()
	proposal, dispatch := familyHandoffProposal(t, ctx, session, keyspace, []domain.WorkflowNode{
		{ID: "call-child", Type: "sop", SOPWorkflowID: "family-handoff-child"},
	}, nil)
	run, fresh, err := store.CreateFixedAdmissionRun(ctx, proposal, dispatch)
	if err != nil || !fresh {
		t.Fatalf("create the original admitted Run: %t, %v", fresh, err)
	}
	return run, dispatch
}

func familyHandoffProposal(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string,
	nodes []domain.WorkflowNode, edges []domain.WorkflowEdge,
) (domain.Run, runstore.Dispatch) {
	t.Helper()
	const project, runner = "family-handoff-project", "family-handoff-runner"
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	owner, err := accounts.RefreshIdentity(domain.User{LoginName: "family-handoff-owner"})
	if err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := projects.PutProject(domain.Project{ID: project, Name: "Family handoff fixture", OwnerID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	workflows, err := OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	root := scyllaFamilyRootFixture(t)
	workflow := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{
		ID: "family-handoff-loop", Name: "Family handoff", ProjectID: project, AutoSelectSandbox: true,
		Nodes: nodes, Edges: edges,
	})
	workflow, err = workflows.PublishWorkflow(workflow.ID)
	if err != nil {
		t.Fatal(err)
	}
	workflow.AutoSelectSandbox = false
	workflow.SandboxProfileID = root.WorkflowSnapshot.SandboxProfileID
	workflow.SandboxSnapshot = root.WorkflowSnapshot.SandboxSnapshot
	proposal := initialFixedProposal(project, runner)
	proposal.WorkflowID, proposal.WorkflowSnapshot = workflow.ID, workflow
	proposal.ExecutionContext.WorkflowID, proposal.ExecutionContext.WorkflowVersion = workflow.ID, workflow.Version
	proposal.ExecutionContext.RunnerWorkspaceLayout = domain.RunnerWorkspaceLayoutShared
	proposal.ExecutionContext.ResponsibleUserID = owner.ID
	proposal.Nodes = make(map[string]*domain.NodeRun, len(nodes))
	for _, node := range nodes {
		proposal.Nodes[node.ID] = &domain.NodeRun{NodeID: node.ID, Status: "pending"}
	}
	dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: "run-family-handoff", Fingerprint: "original-handoff"}
	return proposal, dispatch
}
