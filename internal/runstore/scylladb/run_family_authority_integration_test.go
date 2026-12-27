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
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionRunFamilyAttachesChildrenWithRootLease(t *testing.T) {
	_, session, keyspace := testScyllaCatalog(t)
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Minute)
	defer stop()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	if _, err := applyCatalog(ctx, session, keyspace, false, runFamilyCatalogSuffix); err == nil {
		t.Fatal("ordinary catalog bypassed the workflow-reference predecessor")
	}
	previous := installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	installed, err := applyCatalog(ctx, session, keyspace, false, runFamilyCatalogSuffix)
	assertScyllaCatalogInstalled(t, installed, previous.Version+1, err)
	if !slices.Equal(installed.History[:previous.Version], previous.History) ||
		!isRunFamilyCatalogRelease(installed.History[previous.Version]) {
		t.Fatal("installing run families changed a previous migration")
	}
	readback, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !slices.Equal(readback.History, installed.History) {
		t.Fatalf("startup could not audit the installed run-family catalog: %v", err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	first := openScyllaRunFamilyFixture(t, ctx, session, keyspace)
	second := openScyllaRunFamilyFixture(t, ctx, peer, keyspace)
	root := scyllaFamilyRootFixture(t)
	if err := first.initialize(ctx, root); err != nil {
		t.Fatal(err)
	}
	if err := second.initialize(ctx, root); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("another API replaced the family root: %v", err)
	}
	rootAttempt := runFamilyAttempt{Parent: root.ID, Node: "call-child", Number: 1}
	draft := scyllaFamilyChildFixture(root, rootAttempt.Node, "family-child", "call-grandchild", "family-grandchild")
	wrong := draft
	wrong.ExecutionContext.ProjectID = "other-project"
	if result, created, err := second.attach(ctx, root.ID, wrong, "worker-a", 1, 1); result.ID != "" || created || !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("a different project attached a child: %q, %t, %v", result.ID, created, err)
	}
	if _, err := second.takeOver(ctx, root.ID, "worker-b", 1, time.Minute); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an unexpired lease was taken over: %v", err)
	}

	type attachResult struct {
		run     domain.Run
		created bool
		err     error
	}
	start := make(chan struct{})
	results := make(chan attachResult, 2)
	for _, repo := range []runFamilyAuthority{first, second} {
		go func() {
			<-start
			run, created, err := repo.attach(ctx, root.ID, draft, "worker-a", 1, 1)
			results <- attachResult{run, created, err}
		}()
	}
	close(start)
	a, b := <-results, <-results
	child := a.run
	if b.created {
		child = b.run
	}
	if a.err != nil || b.err != nil || a.created == b.created || child.ID != rootAttempt.childID() ||
		a.run.ID != child.ID || b.run.ID != child.ID ||
		child.ExecutionContext.WorkspaceRunID != root.ID || child.ExecutionContext.ExecutionRunnerID != root.ExecutionContext.ExecutionRunnerID {
		t.Fatalf("two APIs did not share one child publication: first=%q/%t/%v second=%q/%t/%v",
			a.run.ID, a.created, a.err, b.run.ID, b.created, b.err)
	}
	head, err := second.readHead(ctx, root.ID)
	if err != nil {
		t.Fatal(err)
	}
	rootGraph, err := second.readGraph(ctx, head, root.ID)
	if err != nil || rootGraph.Revision != root.Revision+1 || rootGraph.Nodes[rootAttempt.Node].ChildRunID != child.ID ||
		len(rootGraph.Events) != 1 || rootGraph.Events[0].Type != "sop.started" || rootGraph.Events[0].NodeID != rootAttempt.Node {
		t.Fatalf("child creation did not update the parent graph in the same publication: %v", err)
	}
	changed := draft
	changed.Input = "a duplicate worker proposed different input"
	replayed, created, err := second.attach(ctx, root.ID, changed, "worker-a", 1, 1)
	if err != nil || created || replayed.ID != child.ID || replayed.Input != draft.Input {
		t.Fatalf("replay used a new child draft: %q, %t, %v", replayed.ID, created, err)
	}

	child.Nodes["call-grandchild"].Status, child.Nodes["call-grandchild"].Attempt = "running", 1
	if draft.Nodes["call-grandchild"].Status != "pending" || draft.Nodes["call-grandchild"].Attempt != 0 {
		t.Fatal("the returned child graph mutated the original submitter's draft")
	}
	if err := first.writeGraph(ctx, root.ID, child, "worker-a", 1); err != nil {
		t.Fatal(err)
	}
	nestedAttempt := runFamilyAttempt{Parent: child.ID, Node: "call-grandchild", Number: 1}
	nestedDraft := scyllaFamilyChildFixture(child, nestedAttempt.Node, "family-grandchild", "work", "")
	grandchild, created, err := second.attach(ctx, root.ID, nestedDraft, "worker-a", 1, 1)
	if err != nil || !created || grandchild.ID != nestedAttempt.childID() || grandchild.ExecutionContext.WorkspaceRunID != root.ID {
		t.Fatalf("nested child did not inherit the original root workspace: %q, %t, %v", grandchild.ID, created, err)
	}
	expireScyllaFamilyFixtureLease(t, ctx, second, root.ID)
	next, err := second.takeOver(ctx, root.ID, "worker-b", 1, time.Minute)
	if err != nil || next.Owner != "worker-b" || next.Generation != 2 {
		t.Fatalf("root Worker takeover did not rotate the generation: %+v, %v", next, err)
	}
	if _, err := first.readAttached(ctx, root.ID, nestedAttempt, grandchild.ID, "worker-a", 1); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an obsolete Worker could read the current execution lineage: %v", err)
	}
	if err := first.writeGraph(ctx, root.ID, grandchild, "worker-a", 1); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("an obsolete Worker could write the current execution lineage: %v", err)
	}
	continued, err := second.readAttached(ctx, root.ID, nestedAttempt, grandchild.ID, "worker-b", 2)
	if err != nil || continued.ID != grandchild.ID || continued.OwnerInstanceID != "worker-b" || continued.Generation != 2 {
		t.Fatalf("the replacement Worker did not recover the original nested child: %q, %v", continued.ID, err)
	}
	rootGraph.Nodes[rootAttempt.Node].ChildRunID = ""
	rootGraph.Nodes[rootAttempt.Node].Attempt = 2
	if err := second.writeGraph(ctx, root.ID, rootGraph, "worker-b", 2); err != nil {
		t.Fatal(err)
	}
	if _, err := second.readAttached(ctx, root.ID, nestedAttempt, grandchild.ID, "worker-b", 2); !errors.Is(err, runstore.ErrRunChildConflict) {
		t.Fatalf("a detached descendant remained executable: %v", err)
	}
	nextChild, created, err := second.attach(ctx, root.ID, draft, "worker-b", 2, 2)
	if err != nil || !created || nextChild.ID == child.ID {
		t.Fatalf("a distinct node attempt did not get a distinct child: %q, %t, %v", nextChild.ID, created, err)
	}
	record, err := first.readReceipt(ctx, root.ID, child.ID)
	if err != nil || record.Attempt != rootAttempt {
		t.Fatalf("rework lost the original attempt receipt: %+v, %v", record, err)
	}
	upgrade, err := applyCatalog(ctx, session, keyspace, false, runFamilyChildrenSuffix)
	if err == nil || !strings.Contains(err.Error(), "empty experimental run family catalog") ||
		upgrade.Version != installed.Version || len(upgrade.Attempts) != 0 {
		t.Fatalf("child lookup catalog accepted or prepared an unindexed experimental family: %v", err)
	}
}

func openScyllaRunFamilyFixture(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) runFamilyAuthority {
	t.Helper()
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil || runs.families.table == "" || runs.workflowReferences == nil || !runs.nativeMRTracker {
		t.Fatalf("run-family catalog did not preserve the previous runtime capabilities: %v", err)
	}
	return runs.families
}

func scyllaFamilyRootFixture(t *testing.T) domain.Run {
	t.Helper()
	id, err := RunIDForDispatch("family-project", "family-dispatch")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	sandbox := domain.RunnerSandbox(domain.SandboxProfile{ID: "family-sandbox", Name: "Family", Driver: domain.SandboxDriverNative})
	return domain.Run{ID: id, WorkflowID: "family-root", Status: "running", Revision: 1, CreatedAt: now, UpdatedAt: now,
		OwnerInstanceID: "worker-a", Generation: 1, LeaseUntil: now.Add(time.Minute),
		ExecutionContext: domain.TelemetryContext{RunID: id, TraceID: id, ProjectID: "family-project", ResponsibleUserID: 17,
			ExecutionRunnerID: "family-runner", ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true,
			RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared, IssueID: "family-issue", TaskID: "family-task"},
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "family-root", ProjectID: "family-project", SandboxProfileID: sandbox.Profile.ID,
			SandboxSnapshot: sandbox, Nodes: []domain.WorkflowNode{{ID: "call-child", Type: "sop", SOPWorkflowID: "family-child"}}},
		Nodes: map[string]*domain.NodeRun{"call-child": {NodeID: "call-child", Attempt: 1, Status: "running"}}}
}

func scyllaFamilyChildFixture(parent domain.Run, parentNode, workflow, node, target string) domain.Run {
	scope := parent.ExecutionContext
	if scope.ParentRunID == "" {
		scope.WorkspaceRunID = parent.ID
	}
	scope.ParentRunID, scope.ParentNodeID, scope.RunID = parent.ID, parentNode, ""
	definition := domain.WorkflowNode{ID: node, Type: "script"}
	if target != "" {
		definition.Type, definition.SOPWorkflowID = "sop", target
	}
	return domain.Run{Input: "original input", WorkflowID: workflow, Status: "running", ExecutionContext: scope,
		WorkflowSnapshot: domain.WorkflowDefinition{ID: workflow, ProjectID: scope.ProjectID, Status: "published",
			SandboxProfileID: parent.WorkflowSnapshot.SandboxProfileID, SandboxSnapshot: parent.WorkflowSnapshot.SandboxSnapshot,
			Nodes: []domain.WorkflowNode{definition}},
		Nodes: map[string]*domain.NodeRun{node: {NodeID: node, Status: "pending"}}}
}

func expireScyllaFamilyFixtureLease(t *testing.T, ctx context.Context, repo runFamilyAuthority, root string) {
	t.Helper()
	head, err := repo.readHead(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	query := "UPDATE " + repo.table + " SET version=?,operation_id=?,lease_until_ms=0 WHERE root_id=? AND kind=? AND entry_id=? IF version=?"
	applied, err := repo.session.Query(query, head.version+1, op, root, runFamilyHeadKind, runFamilyHeadKey, head.version).
		WithContext(ctx).Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).MapScanCAS(make(map[string]any))
	if err != nil || !applied {
		t.Fatalf("expire only the isolated test family's lease: applied=%t err=%v", applied, err)
	}
}
