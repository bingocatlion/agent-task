// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func testRunCommands(t *testing.T) (context.Context, *RunsRepo) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := OpenRunsRepo(ctx, session, keyspace); err == nil {
		t.Fatal("commands opened before explicit execution catalog install")
	}
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	repo, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, repo
}

func scyllaRunFixture(project string) domain.Run {
	return domain.Run{WorkflowID: "run-fixture-flow", Status: "running", Input: "fixture",
		ExecutionContext: domain.TelemetryContext{ProjectID: project, ResponsibleUserID: 8, ExecutionRunnerID: "runner-fixture",
			ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true, RunnerWorkspaceLayout: domain.RunnerWorkspaceLayoutShared},
		WorkflowSnapshot: domain.WorkflowDefinition{ID: "run-fixture-flow", Name: "Run fixture",
			Nodes: []domain.WorkflowNode{{ID: "gate", Type: "approval", Name: "Approval"}}},
		Nodes:  map[string]*domain.NodeRun{"gate": {NodeID: "gate", Status: "pending"}},
		Events: []domain.RunEvent{{ID: "started", Type: "run.started"}},
	}
}

func createScyllaRun(t *testing.T, ctx context.Context, repo *RunsRepo, key, status string) (runstore.Dispatch, domain.Run) {
	t.Helper()
	dispatch := runstore.Dispatch{ProjectID: "run-fixture-project", DispatchKey: key, Fingerprint: strings.Repeat("a", 64)}
	proposal := scyllaRunFixture(dispatch.ProjectID)
	proposal.Status = status
	run, created, err := repo.CreateDispatchedRunContext(ctx, proposal, dispatch)
	if err != nil || !created {
		t.Fatalf("create execution run: created=%t err=%v", created, err)
	}
	return dispatch, run
}

func TestScyllaExecutionRunDispatchReplaySealAndScope(t *testing.T) {
	ctx, repo := testRunCommands(t)
	dispatch := runstore.Dispatch{ProjectID: "run-fixture-project", DispatchKey: "concurrent", Fingerprint: strings.Repeat("a", 64)}
	expectedID, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
	if err != nil || len(expectedID) > 64 {
		t.Fatalf("canonical ID outside supported format: %q %v", expectedID, err)
	}
	type outcome struct {
		run     domain.Run
		created bool
		err     error
	}
	const parallel = 8
	start := make(chan struct{})
	outcomes := make(chan outcome, parallel)
	var goroutines sync.WaitGroup
	for range parallel {
		goroutines.Go(func() {
			<-start
			run, created, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(dispatch.ProjectID), dispatch)
			outcomes <- outcome{run, created, err}
		})
	}
	close(start)
	goroutines.Wait()
	close(outcomes)
	winners := 0
	for result := range outcomes {
		if result.err != nil || result.run.ID != expectedID || result.run.ExecutionContext.RunID != expectedID ||
			len(result.run.Events) != 1 || result.run.Events[0].RunID != expectedID || result.run.Revision != 1 {
			t.Fatalf("same-key caller received inconsistent result: %+v", result)
		}
		if result.created {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("expected one create, got %d", winners)
	}
	changed := dispatch
	changed.Fingerprint = strings.Repeat("b", 64)
	if _, _, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(dispatch.ProjectID), changed); !errors.Is(err, runstore.ErrRunDispatchConflict) {
		t.Fatalf("changed request replay: %v", err)
	}
	if sealed, err := repo.SealRunDispatch(dispatch.ProjectID, dispatch.DispatchKey); err != nil || sealed.ID != expectedID {
		t.Fatalf("seal replaced existing exact receipt: %q %v", sealed.ID, err)
	}
	otherProject := "other-run-project"
	if _, err := repo.RunForDispatch(otherProject, dispatch.DispatchKey, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("cross-project read: %v", err)
	}
	other := dispatch
	other.ProjectID = otherProject
	otherRun, created, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(otherProject), other)
	if err != nil || !created || otherRun.ID == expectedID {
		t.Fatalf("distinct project did not get a distinct authority partition: %v", err)
	}
	const blockedKey = "sealed-before-start"
	if _, err := repo.SealRunDispatch(dispatch.ProjectID, blockedKey); !errors.Is(err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("seal before dispatch: %v", err)
	}
	dispatch.DispatchKey = blockedKey
	if _, _, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(dispatch.ProjectID), dispatch); !errors.Is(err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("late dispatch crossed seal: %v", err)
	}
	if _, err := repo.RunForDispatch(dispatch.ProjectID, blockedKey, ""); !errors.Is(err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("seal was not durable: %v", err)
	}
	dispatch.DispatchKey = "create-versus-seal"
	contest := make(chan struct{})
	createResult, sealResult := make(chan outcome, 1), make(chan outcome, 1)
	go func() {
		<-contest
		next, created, err := repo.CreateDispatchedRunContext(ctx, scyllaRunFixture(dispatch.ProjectID), dispatch)
		createResult <- outcome{next, created, err}
	}()
	go func() {
		<-contest
		next, err := repo.SealRunDispatch(dispatch.ProjectID, dispatch.DispatchKey)
		sealResult <- outcome{run: next, err: err}
	}()
	close(contest)
	creation, seal := <-createResult, <-sealResult
	if creation.created {
		if creation.err != nil || seal.err != nil || seal.run.ID != creation.run.ID {
			t.Fatalf("a committed create did not win against seal: %+v %+v", creation, seal)
		}
	} else if !errors.Is(creation.err, runstore.ErrRunDispatchSealed) || !errors.Is(seal.err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("a committed seal did not fence create: %+v %+v", creation, seal)
	}
	const illegalKey = "external-run-id"
	dispatch.DispatchKey = illegalKey
	proposal := scyllaRunFixture(dispatch.ProjectID)
	proposal.ID = otherRun.ID
	if _, _, err := repo.CreateDispatchedRunContext(ctx, proposal, dispatch); !errors.Is(err, runstore.ErrRunIDAlreadyDispatched) {
		t.Fatalf("different command claimed an existing run ID: %v", err)
	}
}

func TestScyllaExecutionRunLeaseDecisionAndTerminalEvidence(t *testing.T) {
	ctx, repo := testRunCommands(t)
	dispatch, run := createScyllaRun(t, ctx, repo, "lease-decision", "running")
	read := func() domain.Run {
		t.Helper()
		state, ok := repo.RunState(run.ID)
		if !ok {
			t.Fatal("known run is missing")
		}
		return state
	}
	if err := repo.TryAcquireRunLease(run.ID, "original-worker", 0, 0); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("nonpositive lease: %v", err)
	}
	if err := repo.TryAcquireRunLease(run.ID, "original-worker", 0, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	working := read()
	if err := repo.TryAcquireRunLease(run.ID, "different-worker", working.Generation, time.Second); !errors.Is(err, runstore.ErrRunLeaseHeld) {
		t.Fatalf("overlapping lease: %v", err)
	}
	working.Status = "waiting"
	working.Nodes["gate"].Status, working.Nodes["gate"].Attempt = "waiting_approval", 1
	if err := repo.PutRun(working); err != nil {
		t.Fatal(err)
	}
	gate := read()
	if err := repo.ReleaseRunLease(run.ID, gate.OwnerInstanceID, gate.Generation); err != nil {
		t.Fatal(err)
	}
	if err := repo.PutRun(gate); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("released worker wrote the graph: %v", err)
	}
	gate.Status = "running"
	gate.Nodes["gate"].Status = "succeeded"
	gate.Nodes["gate"].Approval = &domain.NodeApproval{UserID: 8, Login: "fixture-reviewer", Attempt: 1}
	gate.Artifacts = []domain.Artifact{{ID: "decision-artifact", RunID: gate.ID, NodeID: "gate", Attempt: 1, Name: "decision",
		SHA256: strings.Repeat("c", 64), Size: 16, BlobID: "decision-blob"}}
	gate.Events = append(gate.Events, domain.RunEvent{ID: "approved", RunID: gate.ID, NodeID: "gate", Type: "gate.approved"})
	uncapped := gate
	uncapped.Logs = []domain.LogRecord{{}}
	if err := repo.PutRunAtRevision(uncapped, gate.Revision); !errors.Is(err, ErrRunGraphUnsupported) {
		t.Fatalf("run authority unexpectedly accepted a log body: %v", err)
	}
	modifiedHistory := gate
	modifiedHistory.Events = slices.Clone(gate.Events)
	modifiedHistory.Events[0].Type = "modified-event"
	if err := repo.PutRunAtRevision(modifiedHistory, gate.Revision); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("decision overwrote previously published run evidence: %v", err)
	}
	started := make(chan struct{})
	decisions := make(chan error, 2)
	for range 2 {
		go func() {
			<-started
			decisions <- repo.PutRunAtRevision(gate, gate.Revision)
		}()
	}
	close(started)
	var applied, stale int
	for range 2 {
		switch err := <-decisions; {
		case err == nil:
			applied++
		case errors.Is(err, runstore.ErrRunDecisionStale):
			stale++
		default:
			t.Fatalf("human decision lost a valid same-generation release: %v", err)
		}
	}
	approved := read()
	if applied != 1 || stale != 1 || approved.Generation != gate.Generation || approved.Revision != gate.Revision+1 ||
		approved.OwnerInstanceID != "" || approved.Nodes["gate"].Approval == nil || len(approved.Artifacts) != 1 || len(approved.Events) != 2 {
		t.Fatal("the atomic approval did not commit exactly once")
	}
	if err := repo.TryAcquireRunLease(run.ID, "expired-worker", approved.Generation, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	lease := read()
	address, _ := commandAddress(run.ID)
	graphWrite := func() int64 {
		t.Helper()
		var written int64
		query := `SELECT writetime(run_payload) FROM ` + repo.table + ` WHERE command_id = ?`
		if err := repo.query(ctx, query, address).Consistency(gocql.LocalSerial).Scan(&written); err != nil || written <= 0 {
			t.Fatalf("read graph cell writetime: %v", err)
		}
		return written
	}
	graphWritten := graphWrite()
	if err := repo.RenewRunLease(run.ID, lease.OwnerInstanceID, lease.Generation, 125*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if graphWrite() != graphWritten {
		t.Fatal("lease renewal rewrote the authoritative graph cell")
	}
	for {
		command, err := repo.readCommand(ctx, address)
		if err != nil {
			t.Fatal(err)
		}
		if !command.run.LeaseUntil.After(command.serverNow) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("database clock did not reach the lease deadline")
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err := repo.RenewRunLease(run.ID, lease.OwnerInstanceID, lease.Generation, time.Second); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired Worker renewed its generation: %v", err)
	}
	if err := repo.TryAcquireRunLease(run.ID, "replacement-worker", lease.Generation, 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if graphWrite() != graphWritten {
		t.Fatal("lease takeover rewrote the authoritative graph cell")
	}
	if err := repo.ReleaseRunLease(run.ID, lease.OwnerInstanceID, lease.Generation); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("stale Worker released a replacement: %v", err)
	}
	cancelling, err := repo.RequestRunCancel(run.ID)
	if err != nil || !cancelling.CancelRequested || !repo.RunControlRequested(run.ID) {
		t.Fatalf("cancel request was not durable: %v", err)
	}
	if err := repo.PutRunAtRevision(cancelling, cancelling.Revision); !errors.Is(err, runstore.ErrRunCancelPending) {
		t.Fatalf("decision crossed the pending cancel: %v", err)
	}
	cancelling.Status = "cancelled"
	if err := repo.PutRun(cancelling); err != nil {
		t.Fatal(err)
	}
	terminal, err := repo.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || terminal.Status != "cancelled" || terminal.Nodes["gate"].Approval == nil || len(terminal.Artifacts) != 1 {
		t.Fatalf("original run terminal evidence was lost: %v", err)
	}
	terminal.Status = "running"
	if err := repo.PutRunAtRevision(terminal, terminal.Revision); !errors.Is(err, runstore.ErrRunDispatchClosed) {
		t.Fatalf("terminal dispatch restarted: %v", err)
	}
	if err := repo.DeleteRun(run.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("deleted dispatch could replay: %v", err)
	}
	proof, err := repo.readCommand(ctx, address)
	if err != nil || proof.state != commandDeleted || proof.run.Status != "cancelled" || proof.run.Nodes["gate"].Approval == nil {
		t.Fatalf("terminal evidence was erased by deletion: %v", err)
	}
	queuedDispatch, queued := createScyllaRun(t, ctx, repo, "queued-cancel", "queued")
	if cancelled, err := repo.CancelQueuedRun(queued.ID); err != nil || !cancelled {
		t.Fatalf("queued run did not cancel before any lease: %t %v", cancelled, err)
	}
	if stored, err := repo.RunForDispatch(queuedDispatch.ProjectID, queuedDispatch.DispatchKey, ""); err != nil || stored.Status != "cancelled" || stored.Generation != 0 {
		t.Fatalf("queued cancellation did not preserve original association: %s %v", stored.Status, err)
	}
}

func TestScyllaExecutionRunLostAcknowledgementRequiresExactReceipt(t *testing.T) {
	ctx, repo := testRunCommands(t)
	_, run := createScyllaRun(t, ctx, repo, "receipt-proof", "running")
	address, _ := commandAddress(run.ID)
	first, err := repo.readCommand(ctx, address)
	if err != nil {
		t.Fatal(err)
	}
	lost := errors.New("synthetic lost acknowledgement after real ScyllaDB publication")
	failedContext, cancel := context.WithCancel(ctx)
	cancel()
	if err := repo.confirmOperation(failedContext, first, lost); err != nil {
		t.Fatalf("exact operation could not be proven: %v", err)
	}
	if err := repo.TryAcquireRunLease(run.ID, "replacement", 0, time.Second); err != nil {
		t.Fatal(err)
	}
	if err := repo.confirmOperation(ctx, first, lost); !errors.Is(err, ErrRunCommitUnknown) || !errors.Is(err, lost) {
		t.Fatalf("a later operation was accepted as old acknowledgement: %v", err)
	}
	after, err := repo.readCommand(ctx, address)
	if err != nil || after.version != first.version+1 || after.run.OwnerInstanceID != "replacement" || after.operation == first.operation {
		t.Fatalf("confirmation mutated or retried the old conditional operation: %v", err)
	}
}

func TestScyllaExecutionRunCanonicalDispatchID(t *testing.T) {
	for _, test := range []struct{ project, key string }{{"ab", "c"}, {"a", "bc"}, {"a", "b-c"}, {"another", "b-c"}} {
		name := fmt.Sprintf("%s/%s", test.project, test.key)
		t.Run(name, func(t *testing.T) {
			id, err := RunIDForDispatch(test.project, test.key)
			if err != nil || len(id) != 59 {
				t.Fatalf("invalid generated run ID: %q %v", id, err)
			}
			if _, err := commandAddress(id); err != nil {
				t.Fatal(err)
			}
		})
	}
	first, _ := RunIDForDispatch("ab", "c")
	second, _ := RunIDForDispatch("a", "bc")
	if first == second {
		t.Fatal("ambiguous concatenation shared a command partition")
	}
}
