// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/accountstore"
	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionWorkflowReferenceFences(t *testing.T) {
	_, session, keyspace := testScyllaCatalog(t)
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	if _, err := applyCatalog(ctx, session, keyspace, false, workflowReferenceCatalogSuffix); err == nil {
		t.Fatal("base catalog bypassed the workflow reference predecessor")
	}
	installed := installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	observed, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || !slices.Equal(observed.History, installed.History) {
		t.Fatalf("workflow reference release was not recognized on startup: %v", err)
	}
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil || !runs.nativeMRTracker {
		t.Fatalf("workflow reference release disabled the existing MR tracker: %v", err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	first := workflowReferenceFence{session: session, table: qualifiedTable(keyspace, workflowReferenceFenceTable)}
	second := workflowReferenceFence{session: peer, table: first.table}

	t.Run("replay-retains-outcome-through-close-and-reopen", func(t *testing.T) {
		command := referenceFenceCommand("first-dispatch", 0)
		nextCommand := referenceFenceCommand("second-dispatch", 0)
		part := workflowReferencePartition{workflow: "workflow-reference", generation: 1, shard: 0}
		if err := first.initialize(ctx, part); err != nil {
			t.Fatal(err)
		}
		if receipt, err := first.reserve(ctx, part, 0, command); err != nil || receipt.settled || receipt.command != command {
			t.Fatalf("first write did not reserve the original command: %+v %v", receipt, err)
		}
		deleteID := gocql.TimeUUID()
		frozen, err := second.transition(ctx, part, workflowReferenceHead{}, deleteID)
		if err != nil || !frozen.closed || frozen.epoch != 1 {
			t.Fatalf("could not freeze the open shard: %+v %v", frozen, err)
		}
		if err := first.initialize(ctx, part); err != nil {
			t.Fatal(err)
		}
		if head, err := first.head(ctx, part); err != nil || head != frozen {
			t.Fatalf("initialization reopened a frozen shard: %+v %v", head, err)
		}
		if replay, err := first.transition(ctx, part, workflowReferenceHead{}, deleteID); err != nil || replay != frozen {
			t.Fatalf("close replay did not recover the original transition: %+v %v", replay, err)
		}
		if drained, err := second.drained(ctx, part, frozen); err != nil || drained {
			t.Fatalf("a pending command was not visible to deletion: drained=%t err=%v", drained, err)
		}
		if _, err := second.reserve(ctx, part, 0, nextCommand); !errors.Is(err, errWorkflowReferenceStale) {
			t.Fatalf("a new request entered after the epoch was frozen: %v", err)
		}
		if before, err := second.reserve(ctx, part, 0, command); err != nil || before.settled || before.command != command {
			t.Fatalf("the original pending request did not survive the freeze: %+v %v", before, err)
		}
		wrong := command
		wrong.fingerprint = strings.Repeat("c", 64)
		if err := second.settleConfirmed(ctx, part, wrong); !errors.Is(err, errWorkflowReferenceInvalid) {
			t.Fatalf("a different request cleared the original reservation: %v", err)
		}
		if err := first.settleConfirmed(ctx, part, command); err != nil {
			t.Fatal(err)
		}
		if err := second.settleConfirmed(ctx, part, command); err != nil {
			t.Fatalf("the same confirmed outcome did not replay: %v", err)
		}
		if drained, err := second.drained(ctx, part, frozen); err != nil || !drained {
			t.Fatalf("settled receipt still prevented draining: drained=%t err=%v", drained, err)
		}
		if replay, err := first.reserve(ctx, part, 0, command); err != nil || !replay.settled {
			t.Fatalf("replaying the settled command created a new reservation: %+v %v", replay, err)
		}
		opened, err := first.transition(ctx, part, frozen, deleteID)
		if err != nil || opened.closed || opened.epoch != 2 {
			t.Fatalf("abort did not reopen the shard under a new epoch: %+v %v", opened, err)
		}
		if _, err := second.transition(ctx, part, workflowReferenceHead{}, deleteID); !errors.Is(err, errWorkflowReferenceStale) {
			t.Fatalf("the old close command changed the reopened epoch: %v", err)
		}
		if _, err := second.transition(ctx, part, opened, deleteID); !errors.Is(err, errWorkflowReferenceInvalid) {
			t.Fatalf("the finished delete operation started a different freeze: %v", err)
		}
		if _, err := second.drained(ctx, part, frozen); !errors.Is(err, errWorkflowReferenceStale) {
			t.Fatalf("a stale freeze still proved that the shard was drained: %v", err)
		}
		if receipt, err := second.reserve(ctx, part, opened.epoch, nextCommand); err != nil || receipt.settled {
			t.Fatalf("a new request could not acquire the reopened shard: %+v %v", receipt, err)
		}
		part.generation++
		if err := second.initialize(ctx, part); err != nil {
			t.Fatal(err)
		}
		if receipt, err := first.reserve(ctx, part, 0, command); err != nil || receipt.settled {
			t.Fatalf("the old workflow generation shadowed the new workflow: %+v %v", receipt, err)
		}
	})

	t.Run("concurrent-close-and-reservation-have-one-order", func(t *testing.T) {
		for generation := int64(1); generation <= 12; generation++ {
			part := workflowReferencePartition{workflow: "workflow-racing", generation: generation, shard: 0}
			command := referenceFenceCommand(fmt.Sprintf("race-%d", generation), part.shard)
			if err := first.initialize(ctx, part); err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			reserved := make(chan error, 1)
			go func() {
				<-start
				_, err := first.reserve(ctx, part, 0, command)
				reserved <- err
			}()
			close(start)
			frozen, freezeErr := second.transition(ctx, part, workflowReferenceHead{}, gocql.TimeUUID())
			reserveErr := <-reserved
			if freezeErr != nil || reserveErr != nil && !errors.Is(reserveErr, errWorkflowReferenceStale) {
				t.Fatalf("contest had an unknown result: freeze=%v reserve=%v", freezeErr, reserveErr)
			}
			drained, err := second.drained(ctx, part, frozen)
			if err != nil || drained != (reserveErr != nil) {
				t.Fatalf("contest did not serialize pending visibility: drained=%t freeze=%v reserve=%v read=%v", drained, freezeErr, reserveErr, err)
			}
		}
	})
	t.Run("workflow-authority-recovers-blockers-and-retains-original-deletion", func(t *testing.T) {
		testWorkflowDeletionCoordinator(t, ctx, session, peer, keyspace, runs)
	})
}

func installTestWorkflowReferenceCatalog(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) executionstorage.Audit {
	t.Helper()
	var base executionstorage.Audit
	var err error
	for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
		ApplyBusinessDomainCatalog, ApplyBusinessDomainAssignmentCatalog, ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
		ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
		ApplyInsightManagementCatalog, ApplyNativeMRObservationsCatalog, ApplyNativeMRDiscoveryCatalog, ApplyBusinessReportRunCatalog, ApplyNativeMRTrackerCatalog,
	} {
		if base, err = apply(ctx, session, keyspace); err != nil {
			t.Fatal(err)
		}
	}
	installed, err := applyCatalog(ctx, session, keyspace, false, workflowReferenceCatalogSuffix)
	assertScyllaCatalogInstalled(t, installed, base.Version+1, err)
	if !slices.Equal(installed.History[:base.Version], base.History) || !isWorkflowReferenceCatalogRelease(installed.History[base.Version]) {
		t.Fatal("workflow reference release did not preserve the catalog ledger")
	}
	return installed
}

type workflowReferenceReadObserver struct {
	selects atomic.Int32
	rows    atomic.Int32
}

func (o *workflowReferenceReadObserver) ObserveQuery(_ context.Context, query gocql.ObservedQuery) {
	if strings.HasPrefix(query.Statement, "SELECT ") && strings.Contains(query.Statement, "."+workflowTable+" ") {
		o.selects.Add(1)
		o.rows.Add(int32(query.Rows))
	}
}

func testWorkflowDeletionCoordinator(t *testing.T, ctx context.Context, session, peer *gocql.Session,
	keyspace string, runs *RunsRepo,
) {
	t.Helper()
	first, err := OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	second, err := OpenWorkflowsRepo(ctx, peer, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	peerRuns, err := OpenRunsRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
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
	owner, _, err := accounts.RegisterLocalAccount("workflow-delete-owner", "fixture-local-deletion-password", accountstore.SignupPolicy{AllowBootstrap: true})
	if err != nil {
		t.Fatal(err)
	}
	project := domain.Project{ID: "delete-coordinator-project", Name: "Delete coordinator", OwnerID: owner.ID}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	proposal := scyllaRunFixture(project.ID)
	definition := saveScyllaWorkflow(t, first, domain.WorkflowDefinition{ID: "delete-coordinator-loop",
		Name: "Delete coordinator", ProjectID: project.ID, AutoSelectSandbox: true, Nodes: proposal.WorkflowSnapshot.Nodes})
	proposal.WorkflowID, proposal.WorkflowSnapshot = definition.ID, definition
	dispatch := runstore.Dispatch{ProjectID: project.ID, DispatchKey: "delete-blocking-run", Fingerprint: strings.Repeat("b", 64)}
	active, created, err := runs.CreateDispatchedRunContext(ctx, proposal, dispatch)
	if err != nil || !created {
		t.Fatalf("could not publish the real Run reference: %v", err)
	}
	stalePart, staleEpoch, err := first.workflowReferenceTarget(ctx, definition.ID, project.ID, &definition)
	if err != nil || stalePart.generation == 0 || staleEpoch != 0 {
		t.Fatalf("initial reference snapshot did not see the open workflow: %+v %d %v", stalePart, staleEpoch, err)
	}
	initial, err := first.beginWorkflowDeletion(ctx, definition)
	if err != nil || initial.phase != workflowDeleteFrozen {
		t.Fatalf("could not persist the workflow freeze: %+v %v", initial, err)
	}
	if replay, err := second.beginWorkflowDeletion(ctx, definition); err != nil || replay != initial {
		t.Fatalf("a second API did not adopt the original workflow freeze: %+v %v", replay, err)
	}
	if replay, created, err := peerRuns.CreateDispatchedRunContext(ctx, proposal, dispatch); err != nil || created || replay.ID != active.ID {
		t.Fatalf("exact replay crossed into new admission after freeze: %s %t %v", replay.ID, created, err)
	}
	newDispatch := dispatch
	newDispatch.DispatchKey = "delete-blocked-new-run"
	if _, _, err := peerRuns.CreateDispatchedRunContext(ctx, proposal, newDispatch); !errors.Is(err, errWorkflowReferenceStale) {
		t.Fatalf("a new Run was accepted after the primary freeze: %v", err)
	}
	edit := definition
	edit.Description = "must wait for the deletion attempt"
	_, err = second.SaveWorkflow(edit)
	requireScyllaWorkflowError(t, err, apperr.Conflict)
	if err := second.PutGenericTemplate(workflowstore.GenericTemplate{Workflow: definition}); err == nil {
		t.Fatal("a concurrent generic import shadowed the frozen definition")
	}
	if err := second.DeleteWorkflow(definition.ID); err == nil {
		t.Fatal("legacy deletion bypassed the fenced coordinator")
	}
	part := workflowReferencePartition{workflow: definition.ID, generation: initial.generation, shard: 0}
	command := referenceFenceCommand("coordinator-pending", 0)
	if err := first.references.initialize(ctx, part); err != nil {
		t.Fatal(err)
	}
	if _, err := first.references.reserve(ctx, part, 0, command); err != nil {
		t.Fatal(err)
	}
	if record, err := second.resumeWorkflowDeletion(ctx, initial.workflowDeletionTicket, peerRuns, issues); !errors.Is(err, errWorkflowDeletePending) || record != initial {
		t.Fatalf("pending work did not preserve the original freeze: %+v %v", record, err)
	}
	if _, err := first.references.reserveOpenWorkflowReference(ctx, stalePart, staleEpoch, referenceFenceCommand("after-freeze", 0)); !errors.Is(err, errWorkflowReferenceStale) {
		t.Fatalf("a reference target read before the freeze bypassed the closed shard: %v", err)
	}
	if err := second.references.settleConfirmed(ctx, part, command); err != nil {
		t.Fatal(err)
	}
	if record, err := second.resumeWorkflowDeletion(ctx, initial.workflowDeletionTicket, peerRuns, issues); err != nil || record.phase != workflowDeleteAborted {
		t.Fatalf("the real Run reference did not abort the deletion: %+v %v", record, err)
	}
	if err := first.references.freezeWorkflowShard(ctx, initial.workflowDeletionTicket, part); !errors.Is(err, errWorkflowDeleteStale) {
		t.Fatalf("a delayed first attempt re-froze the restored shard: %v", err)
	}
	t.Run("one-serial-fetch-for-heads-and-reopened-control", func(t *testing.T) {
		cluster, err := testScyllaConnection(t, keyspace).cluster()
		if err != nil {
			t.Fatal(err)
		}
		observer := &workflowReferenceReadObserver{}
		cluster.QueryObserver = observer
		reader, err := cluster.CreateSession()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(reader.Close)
		catalog := &WorkflowsRepo{session: reader, authority: first.authority}
		target, epoch, err := catalog.workflowReferenceTarget(ctx, definition.ID, project.ID, &definition)
		if err != nil || target != stalePart || epoch != 2 {
			t.Fatalf("reference after abort lost the ordinary head or reopened epoch: %+v %d %v", target, epoch, err)
		}
		// The partition has a regular head, generic tombstone, control row
		// and a terminal receipt. Only the first three belong to this read.
		if selects, rows := observer.selects.Load(), observer.rows.Load(); selects != 1 || rows != 3 {
			t.Fatalf("reference targeting performed %d CQL selects and read %d rows, want one select for three rows", selects, rows)
		}
	})
	t.Run("reference-target-preserves-generic-precedence-and-rejects-corrupt-control", func(t *testing.T) {
		const id = "reference-head-precedence"
		ordinary := saveScyllaWorkflow(t, first, domain.WorkflowDefinition{ID: id, Name: "Regular", ProjectID: project.ID, AutoSelectSandbox: true})
		if err := first.PutGenericTemplate(workflowstore.GenericTemplate{Workflow: domain.WorkflowDefinition{
			ID: id, Name: "Generic", AutoSelectSandbox: true,
		}}); err != nil {
			t.Fatal(err)
		}
		control, err := first.readWorkflowDeletion(ctx, id, workflowDeleteControlKey)
		if err != nil || control.phase != workflowDeleteOpen {
			t.Fatalf("fixture has no open control row: %v", err)
		}
		applied, err := session.QueryWithContext(ctx, "UPDATE "+first.authority+
			" SET payload=? WHERE workflow_id=? AND generic=false AND revision_key=? IF row_version=?",
			[]byte("invalid json"), id, workflowDeleteControlKey, control.version).
			Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).MapScanCAS(make(map[string]any))
		if err != nil || !applied {
			t.Fatalf("fixture could not install malformed control payload: %v", err)
		}
		generic, found := second.GenericWorkflowByID(id)
		if !found {
			t.Fatal("fixture has no generic head")
		}
		if target, epoch, err := second.workflowReferenceTarget(ctx, id, project.ID, &generic); err != nil || target.generation != 0 || epoch != 0 {
			t.Fatalf("generic head entered the ordinary deletion coordinator: %+v %d %v", target, epoch, err)
		}
		_, _, err = second.workflowReferenceTarget(ctx, id, project.ID, &ordinary)
		requireScyllaWorkflowError(t, err, apperr.Conflict)

		row, err := first.row(ctx, id, true, 0)
		if err != nil || !row.live() {
			t.Fatalf("fixture generic head is unavailable: %v", err)
		}
		batch := first.workflowWriteBatch(ctx)
		first.updateWorkflowHead(batch, row, workflowRow{
			id: id, generic: true, deleted: true, version: row.version + 1, op: gocql.TimeUUID(), updatedNS: time.Now().UnixNano(),
		})
		applied, iter, err := session.MapExecuteBatchCAS(batch, make(map[string]any))
		if iter != nil {
			err = errors.Join(err, iter.Close())
		}
		if err != nil || !applied {
			t.Fatalf("fixture could not replace the generic head with a tombstone: %v", err)
		}
		if _, _, err := second.workflowReferenceTarget(ctx, id, project.ID, &ordinary); !errors.Is(err, errWorkflowRowInvalid) {
			t.Fatalf("ordinary reference accepted malformed deletion control after seeing the generic tombstone: %v", err)
		}
	})
	if err := runs.TryAcquireRunLease(active.ID, "workflow-delete-runner", 0, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	terminal, found := runs.RunState(active.ID)
	if !found {
		t.Fatal("leased Run is missing")
	}
	terminal.Status = "succeeded"
	if err := runs.PutRun(terminal); err != nil {
		t.Fatal(err)
	}
	issue := domain.Issue{ID: "delete-coordinator-issue", ProjectID: project.ID, Title: "Open dependent requirement", WorkflowID: definition.ID}
	if err := issues.PutIssueForScope(ctx, issue, "", false); err != nil {
		t.Fatal(err)
	}
	blocked, err := first.beginWorkflowDeletion(ctx, definition)
	if err != nil || blocked.openEpoch != 2 || blocked.operation == initial.operation {
		t.Fatalf("a later operation did not use a new epoch and identity: %+v %v", blocked, err)
	}
	if record, err := first.resumeWorkflowDeletion(ctx, blocked.workflowDeletionTicket, runs, issues); err != nil || record.phase != workflowDeleteAborted {
		t.Fatalf("the real Issue reference did not abort the deletion: %+v %v", record, err)
	}
	saveScyllaWorkflow(t, first, domain.WorkflowDefinition{ID: "replacement-loop", Name: "Replacement", ProjectID: project.ID, AutoSelectSandbox: true})
	if _, err := issues.PatchIssue(issue.ID, func(current *domain.Issue) error {
		current.WorkflowID = "replacement-loop"
		current.SOPBindings = nil
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	edit = saveScyllaWorkflow(t, second, edit)
	final, err := first.beginWorkflowDeletion(ctx, edit)
	if err != nil || final.openEpoch != 4 || final.revision != edit.Revision {
		t.Fatalf("could not freeze the latest edited snapshot: %+v %v", final, err)
	}
	if err := first.references.freezeWorkflowShard(ctx, final.workflowDeletionTicket, part); err != nil {
		t.Fatal(err)
	}
	result, err := second.resumeWorkflowDeletion(ctx, final.workflowDeletionTicket, peerRuns, issues)
	if err != nil || result.phase != workflowDeleteCommitted {
		t.Fatalf("a different API could not resume and complete the deletion: %+v %v", result, err)
	}
	if _, found := first.Workflow(definition.ID); found {
		t.Fatal("committed deletion left the old definition visible")
	}
	history, err := first.row(ctx, edit.ID, false, edit.Revision)
	if err != nil || !history.live() || history.generation != final.generation {
		t.Fatalf("deletion lost the latest historical snapshot: %+v %v", history, err)
	}
	recreated := saveScyllaWorkflow(t, first, domain.WorkflowDefinition{ID: edit.ID, Name: "New generation", ProjectID: project.ID, AutoSelectSandbox: true})
	if replay, err := first.resumeWorkflowDeletion(ctx, final.workflowDeletionTicket, runs, issues); err != nil || replay != result {
		t.Fatalf("recreating the ID changed its old deletion receipt: %+v %v", replay, err)
	}
	if current, found := second.Workflow(recreated.ID); !found || current.Revision != recreated.Revision || current.Name != recreated.Name {
		t.Fatal("replaying a deleted generation touched its replacement")
	}

	t.Run("lost-run-acknowledgement-is-reconciled-from-primary-authority", func(t *testing.T) {
		for _, published := range []bool{false, true} {
			name := fmt.Sprintf("recovery-published-%t", published)
			t.Run(name, func(t *testing.T) {
				proposal := scyllaRunFixture(project.ID)
				wf := saveScyllaWorkflow(t, first, domain.WorkflowDefinition{ID: name, Name: name, ProjectID: project.ID,
					AutoSelectSandbox: true, Nodes: proposal.WorkflowSnapshot.Nodes})
				proposal.WorkflowID, proposal.WorkflowSnapshot = wf.ID, wf
				dispatch := runstore.Dispatch{ProjectID: project.ID, DispatchKey: name, Fingerprint: strings.Repeat("a", 64)}
				ref, err := runs.reserveWorkflowRunReference(ctx, runCommand{run: proposal, version: 1,
					projectID: dispatch.ProjectID, key: dispatch.DispatchKey, fingerprint: dispatch.Fingerprint})
				if err != nil || ref == nil || ref.receipt.settled {
					t.Fatalf("could not prepare the original unresolved Run reference: %+v %v", ref, err)
				}
				var runID string
				if published {
					// Use the same primary writer while simulating interruption
					// after its CAS and before it confirms the reference receipt.
					writer := *runs
					writer.workflowReferences = nil
					run, created, err := writer.CreateDispatchedRunContext(ctx, proposal, dispatch)
					if err != nil || !created {
						t.Fatalf("could not publish the original primary Run: %s %v", run.ID, err)
					}
					runID = run.ID
				}
				frozen, err := first.beginWorkflowDeletion(ctx, wf)
				if err != nil {
					t.Fatal(err)
				}
				decision, err := second.resumeWorkflowDeletion(ctx, frozen.workflowDeletionTicket, peerRuns, issues)
				want := workflowDeleteCommitted
				if published {
					want = workflowDeleteAborted
				}
				if err != nil || decision.phase != want {
					t.Fatalf("the primary Run did not determine the deletion outcome: %+v %v", decision, err)
				}
				key, _ := ref.receipt.command.address()
				if receipt, err := second.references.readReceipt(ctx, ref.partition, key); err != nil || !receipt.settled {
					t.Fatalf("the recovered receipt remained pending: %+v %v", receipt, err)
				}
				replay, _, err := peerRuns.CreateDispatchedRunContext(ctx, proposal, dispatch)
				if published && (err != nil || replay.ID != runID) || !published && !errors.Is(err, runstore.ErrRunDispatchSealed) {
					t.Fatalf("the original request did not replay its durable outcome: %s %v", replay.ID, err)
				}
			})
		}
	})
	t.Run("issue-binding-recovery-seals-only-the-original-edit", func(t *testing.T) {
		readerAccounts, err := OpenAccountsRepo(ctx, peer, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		readerProjects, err := OpenProjectsRepo(ctx, peer, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		peerIssues, err := OpenIssuesRepo(ctx, peer, keyspace, readerProjects, readerAccounts)
		if err != nil {
			t.Fatal(err)
		}
		for _, published := range []bool{false, true} {
			name := fmt.Sprintf("binding-published-%t", published)
			t.Run(name, func(t *testing.T) {
				wf := saveScyllaWorkflow(t, first, domain.WorkflowDefinition{ID: name, Name: name, ProjectID: project.ID, AutoSelectSandbox: true})
				id := name + "-issue"
				if err := issues.PutIssueForScope(ctx, domain.Issue{ID: id, ProjectID: project.ID, Title: "Original requirement"}, "", false); err != nil {
					t.Fatal(err)
				}
				if saved, found := issues.Issue(id); !found || saved.WorkflowID != "" {
					t.Fatalf("Issue creation fabricated a binding to an uninstalled default: %t %q", found, saved.WorkflowID)
				}
				missing := domain.Issue{ID: name + "-missing", ProjectID: project.ID, Title: "Explicit unavailable LOOP", WorkflowID: "explicit-missing-loop"}
				requireScyllaWorkflowError(t, issues.PutIssueForScope(ctx, missing, "", false), apperr.NotFound)
				if _, found := issues.Issue(missing.ID); found {
					t.Fatal("an explicit missing LOOP left behind a dangling Issue binding")
				}
				closedID := name + "-closed"
				closed := domain.Issue{ID: closedID, ProjectID: project.ID, Title: "Closed requirement", WorkflowID: wf.ID, Status: "closed"}
				if err := issues.PutIssueForScope(ctx, closed, "", false); err != nil {
					t.Fatal(err)
				}
				previous, found, err := issues.issueRecord(ctx, id, issuePayload)
				if err != nil || !found {
					t.Fatalf("missing authoritative Issue: %v", err)
				}
				proposed, err := previous.issue()
				if err != nil {
					t.Fatal(err)
				}
				proposed.SOPBindings = []domain.IssueSOPBinding{{WorkflowID: wf.ID}}
				payload, err := json.Marshal(proposed)
				if err != nil {
					t.Fatal(err)
				}
				mutation, err := issues.reserveIssueWorkflowChanges(ctx, previous, proposed, payload, gocql.TimeUUID())
				if err != nil || mutation == nil || len(mutation.references) != 1 {
					t.Fatalf("the original Issue edit did not reserve its secondary binding: %+v %v", mutation, err)
				}
				newBatch := func() *gocql.Batch {
					batch := issues.issueExecutionBatch(ctx)
					batch.Query("UPDATE "+issues.authority+" SET revision=?,operation_id=?,payload=?"+
						" WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?",
						mutation.locator.Revision, mutation.operation, payload, id, previous.revision, previous.project)
					return batch
				}
				if published {
					// Persist the Issue edit and its receipt, then simulate a crash
					// before settlement in the workflow reference partition.
					batch := newBatch()
					if err := issues.insertIssueWorkflowOutcome(batch, mutation, issueWorkflowApplied); err != nil {
						t.Fatal(err)
					}
					if applied, err := issues.applyIssueDispatchBatch(batch); err != nil || !applied {
						t.Fatalf("the Issue edit was not published: %t %v", applied, err)
					}
				}
				frozen, err := second.beginWorkflowDeletion(ctx, wf)
				if err != nil {
					t.Fatal(err)
				}
				closedRow, found, err := peerIssues.issueRecord(ctx, closedID, issuePayload|issueExecution)
				if err != nil || !found {
					t.Fatalf("missing previously closed Issue: %v", err)
				}
				reopened, err := closedRow.issue()
				if err != nil {
					t.Fatal(err)
				}
				reopened.Status = "todo"
				if applied, err := peerIssues.commitIssueClosure(ctx, closedRow, reopened, nil); applied || !errors.Is(err, errWorkflowReferenceStale) {
					t.Fatalf("a reopening created a reference after the workflow was frozen: %t %v", applied, err)
				}
				decision, err := second.resumeWorkflowDeletion(ctx, frozen.workflowDeletionTicket, peerRuns, peerIssues)
				want, marker := workflowDeleteCommitted, issueWorkflowSealed
				if published {
					want, marker = workflowDeleteAborted, issueWorkflowApplied
				}
				if err != nil || decision.phase != want {
					t.Fatalf("the Issue result did not determine deletion: %+v %v", decision, err)
				}
				if state, err := peerIssues.readIssueWorkflowOutcome(ctx, mutation); err != nil || state != marker {
					t.Fatalf("the original Issue receipt was not durable: %q %v", state, err)
				}
				if applied, err := issues.applyIssueWorkflowMutation(ctx, newBatch(), mutation); err != nil || applied != published {
					t.Fatalf("late edit did not replay the original Issue outcome: %t %v", applied, err)
				}
				current, found := issues.Issue(id)
				if !found || slices.Contains(issuestore.OpenWorkflowIDs(current), wf.ID) != published {
					t.Fatalf("the delayed mutation changed whether the Issue used this workflow: %t %+v", found, current.SOPBindings)
				}
				if _, err := issues.PatchIssue(id, func(next *domain.Issue) error { next.Title = "Independent edit"; return nil }); err != nil {
					t.Fatalf("operation-specific marker poisoned a subsequent Issue edit: %v", err)
				}
			})
		}
	})
}

func referenceFenceCommand(prefix string, shard int) workflowReferenceCommand {
	for suffix := 0; ; suffix++ {
		command := workflowReferenceCommand{kind: "dispatch", key: fmt.Sprintf("%s-%d", prefix, suffix),
			fingerprint: strings.Repeat("a", 64)}
		if _, bucket := command.address(); bucket == shard {
			command.op = gocql.TimeUUID()
			return command
		}
	}
}
