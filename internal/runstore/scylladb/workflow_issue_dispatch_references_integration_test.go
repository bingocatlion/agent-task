// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

func testWorkflowReferenceIssueDispatches(t *testing.T) scyllaIssueDispatchFixture {
	t.Helper()
	f := testFixedAdmissionCoordinator(t)
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	installTestWorkflowReferenceCatalog(t, f.ctx, f.first.runs.session, keyspace)
	reopen := func(session *gocql.Session) *FixedAdmissionCoordinator {
		t.Helper()
		runners := openTestRunners(t, f.ctx, session, keyspace)
		runs, err := OpenRunsRepo(f.ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		coordinator, err := OpenFixedAdmissionCoordinator(f.ctx, session, keyspace, runs, runners)
		if err != nil {
			t.Fatal(err)
		}
		return coordinator
	}
	f.first, f.peer = reopen(f.first.runs.session), reopen(f.peer.runs.session)
	return openTestScyllaIssueDispatches(t, f, keyspace)
}

func TestScyllaExecutionWorkflowIssueDispatchFences(t *testing.T) {
	f := testWorkflowReferenceIssueDispatches(t)
	keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
	workflows, err := OpenWorkflowsRepo(f.ctx, f.peer.runs.session, keyspace, workflowstore.Lookups{})
	if err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"uncommitted", issueDispatchReserved, issueDispatchArmed, issueDispatchPublished} {
		t.Run(state, func(t *testing.T) {
			f.seedIssue(t, "workflow-issue-"+state)
			command, draft := f.prepareFixtureDispatch(t, "workflow-issue-"+state, "dispatch-"+state, "primary", f.actor)
			definition := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{ID: "issue-dispatch-loop-" + state,
				Name: "Disposable dispatch LOOP", ProjectID: f.project.ID, Nodes: draft.WorkflowSnapshot.Nodes})
			definition, err := workflows.PublishWorkflow(definition.ID)
			if err != nil {
				t.Fatal(err)
			}
			draft.WorkflowID, draft.WorkflowSnapshot = definition.ID, definition
			draft.WorkflowSnapshot.SandboxSnapshot = domain.RunnerSandbox(domain.SandboxProfile{ID: "native-fixture", Name: "Native fixture", Driver: domain.SandboxDriverNative})
			draft.ExecutionContext.WorkflowID, draft.ExecutionContext.WorkflowVersion = definition.ID, definition.Version
			draft.ExecutionContext.TaskID = command.TaskID(definition.ID)
			row, receipt := f.prepareFixtureReceipt(t, f.left, command, draft)
			operation, err := gocql.RandomUUID()
			if err != nil {
				t.Fatal(err)
			}
			var pending *issueWorkflowMutation
			if state == "uncommitted" {
				pending, err = f.left.issues.reserveIssueDispatchWorkflow(f.ctx, &receipt, operation)
				if err != nil || pending == nil {
					t.Fatalf("reserve reference before the Issue write: %v", err)
				}
			} else {
				if applied, err := f.left.issues.beginIssueDispatch(f.ctx, row, receipt); err != nil || !applied {
					t.Fatalf("reserve real Issue: %t, %v", applied, err)
				}
				receipt = readWorkflowDispatchFixtureReceipt(t, f, command.DispatchIntent, issueDispatchReserved)
			}

			if state == issueDispatchArmed || state == issueDispatchPublished {
				row, _, err := f.left.dispatchIssue(f.ctx, command.DispatchIntent)
				if err != nil {
					t.Fatal(err)
				}
				if applied, err := f.left.issues.decideIssueDispatch(f.ctx, row, receipt, ""); err != nil || !applied {
					t.Fatalf("arm original Issue: %t, %v", applied, err)
				}
				receipt = readWorkflowDispatchFixtureReceipt(t, f, command.DispatchIntent, issueDispatchArmed)
				// Publish a canonical Run first in both cases. Only the second
				// has the corresponding Issue publication when deletion begins.
				run, err := f.first.runs.allocateIssueDispatch(f.ctx, f.left.issues, receipt)
				if err != nil || run.ID != receipt.Task.RunID {
					t.Fatalf("allocate Run for the original Issue: %v", err)
				}
				if state == issueDispatchPublished {
					row, issue, err := f.left.dispatchIssue(f.ctx, command.DispatchIntent)
					if err != nil {
						t.Fatal(err)
					}
					if applied, err := f.left.issues.publishIssueDispatch(f.ctx, row, issue, receipt, run); err != nil || !applied {
						t.Fatalf("publish Issue before its reference confirmation: %t, %v", applied, err)
					}
				}
			}

			ticket, err := workflows.beginWorkflowDeletion(f.ctx, definition)
			if err != nil {
				t.Fatal(err)
			}
			f.seedIssue(t, "workflow-new-"+state)
			freshCommand, freshDraft := f.prepareFixtureDispatch(t, "workflow-new-"+state, "blocked-"+state, "primary", f.actor)
			freshDraft.WorkflowID, freshDraft.WorkflowSnapshot = definition.ID, draft.WorkflowSnapshot
			freshDraft.ExecutionContext.WorkflowID, freshDraft.ExecutionContext.WorkflowVersion = definition.ID, definition.Version
			freshDraft.ExecutionContext.TaskID = freshCommand.TaskID(definition.ID)
			freshRow, freshReceipt := f.prepareFixtureReceipt(t, f.left, freshCommand, freshDraft)
			if applied, err := f.left.issues.beginIssueDispatch(f.ctx, freshRow, freshReceipt); applied || !errors.Is(err, errWorkflowReferenceStale) {
				t.Fatalf("frozen workflow accepted a new Issue dispatch: %t, %v", applied, err)
			}
			finished, err := workflows.resumeWorkflowDeletion(f.ctx, ticket.workflowDeletionTicket, f.peer.runs, f.right.issues)
			if err != nil {
				t.Fatal(err)
			}
			switch state {
			case "uncommitted":
				if finished.phase != workflowDeleteCommitted {
					t.Fatalf("an unpublished attempt blocked deletion: %v", finished.phase)
				}
				if applied, err := f.left.issues.commitIssueDispatchReservation(f.ctx, row, receipt, operation, pending); err != nil || applied {
					t.Fatalf("sealed original Issue write was applied: %t, %v", applied, err)
				}
				if _, found, err := f.left.issues.readIssueDispatch(f.ctx, command.IssueID, command.Key); err != nil || found {
					t.Fatalf("late original Issue write left a receipt: %t, %v", found, err)
				}
			case issueDispatchReserved:
				if finished.phase != workflowDeleteCommitted {
					t.Fatalf("a denied unarmed Issue blocked deletion: %v", finished.phase)
				}
				denied := readWorkflowDispatchFixtureReceipt(t, f, command.DispatchIntent, issueDispatchDenied)
				if denied.Denial != "workflow" || denied.Task.ID != receipt.Task.ID {
					t.Fatalf("wrong denial receipt: %q", denied.Denial)
				}
				if _, err := f.peer.runs.RunForDispatch(command.ProjectID, command.RunDispatchKey(), command.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
					t.Fatalf("unarmed Issue created an execution Run: %v", err)
				}
			case issueDispatchArmed, issueDispatchPublished:
				if finished.phase != workflowDeleteAborted {
					t.Fatalf("published original references did not prevent deletion: %v", finished.phase)
				}
				published := readWorkflowDispatchFixtureReceipt(t, f, command.DispatchIntent, issueDispatchPublished)
				result, err := f.right.LookupIssueDispatch(f.ctx, command.DispatchIntent)
				if err != nil || result.Task.ID != published.Task.ID || result.Run.ID != receipt.Task.RunID || result.Run.Input != draft.Input {
					t.Fatalf("replay did not return the canonical Issue and Run: %v", err)
				}
			}
		})
	}
}

func TestScyllaExecutionWorkflowCalendarDispatchFences(t *testing.T) {
	f := openTestScyllaIssueCalendar(t, testWorkflowReferenceIssueDispatches(t))
	lease, original := f.stageScheduledIssue(t)
	reserved := readWorkflowDispatchFixtureReceipt(t, f.scyllaIssueDispatchFixture, original.Intent, issueDispatchReserved)
	row, issue, err := f.left.dispatchIssue(f.ctx, original.Intent)
	if err != nil {
		t.Fatal(err)
	}
	denial, err := f.left.checkScheduledIssueReservation(f.ctx, row, issue, reserved, &lease)
	if err != nil || denial != "" {
		t.Fatalf("calendar lease did not authorize the original reservation: %q, %v", denial, err)
	}
	if applied, err := f.left.issues.decideIssueDispatch(f.ctx, row, reserved, ""); err != nil || !applied {
		t.Fatalf("arm the exact calendar receipt: %t, %v", applied, err)
	}
	head := f.head(t, f.job.ID)
	f.retime(t, head, lease.ID.DueAt, head.now.Add(-time.Second).UnixMilli())
	ticket, err := f.successor.workflows.beginWorkflowDeletion(f.ctx, f.workflow)
	if err != nil {
		t.Fatal(err)
	}
	finished, err := f.successor.workflows.resumeWorkflowDeletion(f.ctx, ticket.workflowDeletionTicket, f.peer.runs, f.right.issues)
	if err != nil || finished.phase != workflowDeleteAborted {
		t.Fatalf("authorized timer did not retain its original workflow: %v, %v", finished.phase, err)
	}
	published := readWorkflowDispatchFixtureReceipt(t, f.scyllaIssueDispatchFixture, original.Intent, issueDispatchPublished)
	if published.Task.ID != original.Task.ID || published.Task.RunID != original.Task.RunID {
		t.Fatal("deletion recovery replaced the original calendar dispatch")
	}
	if _, err := f.left.ReplayIssueOccurrence(f.ctx, lease); !errors.Is(err, issuestore.ErrCalendarLost) {
		t.Fatalf("recovery let the old calendar lease complete: %v", err)
	}
	f.successor.claimCursor = issueCalendarDueCursor{bucket: issueCalendarDueBucket(f.job.ID)}
	reclaimed, found, err := f.successor.ClaimIssueOccurrence(f.ctx)
	if err != nil || !found || reclaimed.ID != lease.ID || reclaimed.Generation != lease.Generation+1 {
		t.Fatalf("the next calendar worker did not claim the same occurrence: %+v, %t, %v", reclaimed, found, err)
	}
	result, err := f.right.ReplayIssueOccurrence(f.ctx, issuestore.CalendarLease{ID: reclaimed.ID, Generation: reclaimed.Generation})
	if err != nil || result.Task.ID != original.Task.ID || result.Run.ID != original.Task.RunID {
		t.Fatalf("replacement lease did not complete the original Task and Run: %v", err)
	}
}

func TestScyllaExecutionWorkflowCalendarAuthorizedReservationSettlesDenial(t *testing.T) {
	f := openTestScyllaIssueCalendar(t, testWorkflowReferenceIssueDispatches(t))
	lease, original := f.stageScheduledIssue(t)
	reserved := readWorkflowDispatchFixtureReceipt(t, f.scyllaIssueDispatchFixture, original.Intent, issueDispatchReserved)
	row, issue, err := f.left.dispatchIssue(f.ctx, original.Intent)
	if err != nil {
		t.Fatal(err)
	}
	denial, err := f.left.checkScheduledIssueReservation(f.ctx, row, issue, reserved, &lease)
	if err != nil || denial != "" {
		t.Fatalf("could not persist calendar authorization before the Issue decision: %q, %v", denial, err)
	}
	ticket, err := f.successor.workflows.beginWorkflowDeletion(f.ctx, f.workflow)
	if err != nil {
		t.Fatal(err)
	}
	result, err := f.successor.workflows.resumeWorkflowDeletion(f.ctx, ticket.workflowDeletionTicket, f.peer.runs, f.right.issues)
	if err != nil || result.phase != workflowDeleteAborted {
		t.Fatalf("open Issue binding did not abort deletion: %v, %v", result.phase, err)
	}
	denied := readWorkflowDispatchFixtureReceipt(t, f.scyllaIssueDispatchFixture, original.Intent, issueDispatchDenied)
	if denied.Denial != "workflow" {
		t.Fatalf("expected a durable workflow denial, got %q", denied.Denial)
	}
	occurrence, found, err := f.successor.readOccurrence(f.ctx, lease.ID, f.job.ProjectID)
	if err != nil || !found || occurrence.AuthorizedRevision != reserved.HeadRevision || occurrence.Value.Status != "claimed" {
		t.Fatalf("original calendar authorization was not retained: found=%t err=%v", found, err)
	}
	if _, err := f.right.ReplayIssueOccurrence(f.ctx, lease); !errors.Is(err, issuestore.ErrDispatchBlocked) {
		t.Fatalf("replay did not return the original workflow denial: %v", err)
	}
	if err := f.successor.FailIssueOccurrence(f.ctx, lease, "authority_revoked"); !errors.Is(err, ErrIssueCalendarPublicationPending) {
		t.Fatalf("a different terminal reason overrode the original denial: %v", err)
	}
	if err := f.successor.FailIssueOccurrence(f.ctx, lease, "issue_ineligible"); err != nil {
		t.Fatalf("could not settle the original authorized occurrence as skipped: %v", err)
	}
	occurrences, err := f.successor.ListIssueOccurrences(f.ctx, f.job.ProjectID, f.job.ID)
	if err != nil || len(occurrences) != 1 || occurrences[0].ID != lease.ID || occurrences[0].Status != "skipped" ||
		occurrences[0].Reason != "issue_ineligible" || occurrences[0].RunID != "" || occurrences[0].TaskID != "" {
		t.Fatalf("calendar did not record the original terminal skip: %+v, %v", occurrences, err)
	}
	if _, err := f.peer.runs.RunForDispatch(original.Intent.ProjectID, original.Intent.RunDispatchKey(),
		original.Intent.Fingerprint); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("denied reservation left a native Run: %v", err)
	}
}

func readWorkflowDispatchFixtureReceipt(t *testing.T, f scyllaIssueDispatchFixture, intent issuestore.DispatchIntent,
	state string,
) scyllaIssueDispatchReceipt {
	t.Helper()
	receipt, found, err := f.right.issues.readIssueDispatch(f.ctx, intent.IssueID, intent.Key)
	if err != nil || !found || receipt.State != state || receipt.WorkflowFence == nil {
		t.Fatalf("expected durable %s receipt: found=%t state=%q err=%v", state, found, receipt.State, err)
	}
	return receipt
}
