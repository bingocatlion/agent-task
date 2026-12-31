// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

type fixedAttachClockObserverKey struct{}

type fixedAttachQueryObserver struct {
	table                                               string
	clockReads, serialReads, guardedWrites, plainWrites atomic.Int32
}

func (o *fixedAttachQueryObserver) ObserveQuery(ctx context.Context, query gocql.ObservedQuery) {
	statement := query.Statement
	switch {
	case strings.HasPrefix(statement, "SELECT command_state,command_version,operation_id,toUnixTimestamp(now()) FROM "+o.table):
		o.clockReads.Add(1)
		if afterClock, ok := ctx.Value(fixedAttachClockObserverKey{}).(func()); ok {
			afterClock()
		}
	case strings.HasPrefix(statement, "SELECT ") && strings.Contains(statement, " FROM "+o.table+" WHERE command_id = ?"):
		o.serialReads.Add(1)
	case strings.HasPrefix(statement, "UPDATE "+o.table+" SET command_state = ?"):
		if strings.Contains(statement, "IF command_version = ? AND operation_id = ? AND command_state = ?") {
			o.guardedWrites.Add(1)
		} else {
			o.plainWrites.Add(1)
		}
	}
}

func (o *fixedAttachQueryObserver) counts() [4]int32 {
	return [4]int32{o.clockReads.Load(), o.serialReads.Load(), o.guardedWrites.Load(), o.plainWrites.Load()}
}

func TestScyllaExecutionFixedAdmissionAcknowledgedAttach(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_ATTACH_RF3") == "1" {
		replication = 3
	}
	f := testFixedAdmissionCoordinatorWithReplication(t, replication)
	cluster, err := testScyllaConnection(t, f.keyspace).cluster()
	if err != nil {
		t.Fatal(err)
	}
	observer := &fixedAttachQueryObserver{table: qualifiedTable(f.keyspace, runCommandTable)}
	cluster.QueryObserver = observer
	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	runs, err := OpenRunsRepo(f.ctx, session, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if !runs.supportsFixedDispatchMiss() {
		t.Fatal("fixture must use the ordinary fixed Runner catalog")
	}
	coordinator, err := OpenFixedAdmissionCoordinator(f.ctx, session, f.keyspace, runs, openTestRunners(t, f.ctx, session, f.keyspace))
	if err != nil {
		t.Fatal(err)
	}

	t.Run("fresh-submit-reads-clock-after-exact-q1", func(t *testing.T) {
		proposal, dispatch := coordinatorRun("attach-clock-fresh", f.actor)
		_, miss, err := coordinator.CheckFixedDispatchReplay(f.ctx, dispatch)
		if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
			t.Fatalf("obtain an exact replay miss: %v", err)
		}
		snapshot, err := coordinator.runners.projects.ReadDispatchProject(f.ctx, dispatch.ProjectID)
		if err != nil || snapshot == nil {
			t.Fatalf("capture project dispatch settings: %v", err)
		}
		runID, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
		if err != nil {
			t.Fatal(err)
		}
		op := admissionOperation(runID, 0, "enqueue")
		q1 := make(chan FixedAdmissionTicket, 1)
		ctx := context.WithValue(f.ctx, fixedAttachClockObserverKey{}, func() {
			ticket, found, err := f.peer.queue.ReadOperation(f.ctx, coordinatorRunner, op)
			if err != nil || !found || ticket.RunID != runID || ticket.State != FixedAdmissionQueued {
				t.Error("the independent session could not verify exact Q1 at the clock read")
			}
			select {
			case q1 <- ticket:
			default:
				t.Error("unexpected duplicate attach clock read")
			}
		})
		before := observer.counts()
		run, created, err := coordinator.SubmitPreparedDispatch(ctx, proposal, dispatch, snapshot, miss)
		wantEvents := len(proposal.Events) + 1
		if err != nil || !created || run.ID != runID || run.Revision != 2 || len(run.Events) != wantEvents {
			t.Fatalf("fresh submit did not attach once: created=%t revision=%d events=%d err=%v", created, run.Revision, len(run.Events), err)
		}
		var ticket FixedAdmissionTicket
		select {
		case ticket = <-q1:
		default:
			t.Fatal("fresh ordinary submit did not take its post-Q1 clock read")
		}
		if got := observer.counts(); got != [4]int32{before[0] + 1, before[1], before[2] + 1, before[3]} {
			t.Fatalf("fresh path queries = %v, previous = %v (clock, serial, guarded and plain writes)", got, before)
		}
		address, err := commandAddress(runID)
		if err != nil {
			t.Fatal(err)
		}
		written, err := f.peer.runs.readCommand(f.ctx, address)
		if err != nil || written.fixedAdmission == nil || written.fixedAdmission.Queued == nil ||
			*written.fixedAdmission.Queued != ticket || written.version != 2 ||
			len(written.run.Events) != wantEvents || written.run.Events[wantEvents-1].Type != "run.queue_ticket" ||
			!written.run.Events[wantEvents-1].Timestamp.Equal(run.UpdatedAt) || !written.run.UpdatedAt.Equal(run.UpdatedAt) {
			t.Fatalf("independent read did not see the exact attachment and event: %v", err)
		}

		before = observer.counts()
		replayed, created, err := coordinator.Submit(f.ctx, proposal, dispatch)
		if err != nil || created || replayed.ID != run.ID || replayed.Revision != run.Revision ||
			!replayed.UpdatedAt.Equal(run.UpdatedAt) || observer.clockReads.Load() != before[0] || observer.guardedWrites.Load() != before[2] {
			t.Fatalf("existing submission acquired fresh-write proof or changed replay: created=%t err=%v", created, err)
		}
	})

	t.Run("prepared-command-replay-uses-serial-attachment", func(t *testing.T) {
		proposal, dispatch := coordinatorRun("attach-clock-recovered", f.actor)
		prepared, created, err := f.peer.runs.CreateFixedAdmissionRun(f.ctx, proposal, dispatch)
		if err != nil || !created {
			t.Fatalf("prepare legacy submit for recovery: %v", err)
		}
		before := observer.counts()
		recovered, err := coordinator.ReplayFixedDispatch(f.ctx, dispatch)
		if err != nil || recovered.ID != prepared.ID || recovered.Revision != 2 {
			t.Fatalf("replay our prepared command: %v", err)
		}
		if got := observer.counts(); got != [4]int32{before[0], before[1] + 2, before[2], before[3] + 1} {
			t.Fatalf("recovery bypassed the original read/write path: got %v, previous %v", got, before)
		}
	})

	for _, raceAfterClock := range []bool{false, true} {
		name := "clock-mismatch-uses-fresh-serial"
		if raceAfterClock {
			name = "rejected-guarded-cas-uses-fresh-serial"
		}
		t.Run(name, func(t *testing.T) {
			proposal, dispatch := coordinatorRun("attach-"+name, f.actor)
			var proof fixedAdmissionInsert
			prepared, created, err := runs.createFixedAdmissionRunForSubmit(f.ctx, proposal, dispatch, nil, &proof)
			if err != nil || !created || proof.command.version != 1 {
				t.Fatalf("prepare an exact v1 command: %v", err)
			}
			ticket, err := coordinator.enqueueSubmittedRun(f.ctx, prepared, created)
			if err != nil {
				t.Fatal(err)
			}
			cancelled := make(chan domain.Run, 1)
			var started atomic.Bool
			cancelOnPeer := func() {
				if !started.CompareAndSwap(false, true) {
					t.Error("unexpected duplicate attach clock read")
					return
				}
				run, err := f.peer.CancelUnstarted(f.ctx, prepared.ID)
				if err != nil {
					t.Errorf("peer cancellation failed: %v", err)
				}
				cancelled <- run
			}
			ctx := f.ctx
			if raceAfterClock {
				ctx = context.WithValue(ctx, fixedAttachClockObserverKey{}, cancelOnPeer)
			} else {
				cancelOnPeer()
			}
			before := observer.counts()
			run, err := coordinator.attachFixedTicketAfterSubmit(ctx, ticket, &proof.command)
			var cancelledRun domain.Run
			select {
			case cancelledRun = <-cancelled:
			default:
				t.Fatal("peer cancellation did not run")
			}
			guarded := before[2]
			if raceAfterClock {
				guarded++
			}
			if got := observer.counts(); got != [4]int32{before[0] + 1, before[1] + 1, guarded, before[3]} {
				t.Fatalf("no safe fallback to fresh serial: got %v, previous %v", got, before)
			}
			if err != nil || run.ID != cancelledRun.ID || run.Status != "cancelled" || run.Revision != cancelledRun.Revision ||
				!run.UpdatedAt.Equal(cancelledRun.UpdatedAt) || len(run.Events) != len(cancelledRun.Events) {
				t.Fatalf("attachment replaced the peer's cancellation: err=%v", err)
			}
		})
	}

	t.Run("closed-context-cannot-mutate", func(t *testing.T) {
		proposal, dispatch := coordinatorRun("attach-clock-request-cancel", f.actor)
		var proof fixedAdmissionInsert
		run, created, err := runs.createFixedAdmissionRunForSubmit(f.ctx, proposal, dispatch, nil, &proof)
		if err != nil || !created || proof.command.version != 1 {
			t.Fatalf("prepare an exact v1 command: %v", err)
		}
		ticket, err := coordinator.enqueueSubmittedRun(f.ctx, run, created)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(f.ctx)
		cancel()
		_, originalErr := runs.AttachFixedRunTicket(ctx, ticket)
		_, err = coordinator.attachFixedTicketAfterSubmit(ctx, ticket, &proof.command)
		if originalErr == nil || err == nil || err.Error() != originalErr.Error() {
			t.Fatalf("cancelled request changed its original read error: got %v, want %v", err, originalErr)
		}
		current, err := f.peer.runs.readCommand(f.ctx, proof.command.address)
		if err != nil || current.version != 1 || current.operation != proof.command.operation ||
			current.fixedAdmission == nil || current.fixedAdmission.Queued != nil {
			t.Fatalf("cancelled request wrote an attachment: %v", err)
		}
	})
}
