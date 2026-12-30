// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

func testFixedAdmissionEnqueueEntry(t *testing.T, key string) fixedAdmissionEnqueueEntry {
	t.Helper()
	return fixedAdmissionEnqueueEntry{runID: fixedAdmissionTestRun(t, key), op: fixedAdmissionTestOperation(t)}
}

func assertFixedEnqueueBatchTickets(t *testing.T, runnerID string, entries []fixedAdmissionEnqueueEntry, results []fixedAdmissionEnqueueResult) []FixedAdmissionTicket {
	t.Helper()
	if len(results) != len(entries) {
		t.Fatalf("batch returned %d results, want %d", len(results), len(entries))
	}
	tickets := make([]FixedAdmissionTicket, len(results))
	for i, result := range results {
		ticket := result.ticket
		if result.err != nil || ticket.RunnerID != runnerID || ticket.RunID != entries[i].runID || ticket.OperationID != entries[i].op ||
			!validFixedAdmissionTicket(ticket) || ticket.State != FixedAdmissionQueued {
			t.Fatalf("entry %d did not receive its exact initial ticket: %+v", i, result)
		}
		tickets[i] = ticket
	}
	return tickets
}

func TestScyllaExecutionFixedAdmissionEnqueueBatchReplayAndFIFO(t *testing.T) {
	ctx, first, peer := testScyllaFixedAdmissionQueue(t)
	const runnerID = "fixed-batch-replay"
	entries := make([]fixedAdmissionEnqueueEntry, fixedAdmissionEnqueueBatchLimit)
	for i := range entries {
		entries[i] = testFixedAdmissionEnqueueEntry(t, fmt.Sprintf("batch-replay-%d", i))
	}
	tickets := assertFixedEnqueueBatchTickets(t, runnerID, entries, first.enqueueBatch(ctx, runnerID, entries))
	for i, ticket := range tickets {
		if ticket.Sequence != int64(i+1) {
			t.Fatalf("initial batch assigned %d to entry %d", ticket.Sequence, i)
		}
		if stored, found, err := peer.ReadOperation(ctx, runnerID, entries[i].op); err != nil || !found || stored != ticket {
			t.Fatalf("entry %d did not persist its immutable proof: found=%t err=%v", i, found, err)
		}
	}
	assertFixedAdmissionLoad(t, ctx, peer, runnerID, len(tickets), 0)
	if _, err := peer.Reserve(ctx, tickets[1], 1, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionNotHead) {
		t.Fatalf("out-of-order reservation was not refused: %v", err)
	}
	held, err := first.Reserve(ctx, tickets[0], 1, fixedAdmissionTestOperation(t))
	if err != nil || held.State != FixedAdmissionHeld || held.Sequence != tickets[0].Sequence {
		t.Fatalf("reservation did not preserve the first ticket: %+v, %v", held, err)
	}
	if _, err := peer.Reserve(ctx, tickets[1], 1, fixedAdmissionTestOperation(t)); !errors.Is(err, ErrFixedAdmissionAtCapacity) {
		t.Fatalf("next ticket exceeded the Runner's one slot: %v", err)
	}
	released, err := peer.Release(ctx, held, fixedAdmissionTestOperation(t))
	if err != nil || released.State != FixedAdmissionReleased || released.Sequence != tickets[0].Sequence {
		t.Fatalf("release did not preserve the first ticket: %+v, %v", released, err)
	}
	if err := first.AckPending(ctx, released); err != nil {
		t.Fatal(err)
	}
	if replay := assertFixedEnqueueBatchTickets(t, runnerID, entries, peer.enqueueBatch(ctx, runnerID, entries)); !slices.Equal(replay, tickets) {
		t.Fatalf("batch replay changed the original receipts: %+v", replay)
	}
	if latest, found, err := first.ReadTicket(ctx, runnerID, tickets[0].RunID); err != nil || !found || latest != released {
		t.Fatalf("batch replay changed the current released ticket: found=%t err=%v", found, err)
	}
	head, found, err := peer.Head(ctx, runnerID)
	if err != nil || !found || head != tickets[1] {
		t.Fatalf("settlement did not advance FIFO to the next original ticket: %+v, %v", head, err)
	}
	assertFixedAdmissionLoad(t, ctx, first, runnerID, len(tickets)-1, 0)

	// Exercise lost-response recovery against actual receipts after the
	// first ticket has advanced. Neither a forged sequence nor an absent
	// operation may be inferred from the other batch entries.
	missing := testFixedAdmissionEnqueueEntry(t, "batch-uncommitted")
	proofs := []fixedAdmissionEvidence{{Ticket: tickets[0]}, {Ticket: tickets[1]}, {Ticket: tickets[2]}}
	proofs[1].Ticket.Sequence++
	proofs[2].Ticket.RunID, proofs[2].Ticket.OperationID = missing.runID, missing.op
	recovered := make([]fixedAdmissionEnqueueResult, len(proofs))
	failedContext, cancel := context.WithCancel(ctx)
	cancel()
	peer.finishFixedEnqueueBatch(failedContext, []fixedAdmissionEnqueueEntry{entries[0], entries[1], missing}, []int{0, 1, 2}, recovered, proofs, true)
	if recovered[0].err != nil || recovered[0].ticket != tickets[0] || !errors.Is(recovered[1].err, ErrFixedAdmissionConflict) ||
		!errors.Is(recovered[2].err, ErrFixedAdmissionCommitUnknown) {
		t.Fatalf("unexpected ambiguous batch recovery: %+v", recovered)
	}
}

func TestScyllaExecutionFixedAdmissionEnqueueBatchIsolatesConflicts(t *testing.T) {
	ctx, first, peer := testScyllaFixedAdmissionQueue(t)
	const runnerID = "fixed-batch-conflict"
	original := testFixedAdmissionEnqueueEntry(t, "batch-original")
	firstTicket, err := first.Enqueue(ctx, runnerID, original.runID, original.op)
	if err != nil {
		t.Fatal(err)
	}
	fresh := testFixedAdmissionEnqueueEntry(t, "batch-fresh")
	entries := []fixedAdmissionEnqueueEntry{original, original, fresh}
	results := assertFixedEnqueueBatchTickets(t, runnerID, entries, peer.enqueueBatch(ctx, runnerID, entries))
	if results[0] != firstTicket || results[1] != firstTicket || results[2].Sequence != firstTicket.Sequence+1 {
		t.Fatalf("pre-existing duplicate changed FIFO positions: %+v", results)
	}

	wrongOp := fixedAdmissionEnqueueEntry{runID: original.runID, op: fixedAdmissionTestOperation(t)}
	wrongRun := fixedAdmissionEnqueueEntry{runID: fixedAdmissionTestRun(t, "batch-wrong-run"), op: original.op}
	next := testFixedAdmissionEnqueueEntry(t, "batch-after-conflicts")
	conflicts := peer.enqueueBatch(ctx, runnerID, []fixedAdmissionEnqueueEntry{wrongOp, next, wrongRun})
	if len(conflicts) != 3 || !errors.Is(conflicts[0].err, ErrFixedAdmissionConflict) || !errors.Is(conflicts[2].err, ErrFixedAdmissionConflict) {
		t.Fatalf("pre-existing conflicts were not isolated: %+v", conflicts)
	}
	nextTicket := assertFixedEnqueueBatchTickets(t, runnerID, []fixedAdmissionEnqueueEntry{next}, conflicts[1:2])[0]
	if nextTicket.Sequence != firstTicket.Sequence+2 {
		t.Fatalf("unrelated new entry did not take the next FIFO position: %+v", nextTicket)
	}

	newCollision := testFixedAdmissionEnqueueEntry(t, "batch-new-collision")
	wrongOp.runID, wrongRun.op = newCollision.runID, newCollision.op
	local := first.enqueueBatch(ctx, runnerID, []fixedAdmissionEnqueueEntry{newCollision, wrongOp, wrongRun})
	if len(local) != 3 || !errors.Is(local[1].err, ErrFixedAdmissionConflict) || !errors.Is(local[2].err, ErrFixedAdmissionConflict) {
		t.Fatalf("conflicting items submitted together already shared rows: %+v", local)
	}
	localTicket := assertFixedEnqueueBatchTickets(t, runnerID, []fixedAdmissionEnqueueEntry{newCollision}, local[:1])[0]
	if localTicket.Sequence != nextTicket.Sequence+1 {
		t.Fatalf("in-batch conflicts left a FIFO gap: %+v", localTicket)
	}
	alias := testFixedAdmissionEnqueueEntry(t, "batch-new-duplicate")
	tail := testFixedAdmissionEnqueueEntry(t, "batch-after-new-duplicate")
	entries = []fixedAdmissionEnqueueEntry{alias, alias, tail}
	duplicates := assertFixedEnqueueBatchTickets(t, runnerID, entries, peer.enqueueBatch(ctx, runnerID, entries))
	if duplicates[0] != duplicates[1] || duplicates[0].Sequence != localTicket.Sequence+1 || duplicates[2].Sequence != localTicket.Sequence+2 {
		t.Fatalf("fresh duplicate allocated a second FIFO position: %+v", duplicates)
	}
	assertFixedAdmissionLoad(t, ctx, peer, runnerID, 6, 0)
}

func TestScyllaExecutionFixedAdmissionEnqueueBatchReusesConfirmedHead(t *testing.T) {
	ctx, first, peer := testScyllaFixedAdmissionQueue(t)
	const runnerID = "fixed-batch-confirmed-head"
	var confirmedHead fixedAdmissionHead
	enqueue := func(entry fixedAdmissionEnqueueEntry) (FixedAdmissionTicket, fixedAdmissionEnqueueTimings) {
		t.Helper()
		var timings fixedAdmissionEnqueueTimings
		entries := []fixedAdmissionEnqueueEntry{entry}
		timed := context.WithValue(ctx, fixedAdmissionEnqueueTimingKey{}, &timings)
		results := first.enqueueBatchWithConfirmedHead(timed, runnerID, entries, &confirmedHead, nil)
		return assertFixedEnqueueBatchTickets(t, runnerID, entries, results)[0], timings
	}
	firstTicket, cold := enqueue(testFixedAdmissionEnqueueEntry(t, "confirmed-head-first"))
	if cold[fixedEnqueueHeadStage] <= 0 || confirmedHead.version <= 0 || firstTicket.Sequence != 1 {
		t.Fatalf("initial batch did not record its confirmed head: %+v, %+v", cold, confirmedHead)
	}
	secondTicket, warm := enqueue(testFixedAdmissionEnqueueEntry(t, "confirmed-head-second"))
	if warm[fixedEnqueueHeadStage] != 0 || warm[fixedEnqueueCASStage] <= 0 ||
		warm[fixedEnqueueConflictStage] != 0 || secondTicket.Sequence != 2 {
		t.Fatalf("uncontended batch did not reuse the confirmed head: %+v, %+v", warm, secondTicket)
	}
	if _, err := peer.Reserve(ctx, firstTicket, 1, fixedAdmissionTestOperation(t)); err != nil {
		t.Fatal(err)
	}
	thirdEntry := testFixedAdmissionEnqueueEntry(t, "confirmed-head-third")
	thirdTicket, refresh := enqueue(thirdEntry)
	if refresh[fixedEnqueueHeadStage] != 0 || refresh[fixedEnqueueConflictStage] <= 0 || thirdTicket.Sequence != 3 {
		t.Fatalf("reconciliation did not provide the authoritative head without a separate read: %+v, %+v", refresh, thirdTicket)
	}
	assertFixedAdmissionLoad(t, ctx, peer, runnerID, 2, 1)
	if head, found, err := peer.Head(ctx, runnerID); err != nil || !found || head != secondTicket {
		t.Fatalf("peer reservation did not preserve FIFO: ticket=%+v found=%t err=%v", head, found, err)
	}
	replay, timings := enqueue(thirdEntry)
	if replay != thirdTicket || timings[fixedEnqueueConflictStage] <= 0 || confirmedHead != (fixedAdmissionHead{}) {
		t.Fatalf("replay changed the original receipt or carried an unconfirmed head: %+v, %+v, %+v", replay, timings, confirmedHead)
	}
	advanced := fixedAdmissionEnqueueEntry{runID: firstTicket.RunID, op: firstTicket.OperationID}
	fresh := testFixedAdmissionEnqueueEntry(t, "confirmed-head-advance")
	results := assertFixedEnqueueBatchTickets(t, runnerID, []fixedAdmissionEnqueueEntry{advanced, fresh},
		first.enqueueBatch(ctx, runnerID, []fixedAdmissionEnqueueEntry{advanced, fresh}))
	if results[0] != firstTicket || results[1].Sequence != thirdTicket.Sequence+1 {
		t.Fatalf("reconciliation lost the initial receipt of the held ticket: %+v", results)
	}
	assertFixedAdmissionLoad(t, ctx, peer, runnerID, 3, 1)
}

func TestScyllaExecutionFixedAdmissionEnqueueFillsColdHead(t *testing.T) {
	ctx, first, peer := testScyllaFixedAdmissionQueue(t)
	for _, withPeer := range []bool{false, true} {
		name := "absent-head"
		if withPeer {
			name = "peer-commits-before-filled-cas"
		}
		t.Run(name, func(t *testing.T) {
			runnerID := "fixed-cold-fill-" + name
			entries := []fixedAdmissionEnqueueEntry{
				testFixedAdmissionEnqueueEntry(t, name+"-first"),
				testFixedAdmissionEnqueueEntry(t, name+"-second"),
				testFixedAdmissionEnqueueEntry(t, name+"-third"),
			}
			var confirmedHead fixedAdmissionHead
			var timings fixedAdmissionEnqueueTimings
			timed := context.WithValue(ctx, fixedAdmissionEnqueueTimingKey{}, &timings)
			fills := 0
			var preceding int64
			fill := func(prefix []fixedAdmissionEnqueueEntry, _ time.Time, elapsed time.Duration) ([]fixedAdmissionEnqueueEntry, *fixedAdmissionEnqueueTimings) {
				fills++
				if !slices.Equal(prefix, entries[:1]) || elapsed <= 0 {
					t.Fatal("fill did not follow the real cold head read")
				}
				if withPeer {
					entry := testFixedAdmissionEnqueueEntry(t, name+"-peer")
					ticket, err := peer.Enqueue(ctx, runnerID, entry.runID, entry.op)
					if err != nil || ticket.Sequence != 1 {
						t.Fatalf("peer did not win the empty head before the filled CAS: %+v, %v", ticket, err)
					}
					preceding = ticket.Sequence
				}
				return entries, &timings
			}
			results := first.enqueueBatchWithConfirmedHead(timed, runnerID, entries[:1], &confirmedHead, fill)
			tickets := assertFixedEnqueueBatchTickets(t, runnerID, entries, results)
			if len(tickets) != fixedAdmissionEnqueueBatchLimit || fills != 1 || timings[fixedEnqueueCASStage] <= 0 ||
				(timings[fixedEnqueueConflictStage] > 0) != withPeer {
				t.Fatalf("unexpected filled batch or retry: fills=%d timing=%v", fills, timings)
			}
			shape := first.admissionBatch(ctx)
			if err := first.writeAdmissionHead(shape, runnerID, fixedAdmissionHead{}, confirmedHead); err != nil {
				t.Fatal(err)
			}
			for i, ticket := range tickets {
				if ticket.Sequence != preceding+int64(i+1) {
					t.Fatalf("filled tickets did not follow the confirmed FIFO head: %+v", tickets)
				}
				if stored, found, err := peer.ReadOperation(ctx, runnerID, entries[i].op); err != nil || !found || stored != ticket {
					t.Fatalf("late ticket %d did not store its exact operation: found=%t err=%v", i, found, err)
				}
				if err := first.writeQueuedAdmission(shape, fixedAdmissionEvidence{Ticket: ticket}); err != nil {
					t.Fatal(err)
				}
			}
			if fixedAdmissionEnqueueStatementLimit != 10 || len(shape.Entries) != fixedAdmissionEnqueueStatementLimit {
				t.Fatalf("three filled tickets require %d conditional statements, want 10", len(shape.Entries))
			}
			assertFixedAdmissionLoad(t, ctx, peer, runnerID, int(preceding)+len(entries), 0)
		})
	}
}

func TestScyllaExecutionFixedAdmissionEnqueueColdFillFallsBack(t *testing.T) {
	ctx, queue, _ := testScyllaFixedAdmissionQueue(t)
	unexpectedFill := func(t *testing.T) fixedAdmissionEnqueueFill {
		return func([]fixedAdmissionEnqueueEntry, time.Time, time.Duration) ([]fixedAdmissionEnqueueEntry, *fixedAdmissionEnqueueTimings) {
			t.Fatal("cold head was unable to accept late callers")
			return nil, nil
		}
	}
	t.Run("head-counters-can-only-fit-original-prefix", func(t *testing.T) {
		const runnerID = "cold-fill-near-head-limit"
		batch := queue.admissionBatch(ctx)
		head := fixedAdmissionHead{version: math.MaxInt64 - 1, sequence: 7}
		if err := queue.writeAdmissionHead(batch, runnerID, fixedAdmissionHead{}, head); err != nil {
			t.Fatal(err)
		}
		if applied, err := queue.executeAdmissionBatchCAS(batch); !applied || err != nil {
			t.Fatalf("could not set the boundary head: applied=%t err=%v", applied, err)
		}
		entries := []fixedAdmissionEnqueueEntry{testFixedAdmissionEnqueueEntry(t, "cold-fill-near-head-limit")}
		results := queue.enqueueBatchWithConfirmedHead(ctx, runnerID, entries, nil, unexpectedFill(t))
		tickets := assertFixedEnqueueBatchTickets(t, runnerID, entries, results)
		if tickets[0].Sequence != head.sequence+1 {
			t.Fatalf("bounded cold fill changed the original enqueue: %+v", tickets)
		}
	})
	t.Run("head-read-failure-stays-with-original-prefix", func(t *testing.T) {
		const runnerID = "cold-fill-corrupt-head"
		stmt := "INSERT INTO " + queue.table + " (runner_id,kind,sequence,run_id,version,next_seq,occupied,receipt) VALUES (?,?,0,'',1,1,0,?)"
		if err := queue.query(ctx, stmt, runnerID, fixedAdmissionHeadKind, []byte("unreadable")).Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
		entries := []fixedAdmissionEnqueueEntry{testFixedAdmissionEnqueueEntry(t, "cold-fill-corrupt-head")}
		results := queue.enqueueBatchWithConfirmedHead(ctx, runnerID, entries, nil, unexpectedFill(t))
		if len(results) != 1 || !errors.Is(results[0].err, errFixedAdmissionCorrupt) || results[0].ticket != (FixedAdmissionTicket{}) {
			t.Fatalf("failed cold head changed the original error: %+v", results)
		}
	})
}

const fixedEnqueueBatchChildKeyspace = "MANTIS_EXECUTION_TEST_FIXED_ENQUEUE_BATCH_PEER_KEYSPACE"

type fixedEnqueueBatchPeerEntry struct {
	RunID string
	Op    gocql.UUID
}

type fixedEnqueueBatchPeerRequest struct {
	RunnerID string
	Entries  []fixedEnqueueBatchPeerEntry
}

func TestScyllaExecutionFixedAdmissionEnqueueBatchAcrossProcesses(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	first, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	const runnerID = "fixed-batch-cross-process"
	entries := make([]fixedAdmissionEnqueueEntry, fixedAdmissionEnqueueBatchLimit)
	request := fixedEnqueueBatchPeerRequest{RunnerID: runnerID}
	for i := range entries {
		entries[i] = testFixedAdmissionEnqueueEntry(t, fmt.Sprintf("batch-first-process-%d", i))
		peerEntry := testFixedAdmissionEnqueueEntry(t, fmt.Sprintf("batch-peer-process-%d", i))
		request.Entries = append(request.Entries, fixedEnqueueBatchPeerEntry{RunID: peerEntry.runID, Op: peerEntry.op})
	}
	peer := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestScyllaExecutionFixedAdmissionEnqueueBatchProcessPeer$")
	peer.Env = append(os.Environ(), fixedEnqueueBatchChildKeyspace+"="+keyspace)
	peer.Stderr = os.Stderr
	input, err := peer.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	output, err := peer.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := peer.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if peer.ProcessState == nil {
			_ = peer.Process.Kill()
			_ = peer.Wait()
		}
	})
	encode, decode := json.NewEncoder(input), json.NewDecoder(output)
	if err := encode.Encode(request); err != nil {
		t.Fatal(err)
	}
	var ready bool
	if err := decode.Decode(&ready); err != nil || !ready {
		t.Fatalf("peer batch process was not ready: %v", err)
	}
	local := make(chan []fixedAdmissionEnqueueResult, 1)
	go func() { local <- first.enqueueBatch(ctx, runnerID, entries) }()
	if err := encode.Encode(true); err != nil {
		t.Fatal(err)
	}
	_ = input.Close()
	var remote []FixedAdmissionTicket
	if err := decode.Decode(&remote); err != nil {
		t.Fatalf("peer batch process did not return its tickets: %v", err)
	}
	if _, err := io.Copy(io.Discard, output); err != nil {
		t.Fatal(err)
	}
	if err := peer.Wait(); err != nil {
		t.Fatal(err)
	}
	initial := assertFixedEnqueueBatchTickets(t, runnerID, entries, <-local)
	if len(remote) != len(request.Entries) {
		t.Fatalf("peer batch had %d receipts, want %d", len(remote), len(request.Entries))
	}
	for i, ticket := range remote {
		if ticket.RunnerID != runnerID || ticket.RunID != request.Entries[i].RunID || ticket.OperationID != request.Entries[i].Op ||
			!validFixedAdmissionTicket(ticket) || ticket.State != FixedAdmissionQueued {
			t.Fatalf("peer batch entry %d did not retain its own receipt: %+v", i, ticket)
		}
	}
	if initial[0].Sequence > remote[0].Sequence {
		initial, remote = remote, initial
	}
	for i, ticket := range append(initial, remote...) {
		if ticket.Sequence != int64(i+1) {
			t.Fatalf("concurrent groups interleaved or reused FIFO position %d: %+v", i+1, ticket)
		}
		stored, found, err := first.ReadOperation(ctx, runnerID, ticket.OperationID)
		if err != nil || !found || stored != ticket {
			t.Fatalf("cross-process batch receipt was not durable: found=%t err=%v", found, err)
		}
	}
	assertFixedAdmissionLoad(t, ctx, first, runnerID, len(initial)+len(remote), 0)
}

func TestScyllaExecutionFixedAdmissionEnqueueBatchProcessPeer(t *testing.T) {
	keyspace := os.Getenv(fixedEnqueueBatchChildKeyspace)
	if !strings.HasPrefix(keyspace, "mantis_exec_test_") {
		t.Skip("launched by the cross-process enqueue batch fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	decode, encode := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var request fixedEnqueueBatchPeerRequest
	if err := decode.Decode(&request); err != nil {
		t.Fatal(err)
	}
	session, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	queue, err := OpenFixedAdmissionQueue(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := encode.Encode(true); err != nil {
		t.Fatal(err)
	}
	var start bool
	if err := decode.Decode(&start); err != nil || !start {
		t.Fatalf("parent batch did not release the start barrier: %v", err)
	}
	entries := make([]fixedAdmissionEnqueueEntry, len(request.Entries))
	for i, entry := range request.Entries {
		entries[i] = fixedAdmissionEnqueueEntry{runID: entry.RunID, op: entry.Op}
	}
	tickets := assertFixedEnqueueBatchTickets(t, request.RunnerID, entries, queue.enqueueBatch(ctx, request.RunnerID, entries))
	if err := encode.Encode(tickets); err != nil {
		t.Fatal(err)
	}
}
