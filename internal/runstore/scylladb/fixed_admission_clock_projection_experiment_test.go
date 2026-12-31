// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

type attachProjectionCase struct {
	name string
	read func(context.Context, string) (runCommand, error)
}

type attachProjectionFixtureRow struct {
	command runCommand
	ticket  FixedAdmissionTicket
}

func TestScyllaExecutionFixedAdmissionPostEnqueueClockProjectionRF3(t *testing.T) {
	f := testFixedAdmissionCoordinatorWithReplication(t, 3)
	var peers int
	peerRows := f.first.runs.session.QueryWithContext(f.ctx, "SELECT data_center FROM system.peers").
		Consistency(gocql.One).Iter()
	var dc string
	for peerRows.Scan(&dc) {
		if dc != "" {
			peers++
		}
	}
	if err := peerRows.Close(); err != nil || peers != 2 {
		t.Fatalf("attach projection experiment requires three ScyllaDB members: peers=%d err=%v", peers, err)
	}

	const count = 60
	runs, rows := f.first.runs, make([]attachProjectionFixtureRow, count)
	for i := range rows {
		proposed, dispatch := coordinatorRun(fmt.Sprintf("attach-clock-probe-%03d", i), f.actor)
		ctx, cancel := context.WithTimeout(f.ctx, commandTimeout)
		command, created, err := runs.reserveCommand(ctx, dispatch, &proposed, &fixedRunAdmissionEvidence{RunnerID: coordinatorRunner})
		cancel()
		if err != nil || !created || command.version != 1 || command.state != commandActive || command.fixedAdmission == nil ||
			command.fixedAdmission.Queued != nil {
			t.Fatalf("command %d did not commit an exact initial awaiting-ticket row: created=%t err=%v", i, created, err)
		}
		rows[i].command = command
	}
	var head fixedAdmissionHead
	for start := 0; start < len(rows); start += fixedAdmissionEnqueueBatchLimit {
		count := min(fixedAdmissionEnqueueBatchLimit, len(rows)-start)
		entries := make([]fixedAdmissionEnqueueEntry, count)
		for i := range entries {
			runID := rows[start+i].command.run.ID
			entries[i] = fixedAdmissionEnqueueEntry{runID: runID, op: admissionOperation(runID, 0, "enqueue")}
		}
		ctx, cancel := context.WithTimeout(f.ctx, commandTimeout)
		results := f.first.queue.enqueueBatchWithConfirmedHead(ctx, coordinatorRunner, entries, &head)
		cancel()
		tickets := assertFixedEnqueueBatchTickets(t, coordinatorRunner, entries, results)
		for i, ticket := range tickets {
			proof, found, err := f.peer.queue.ReadOperation(f.ctx, coordinatorRunner, ticket.OperationID)
			if err != nil || !found || proof != ticket {
				t.Fatalf("command %d has no independently confirmed exact Q1: found=%t err=%v", start+i, found, err)
			}
			rows[start+i].ticket = ticket
		}
	}

	small := func(consistency gocql.Consistency) attachProjectionCase {
		return attachProjectionCase{
			name: "small-" + consistency.String(),
			read: func(ctx context.Context, address string) (runCommand, error) {
				var command runCommand
				var clockMS int64
				query := "SELECT command_state,command_version,operation_id,toUnixTimestamp(now()) FROM " + runs.table + " WHERE command_id = ?"
				err := runs.query(ctx, query, address).Consistency(consistency).
					Scan(&command.state, &command.version, &command.operation, &clockMS)
				if err != nil {
					return runCommand{}, err
				}
				command.serverNow = time.UnixMilli(clockMS).UTC()
				return command, nil
			},
		}
	}
	serialSmall, quorumSmall := small(gocql.LocalSerial), small(gocql.LocalQuorum)
	modes := []attachProjectionCase{{name: "full-LOCAL_SERIAL", read: runs.readCommand}, serialSmall, quorumSmall}
	// Prime each prepared statement outside the measured passes. Q1 is
	// already durable for every key; every arm reads the same unmodified rows.
	for _, mode := range modes {
		ctx, cancel := context.WithTimeout(f.ctx, commandTimeout)
		observed, err := mode.read(ctx, rows[0].command.address)
		cancel()
		assertAttachProjection(t, mode.name, 0, rows[0].command, observed, err)
	}
	for pass := 1; pass <= 2; pass++ {
		concurrencies := []int{1, 20}
		if pass == 2 {
			slices.Reverse(modes)
			slices.Reverse(concurrencies)
		}
		for _, concurrency := range concurrencies {
			for _, mode := range modes {
				measureAttachProjection(t, f.ctx, pass, concurrency, mode, rows)
			}
		}
	}
	t.Run("stale-proof-falls-back-after-peer-cancel", func(t *testing.T) {
		row := rows[0]
		ctx, cancel := context.WithTimeout(f.ctx, commandTimeout)
		defer cancel()
		observed, err := quorumSmall.read(ctx, row.command.address)
		assertAttachProjection(t, quorumSmall.name, 0, row.command, observed, err)

		if _, err := f.peer.runs.AttachFixedRunTicket(ctx, row.ticket); err != nil {
			t.Fatal(err)
		}
		cancelled, err := f.peer.runs.CancelUnstartedFixedRun(ctx, row.ticket, "projection experiment cancellation")
		if err != nil {
			t.Fatal(err)
		}
		next, applied, err := attemptProbedAttach(t, ctx, runs, row, observed.serverNow)
		if err != nil || applied {
			t.Fatalf("known v1 candidate overwrote a peer's later revision: applied=%t err=%v", applied, err)
		}
		current, err := runs.AttachFixedRunTicket(ctx, row.ticket)
		if err != nil || current.Status != "cancelled" || current.Revision != cancelled.Revision ||
			!current.UpdatedAt.Equal(cancelled.UpdatedAt) || countQueueTicketEvents(current.Events) != 1 {
			t.Fatalf("original serial path did not preserve the winner: status=%s revision=%d err=%v", current.Status, current.Revision, err)
		}
		if err := runs.confirmOperation(ctx, next, errors.New("unconfirmed stale attempt")); !errors.Is(err, ErrRunCommitUnknown) {
			t.Fatalf("old operation was confirmed from a different command version: %v", err)
		}
		t.Log("attach-clock-projection proof=stale expected_version_cas_applied=false original_serial_read_retained_cancel=true unknown_stale_confirmed=false")
	})
	t.Run("lost-ack-follows-existing-confirmation", func(t *testing.T) {
		row := rows[1]
		ctx, cancel := context.WithTimeout(f.ctx, commandTimeout)
		defer cancel()
		observed, err := quorumSmall.read(ctx, row.command.address)
		assertAttachProjection(t, quorumSmall.name, 1, row.command, observed, err)
		next, applied, err := attemptProbedAttach(t, ctx, runs, row, observed.serverNow)
		if err != nil || !applied {
			t.Fatalf("guarded fixture attach: applied=%t err=%v", applied, err)
		}
		// Drop the successful response and use the existing ambiguous
		// operation confirmation against the independent peer session.
		if err := f.peer.runs.confirmOperation(ctx, next, errors.New("fixture discarded the applied response")); err != nil {
			t.Fatalf("peer could not recover the exact applied operation: %v", err)
		}
		stored, err := f.peer.runs.readCommand(ctx, row.command.address)
		if err != nil || stored.operation != next.operation || stored.version != next.version ||
			stored.fixedAdmission == nil || stored.fixedAdmission.Queued == nil || *stored.fixedAdmission.Queued != row.ticket ||
			!stored.run.UpdatedAt.Equal(next.run.UpdatedAt) || countQueueTicketEvents(stored.run.Events) != 1 {
			t.Fatalf("confirmation did not preserve the one exact persisted ticket and event: %v", err)
		}
		t.Log("attach-clock-projection proof=lost_ack existing_exact_confirm_operation=true persisted_events=1")
	})
}

func assertAttachProjection(t *testing.T, mode string, index int, expected, observed runCommand, err error) {
	t.Helper()
	if err != nil || observed.state != expected.state || observed.version != expected.version ||
		observed.operation != expected.operation || observed.serverNow.UnixMilli() <= 0 {
		t.Fatalf("%s command %d: did not read exact confirmed coordinates and database time: %v", mode, index, err)
	}
}

func measureAttachProjection(t *testing.T, ctx context.Context, pass, concurrency int,
	mode attachProjectionCase, rows []attachProjectionFixtureRow,
) {
	t.Helper()
	type result struct {
		command runCommand
		elapsed time.Duration
		err     error
	}
	results := make([]result, len(rows))
	read := func(i int) {
		request, cancel := context.WithTimeout(ctx, commandTimeout)
		defer cancel()
		started := time.Now()
		command, err := mode.read(request, rows[i].command.address)
		results[i] = result{command: command, elapsed: time.Since(started), err: err}
	}
	windowStart := time.Now()
	for start := 0; start < len(rows); start += concurrency {
		last := min(start+concurrency, len(rows))
		if concurrency == 1 {
			read(start)
			continue
		}
		var group sync.WaitGroup
		for i := start; i < last; i++ {
			group.Go(func() { read(i) })
		}
		group.Wait()
	}
	wall := time.Since(windowStart)
	values := make([]time.Duration, len(rows))
	for i, result := range results {
		assertAttachProjection(t, mode.name, i, rows[i].command, result.command, result.err)
		values[i] = result.elapsed
	}
	ordered := slices.Clone(values)
	slices.Sort(ordered)
	nearest := func(percent int) time.Duration { return ordered[(len(ordered)*percent+99)/100-1] }
	t.Logf("attach-clock-projection pass=%d arm=%s concurrency=%d samples=%d p50=%v p95=%v p99=%v wall=%v timings=%v",
		pass, mode.name, concurrency, len(rows), nearest(50), nearest(95), nearest(99), wall, values)
}

func countQueueTicketEvents(events []domain.RunEvent) int {
	total := 0
	for _, event := range events {
		if event.Type == "run.queue_ticket" {
			total++
		}
	}
	return total
}

func attemptProbedAttach(t *testing.T, ctx context.Context, runs *RunsRepo, row attachProjectionFixtureRow,
	serverNow time.Time,
) (runCommand, bool, error) {
	t.Helper()
	current := row.command
	current.serverNow = serverNow
	evidence := *current.fixedAdmission
	evidence.Queued = &row.ticket
	mutation := fixedRunAdmissionEvent(current, evidence, row.ticket, "run.queue_ticket", "执行机器队列已接收派发票据")
	next := current
	next.run, next.version = mutation.run, current.version+1
	operation, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	next.operation = operation
	payload, err := encodeRunGraph(mutation.run)
	if err != nil {
		t.Fatal(err)
	}
	header, err := encodeRunHeader(mutation.run)
	if err != nil {
		t.Fatal(err)
	}
	admission, err := encodeFixedRunAdmission(mutation.fixedAdmission)
	if err != nil {
		t.Fatal(err)
	}
	applied, err := runs.applyRunMutation(ctx, next, current.version, payload, header, admission, false, mutation)
	return next, applied, err
}
