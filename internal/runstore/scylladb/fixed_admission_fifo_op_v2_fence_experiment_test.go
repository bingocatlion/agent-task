// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/gocql/gocql"
)

type fifoOpV2FencedHead struct {
	Queued           int64
	Format           int
	QueuedOperations int64
}

func (q fifoOpV2Queue) readHead(ctx context.Context, runner string) (fixedAdmissionHead, error) {
	if !q.fenced {
		return q.FixedAdmissionQueue.readHead(ctx, runner)
	}
	var head fixedAdmissionHead
	var raw []byte
	stmt := "SELECT version,next_seq,occupied,receipt FROM " + q.table +
		" WHERE runner_id=? AND kind=? AND sequence=0 AND run_id=''"
	err := q.query(ctx, stmt, runner, fixedAdmissionHeadKind).Consistency(gocql.LocalSerial).
		Scan(&head.version, &head.sequence, &head.occupied, &raw)
	if err != nil {
		return fixedAdmissionHead{}, err
	}
	var marker fifoOpV2FencedHead
	if json.Unmarshal(raw, &marker) != nil || marker.Format != 2 || marker.Queued != -1 ||
		head.version <= head.sequence || head.sequence < 0 || head.occupied < 0 ||
		marker.QueuedOperations < 0 || marker.QueuedOperations > int64(math.MaxInt) ||
		head.sequence-int64(head.occupied) < marker.QueuedOperations {
		return fixedAdmissionHead{}, errFixedAdmissionCorrupt
	}
	head.queued = marker.QueuedOperations
	return head, nil
}

func (q fifoOpV2Queue) writeAdmissionHead(batch *gocql.Batch, runner string, current, next fixedAdmissionHead) error {
	if !q.fenced {
		return q.FixedAdmissionQueue.writeAdmissionHead(batch, runner, current, next)
	}
	payload, err := json.Marshal(fifoOpV2FencedHead{Queued: -1, Format: 2, QueuedOperations: next.queued})
	if err != nil {
		return err
	}
	if current.version == 0 {
		batch.Query("INSERT INTO "+q.table+" (runner_id,kind,sequence,run_id,version,next_seq,occupied,receipt) "+
			"VALUES (?,?,0,'',?,?,?,?) IF NOT EXISTS", runner, fixedAdmissionHeadKind, next.version,
			next.sequence, next.occupied, payload)
	} else {
		batch.Query("UPDATE "+q.table+" SET version=?,next_seq=?,occupied=?,receipt=? WHERE runner_id=? AND kind=? "+
			"AND sequence=0 AND run_id='' IF version=?", next.version, next.sequence, next.occupied, payload,
			runner, fixedAdmissionHeadKind, current.version)
	}
	return nil
}

func (q fifoOpV2Queue) activateFence(ctx context.Context, runner string, current fixedAdmissionHead) (bool, error) {
	if !q.fenced || current.occupied != 0 || current.queued != 0 || current.version == math.MaxInt64 {
		return false, ErrFixedAdmissionConflict
	}
	pending, err := q.Pending(ctx, runner, 1)
	if err != nil {
		return false, err
	}
	if len(pending) != 0 {
		return false, ErrFixedAdmissionConflict
	}
	next := current
	next.version++
	batch := q.admissionBatch(ctx)
	if err := q.writeAdmissionHead(batch, runner, current, next); err != nil {
		return false, err
	}
	return q.executeAdmissionBatchCAS(batch)
}

func TestScyllaExecutionFixedAdmissionFIFOOperationRowV2LegacyFenceRF3(t *testing.T) {
	ctx, writer, legacy := fifoOpV2Fixture(t)
	writer.fenced = true

	t.Run("version-fence-rejects-old-writes-and-keeps-exact-receipts", func(t *testing.T) {
		const runner = "v2-fresh-fenced-head"
		old, err := legacy.readHead(ctx, runner)
		if err != nil || old != (fixedAdmissionHead{}) {
			t.Fatalf("read fresh legacy head: %+v, %v", old, err)
		}
		oldRun := fixedAdmissionTestRun(t, "legacy-stale-before-v2")
		oldOperation := fixedAdmissionTestOperation(t)
		oldTicket := FixedAdmissionTicket{RunnerID: runner, RunID: oldRun, Sequence: 1,
			Epoch: 1, Version: 1, State: FixedAdmissionQueued, OperationID: oldOperation}
		stale := legacy.admissionBatch(ctx)
		if err := legacy.writeAdmissionHead(stale, runner, old, fixedAdmissionHead{version: 1, sequence: 1, queued: 1}); err != nil {
			t.Fatal(err)
		}
		if err := legacy.writeQueuedAdmission(stale, fixedAdmissionEvidence{Ticket: oldTicket}); err != nil {
			t.Fatal(err)
		}
		if applied, err := writer.activateFence(ctx, runner, old); err != nil || !applied {
			t.Fatalf("activate the fresh V2 fence: applied=%t, err=%v", applied, err)
		}
		legacy.execute(t, stale, false)
		if _, found, err := legacy.ReadOperation(ctx, runner, oldOperation); err != nil || found {
			t.Fatalf("rejected legacy CAS leaked an operation: found=%t, err=%v", found, err)
		}
		head, err := writer.readHead(ctx, runner)
		if err != nil || head != (fixedAdmissionHead{version: 1}) {
			t.Fatalf("read fenced fresh head: %+v, %v", head, err)
		}
		batch, tickets, err := writer.planAppend(ctx, runner, head, fifoOpV2Entries(t, "v2-head-fenced"))
		if err != nil || len(batch.Entries) != fifoOpV2MaxCQL || len(tickets) != fifoOpV2Width {
			t.Fatalf("plan fenced eight-ticket batch: %v", err)
		}
		writer.execute(t, batch, true)
		for _, ticket := range tickets {
			replayed, err := legacy.Enqueue(ctx, runner, ticket.RunID, ticket.OperationID)
			if err != nil || replayed != ticket {
				t.Fatalf("legacy exact immutable receipt differs: %v", err)
			}
		}
		if _, err := legacy.Enqueue(ctx, runner, tickets[0].RunID, fixedAdmissionTestOperation(t)); !errors.Is(err, errFixedAdmissionCorrupt) {
			t.Fatalf("legacy same-run write crossed the format fence: %v", err)
		}
		if _, err := legacy.Enqueue(ctx, runner, oldRun, fixedAdmissionTestOperation(t)); !errors.Is(err, errFixedAdmissionCorrupt) {
			t.Fatalf("legacy new-run write crossed the format fence: %v", err)
		}
		if _, found, err := legacy.Head(ctx, runner); found || !errors.Is(err, errFixedAdmissionCorrupt) {
			t.Fatalf("legacy reader skipped the V2 FIFO: found=%t err=%v", found, err)
		}
		change, held, err := writer.planTransition(ctx, tickets[0], FixedAdmissionHeld, fixedAdmissionTestOperation(t))
		if err != nil {
			t.Fatal(err)
		}
		writer.execute(t, change, true)
		confirmed, _, err := writer.readCurrent(ctx, runner, held.RunID)
		if err != nil || confirmed != held {
			t.Fatalf("confirmed V2 reservation differs: %+v, %v", confirmed, err)
		}
		if _, _, err := legacy.Head(ctx, runner); !errors.Is(err, errFixedAdmissionCorrupt) {
			t.Fatalf("reservation lost the legacy fence: %v", err)
		}
		t.Log("fifo-op-v2-fence stale_v1_cas_rejected=true fresh_v1_appends_rejected=true old_fifo_read_closed=true exact_v1_replay_preserved=true v2_batch_width=8 v2_batch_statements=10")
	})

	t.Run("activation-rejects-an-intervening-legacy-write-or-unconfirmed-transition", func(t *testing.T) {
		const runner = "v2-wait-for-legacy-drain"
		stale, err := legacy.readHead(ctx, runner)
		if err != nil {
			t.Fatal(err)
		}
		oldRun := fixedAdmissionTestRun(t, "active-v1-before-v2")
		oldTicket, err := legacy.Enqueue(ctx, runner, oldRun, fixedAdmissionTestOperation(t))
		if err != nil {
			t.Fatal(err)
		}
		if applied, err := writer.activateFence(ctx, runner, stale); err != nil || applied {
			t.Fatalf("stale activation crossed a legacy enqueue: applied=%t, err=%v", applied, err)
		}
		active, err := legacy.readHead(ctx, runner)
		if err != nil || active.queued != 1 {
			t.Fatalf("legacy ticket missing after rejected activation: %+v, %v", active, err)
		}
		if applied, err := writer.activateFence(ctx, runner, active); applied || !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatalf("activation accepted a queued legacy ticket: applied=%t, err=%v", applied, err)
		}
		rejected, err := legacy.Reject(ctx, oldTicket, fixedAdmissionTestOperation(t))
		if err != nil {
			t.Fatal(err)
		}
		drained, err := legacy.readHead(ctx, runner)
		if err != nil || drained.queued != 0 || drained.occupied != 0 {
			t.Fatalf("legacy state did not reach zero: %+v, %v", drained, err)
		}
		if applied, err := writer.activateFence(ctx, runner, drained); applied || !errors.Is(err, ErrFixedAdmissionConflict) {
			t.Fatalf("activation ignored an unconfirmed legacy transition: applied=%t, err=%v", applied, err)
		}
		// The fixture confirms the separate Run transition before removing its pending row.
		if err := legacy.AckPending(ctx, rejected); err != nil {
			t.Fatal(err)
		}
		if applied, err := writer.activateFence(ctx, runner, drained); err != nil || !applied {
			t.Fatalf("activation after drain failed: applied=%t, err=%v", applied, err)
		}
		next, err := writer.readHead(ctx, runner)
		if err != nil || next.sequence != drained.sequence || next.version != drained.version+1 {
			t.Fatalf("activation reset persisted sequence: previous=%+v, after=%+v, err=%v", drained, next, err)
		}
		t.Log("fifo-op-v2-fence activation_rejects_stale_cas=true activation_requires_zero_load=true activation_requires_no_pending=true persisted_sequence_retained=true")
	})
}
