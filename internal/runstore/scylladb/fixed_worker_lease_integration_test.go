// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

type fixedWorkerLeaseFixture struct {
	ctx          context.Context
	writer, peer *RunsRepo
	queue        *FixedAdmissionQueue
	held         FixedAdmissionTicket
	first        FixedWorkerClaim
}

func prepareFixedWorkerLeaseFixture(t *testing.T, key string, ttl time.Duration) fixedWorkerLeaseFixture {
	t.Helper()
	ctx, writer, peer, queue := openFixedAdmissionRunPair(t)
	held := prepareWorkerClaimAdmission(t, ctx, writer, queue, key, "fixed-lease-runner")
	if _, err := writer.ConfirmFixedRunHeld(ctx, held); err != nil {
		t.Fatal(err)
	}
	guard := WorkerClaimGuard{RunID: held.RunID, OperationID: newFixedRunTestOp(t), Epoch: 1}
	if _, err := writer.PrepareFixedWorkerClaim(ctx, held, "fixed-lease-first-worker", guard, 25*time.Second); err != nil {
		t.Fatal(err)
	}
	claim, err := writer.grantFixedWorkerClaim(ctx, guard, ttl, time.Time{})
	if err != nil || !claim.Live {
		t.Fatalf("setup first grant: %+v %v", claim, err)
	}
	return fixedWorkerLeaseFixture{ctx: ctx, writer: writer, peer: peer, queue: queue, held: held, first: claim}
}

type fixedWorkerLeaseEvidence struct {
	graph, header, firstClaim, fixedAdmission           []byte
	graphWrite, headerWrite, claimWrite, admissionWrite int64
}

func readFixedWorkerLeaseEvidence(t *testing.T, f fixedWorkerLeaseFixture) fixedWorkerLeaseEvidence {
	t.Helper()
	address, err := commandAddress(f.first.Guard.RunID)
	if err != nil {
		t.Fatal(err)
	}
	var evidence fixedWorkerLeaseEvidence
	cql := `SELECT run_payload,run_header,worker_claim,fixed_admission,WRITETIME(run_payload),WRITETIME(run_header),
		WRITETIME(worker_claim),WRITETIME(fixed_admission) FROM ` + f.peer.table + " WHERE command_id = ?"
	if err := f.peer.query(f.ctx, cql, address).Consistency(gocql.LocalSerial).
		Scan(&evidence.graph, &evidence.header, &evidence.firstClaim, &evidence.fixedAdmission,
			&evidence.graphWrite, &evidence.headerWrite, &evidence.claimWrite, &evidence.admissionWrite); err != nil {
		t.Fatal(err)
	}
	return evidence
}

func assertUnchangedFixedWorkerLeaseEvidence(t *testing.T, f fixedWorkerLeaseFixture, baseline fixedWorkerLeaseEvidence) {
	t.Helper()
	current := readFixedWorkerLeaseEvidence(t, f)
	if !bytes.Equal(current.graph, baseline.graph) || !bytes.Equal(current.header, baseline.header) ||
		!bytes.Equal(current.firstClaim, baseline.firstClaim) || !bytes.Equal(current.fixedAdmission, baseline.fixedAdmission) ||
		current.graphWrite != baseline.graphWrite || current.headerWrite != baseline.headerWrite ||
		current.claimWrite != baseline.claimWrite || current.admissionWrite != baseline.admissionWrite {
		t.Fatal("typed lease transition rewrote the v10 graph, header or immutable authority")
	}
	active, found, err := f.queue.ReadTicket(f.ctx, f.held.RunnerID, f.held.RunID)
	if err != nil || !found || active != f.held {
		t.Fatalf("typed lease transition changed the original Runner slot: %+v %t %v", active, found, err)
	}
}

func TestScyllaExecutionFixedWorkerLeaseRenewAndSurrender(t *testing.T) {
	f := prepareFixedWorkerLeaseFixture(t, "fixed-lease-renew-surrender", time.Minute)
	original := readFixedWorkerLeaseEvidence(t, f)
	initial, found, err := f.peer.ReadFixedWorkerLease(f.ctx, f.first.Guard)
	if err != nil || !found || !initial.Live || initial.Fence.WorkerID != f.first.WorkerID ||
		initial.Fence.Generation != 1 || !initial.Until.Equal(f.first.LeaseUntil) {
		t.Fatalf("read newly granted scalar lease: %+v %t %v", initial, found, err)
	}
	fence := initial.Fence
	renewOp := newFixedRunTestOp(t)
	renewed, err := f.writer.RenewFixedWorkerLease(f.ctx, fence, initial.Until, 2*time.Minute, renewOp)
	if err != nil || !renewed.Live || renewed.Fence != fence || !renewed.Until.After(initial.Until) {
		t.Fatalf("first-generation renewal: %+v %v", renewed, err)
	}
	replayed, err := f.peer.RenewFixedWorkerLease(f.ctx, fence, initial.Until, 3*time.Minute, renewOp)
	if err != nil || replayed != renewed {
		t.Fatalf("replaying the same renewal changed its deadline: %+v %v", replayed, err)
	}
	if _, err := f.peer.RenewFixedWorkerLease(f.ctx, fence, initial.Until, 3*time.Minute, newFixedRunTestOp(t)); !errors.Is(err, ErrFixedWorkerLeaseChanged) {
		t.Fatalf("another renewal reused the consumed deadline: %v", err)
	}

	shortOp := newFixedRunTestOp(t)
	short, err := f.peer.RenewFixedWorkerLease(f.ctx, fence, renewed.Until, time.Millisecond, shortOp)
	if err != nil || !short.Live || !short.Until.Equal(renewed.Until.Add(time.Millisecond)) {
		t.Fatalf("short renewal reduced or did not consume the current deadline: %+v %v", short, err)
	}
	if _, err := f.writer.TakeoverFixedWorkerLease(f.ctx, fence.FirstClaim, 1, "peer-worker", time.Minute, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseHeld) {
		t.Fatalf("healthy first-generation lease was taken over: %v", err)
	}

	surrenderOp := newFixedRunTestOp(t)
	surrendered, err := f.writer.SurrenderFixedWorkerLease(f.ctx, fence, surrenderOp)
	if err != nil || surrendered.Live || surrendered.Fence.Generation != 1 || surrendered.Fence.WorkerID != "" ||
		!surrendered.Until.IsZero() || surrendered.SurrenderID == (gocql.UUID{}) {
		t.Fatalf("surrender changed generation or retained authority: %+v %v", surrendered, err)
	}
	released, err := f.peer.SurrenderFixedWorkerLease(f.ctx, fence, surrenderOp)
	if err != nil || released != surrendered {
		t.Fatalf("another session could not replay the exact surrender: %+v %v", released, err)
	}
	other := fence
	other.WorkerID = "wrong-former-worker"
	if _, err := f.peer.SurrenderFixedWorkerLease(f.ctx, other, surrenderOp); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("surrender evidence was not scoped to the former Worker: %v", err)
	}
	if _, err := f.writer.ValidateCurrentFixedWorkerLease(f.ctx, fence); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("surrendered Worker remained live: %v", err)
	}
	if _, err := f.peer.RenewFixedWorkerLease(f.ctx, fence, short.Until, time.Minute, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("renewal resurrected a surrender: %v", err)
	}

	takeoverOp := newFixedRunTestOp(t)
	taken, err := f.peer.TakeoverFixedWorkerLease(f.ctx, fence.FirstClaim, 1, "surrender-successor", time.Minute, takeoverOp)
	if err != nil || !taken.Live || taken.Fence.Generation != 2 || taken.Fence.WorkerID != "surrender-successor" ||
		taken.TakeoverID != takeoverOp || taken.SurrenderID != (gocql.UUID{}) {
		t.Fatalf("typed takeover could not advance a surrendered generation: %+v %v", taken, err)
	}
	if _, err := f.writer.SurrenderFixedWorkerLease(f.ctx, fence, surrenderOp); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("stale exact surrender replay changed a replacement lease: %v", err)
	}
	assertUnchangedFixedWorkerLeaseEvidence(t, f, original)
	first, found, err := f.peer.ReadFixedWorkerClaim(f.ctx, fence.FirstClaim)
	if err != nil || !found || first.Live || first.Generation != 1 || !first.LeaseUntil.Equal(f.first.LeaseUntil) {
		t.Fatalf("first grant was repurposed as the current lease: %+v %t %v", first, found, err)
	}
}

func TestScyllaExecutionFixedWorkerLeaseTakeoverAfterDatabaseExpiry(t *testing.T) {
	f := prepareFixedWorkerLeaseFixture(t, "fixed-lease-clock-takeover", time.Second)
	guard := f.first.Guard
	firstFence := FixedWorkerLeaseFence{FirstClaim: guard, WorkerID: f.first.WorkerID, Generation: 1}
	if _, err := f.peer.TakeoverFixedWorkerLease(f.ctx, guard, 1, "ahead-of-database-clock", time.Minute, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseHeld) {
		t.Fatalf("unexpired lease could be taken over: %v", err)
	}

	wait, cancel := context.WithTimeout(f.ctx, 8*time.Second)
	defer cancel()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		current, found, err := f.peer.ReadFixedWorkerLease(wait, guard)
		if err != nil || !found {
			t.Fatalf("could not inspect lease while waiting for database expiry: %+v %v", current, err)
		}
		if !current.Live {
			break
		}
		select {
		case <-tick.C:
		case <-wait.Done():
			t.Fatal("database time did not enter the expiry window")
		}
	}
	if _, err := f.writer.RenewFixedWorkerLease(f.ctx, firstFence, f.first.LeaseUntil, time.Minute, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired generation resumed by renewal: %v", err)
	}
	if _, err := f.writer.SurrenderFixedWorkerLease(f.ctx, firstFence, newFixedRunTestOp(t)); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("expired generation could create a surrender receipt: %v", err)
	}

	type outcome struct {
		lease FixedWorkerLease
		err   error
	}
	results := make(chan outcome, 2)
	start := make(chan struct{})
	for i, repo := range []*RunsRepo{f.writer, f.peer} {
		worker := []string{"concurrent-successor-a", "concurrent-successor-b"}[i]
		op := newFixedRunTestOp(t)
		go func() {
			<-start
			lease, err := repo.TakeoverFixedWorkerLease(f.ctx, guard, 1, worker, time.Minute, op)
			results <- outcome{lease, err}
		}()
	}
	close(start)
	var winner FixedWorkerLease
	for range 2 {
		result := <-results
		if result.err != nil {
			if !errors.Is(result.err, runstore.ErrRunLeaseLost) {
				t.Fatalf("unexpected takeover failure: %v", result.err)
			}
			continue
		}
		if winner.Live || !result.lease.Live || result.lease.Fence.Generation != 2 ||
			result.lease.Ticket != f.held || result.lease.TakeoverID == (gocql.UUID{}) {
			t.Fatalf("database expiry allocated incompatible current leases: %+v / %+v", winner, result.lease)
		}
		winner = result.lease
	}
	if !winner.Live {
		t.Fatal("no Worker took over the database-expired reservation")
	}
	afterRenew, err := f.peer.RenewFixedWorkerLease(f.ctx, winner.Fence, winner.Until, 2*time.Minute, newFixedRunTestOp(t))
	if err != nil || afterRenew.TakeoverID != winner.TakeoverID {
		t.Fatalf("renewal erased the takeover receipt: %+v %v", afterRenew, err)
	}
	lost := errors.New("synthetic lost acknowledgement after real ScyllaDB takeover")
	proven, err := f.writer.confirmFixedWorkerLease(f.ctx, guard, 2, func(command runCommand) bool {
		return command.workerTakeoverID == winner.TakeoverID
	}, lost)
	if err != nil || proven != afterRenew {
		t.Fatalf("later write obscured exact takeover evidence: %+v %v", proven, err)
	}
	replay, err := f.writer.TakeoverFixedWorkerLease(f.ctx, guard, 1, winner.Fence.WorkerID, time.Hour, winner.TakeoverID)
	if err != nil || replay != afterRenew {
		t.Fatalf("same takeover operation advanced or extended the lease: %+v %v", replay, err)
	}
	if _, err := f.peer.TakeoverFixedWorkerLease(f.ctx, guard, 1, "other-worker", time.Hour, winner.TakeoverID); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("other Worker adopted an exact takeover receipt: %v", err)
	}
	if _, err := f.writer.ValidateCurrentFixedWorkerLease(f.ctx, firstFence); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("prior authorization eclipsed the new generation: %v", err)
	}
	wrong := winner.Fence
	wrong.FirstClaim.OperationID = newFixedRunTestOp(t)
	if _, err := f.writer.ValidateCurrentFixedWorkerLease(f.ctx, wrong); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("different first grant authenticated a newer generation: %v", err)
	}
}
