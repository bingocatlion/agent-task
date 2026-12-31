// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"errors"
	"testing"

	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionFixedAdmissionFIFOOperationRowV2AutoBoundaryRF3(t *testing.T) {
	ctx, writer, legacy := fifoOpV2Fixture(t)
	writer.fenced = true
	const runner = "v2-auto-history"
	const epoch int64 = 3
	coordinator := &FixedAdmissionCoordinator{queue: legacy.FixedAdmissionQueue}
	auto := withProjectAutoRunner(domain.Run{ID: fixedAdmissionTestRun(t, "v2-auto-original")}, runner)
	queued, held, err := coordinator.reserveProjectAuto(ctx, auto, epoch, 1)
	if err != nil || !verifyRunTicket(queued, FixedAdmissionQueued) || !verifyRunTicket(held, FixedAdmissionHeld) ||
		!relatedRunTicket(queued, held, 1) || queued.Epoch != epoch || queued.RunID != auto.ID {
		t.Fatalf("legacy Auto reservation failed: queued=%+v, held=%+v, err=%v", queued, held, err)
	}
	occupied, err := legacy.readHead(ctx, runner)
	if err != nil || occupied.occupied != 1 || occupied.queued != 0 || occupied.sequence != held.Sequence {
		t.Fatalf("Auto and fixed dispatch must use the same slot counter: head=%+v, err=%v", occupied, err)
	}
	if applied, err := writer.activateFence(ctx, runner, occupied); applied || !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("an active Auto slot allowed format activation: applied=%t, err=%v", applied, err)
	}

	released, err := legacy.Release(ctx, held, admissionOperation(auto.ID, epoch, "project-auto-unplace"))
	if err != nil || !verifyRunTicket(released, FixedAdmissionReleased) || !relatedRunTicket(held, released, 1) {
		t.Fatalf("release Auto slot: ticket=%+v, err=%v", released, err)
	}
	drained, err := legacy.readHead(ctx, runner)
	if err != nil || drained.occupied != 0 || drained.queued != 0 || drained.sequence != occupied.sequence {
		t.Fatalf("Auto release changed the sequence or leaked a slot: head=%+v, err=%v", drained, err)
	}
	if applied, err := writer.activateFence(ctx, runner, drained); applied || !errors.Is(err, ErrFixedAdmissionConflict) {
		t.Fatalf("an unacknowledged Auto release allowed activation: applied=%t, err=%v", applied, err)
	}
	if err := legacy.AckPending(ctx, released); err != nil {
		t.Fatal(err)
	}
	if applied, err := writer.activateFence(ctx, runner, drained); err != nil || !applied {
		t.Fatalf("drained Auto history blocked activation: applied=%t, err=%v", applied, err)
	}
	head, err := writer.readHead(ctx, runner)
	if err != nil || head.occupied != 0 || head.queued != 0 || head.sequence != drained.sequence {
		t.Fatalf("format activation changed Auto history or sequence: head=%+v, err=%v", head, err)
	}

	replayedQueued, replayedHeld, err := coordinator.reserveProjectAuto(ctx, auto, epoch, 1)
	if err != nil || replayedQueued != queued || replayedHeld != held {
		t.Fatalf("existing Auto operation lost its immutable result: queued=%+v, held=%+v, err=%v", replayedQueued, replayedHeld, err)
	}
	last, page, err := writer.readCurrent(ctx, runner, auto.ID)
	if err != nil || last != released || page != 0 {
		t.Fatalf("V2 reader lost the released Auto ticket: ticket=%+v, page=%d, err=%v", last, page, err)
	}
	fresh := withProjectAutoRunner(domain.Run{ID: fixedAdmissionTestRun(t, "v2-auto-new")}, runner)
	if newQueued, newHeld, err := coordinator.reserveProjectAuto(ctx, fresh, epoch, 1); !errors.Is(err, errFixedAdmissionCorrupt) ||
		newQueued != (FixedAdmissionTicket{}) || newHeld != (FixedAdmissionTicket{}) {
		t.Fatalf("legacy Auto placement can write on a V2 head: queued=%+v, held=%+v, err=%v", newQueued, newHeld, err)
	}
	if _, _, found, err := legacy.readReceiptRow(ctx, runner, fixedAdmissionAutoFenceKind, epoch, fresh.ID); err != nil || found {
		t.Fatalf("rejected Auto placement touched the epoch fence: found=%t, err=%v", found, err)
	}
	if _, found, err := legacy.ReadOperation(ctx, runner, projectAutoEnqueueOperation(fresh.ID, epoch)); found || err != nil {
		t.Fatalf("rejected Auto placement created an operation receipt: found=%t, err=%v", found, err)
	}
	if _, _, err := writer.readCurrent(ctx, runner, fresh.ID); !errors.Is(err, gocql.ErrNotFound) {
		t.Fatalf("rejected Auto placement created a ticket: %v", err)
	}
	unchanged, err := writer.readHead(ctx, runner)
	if err != nil || unchanged != head {
		t.Fatalf("legacy Auto placement mutated the fenced head: head=%+v, err=%v", unchanged, err)
	}
	t.Log("fifo-op-v2-auto active_auto_blocks_activation=true pending_auto_release_blocks_activation=true exact_legacy_auto_replay=true released_auto_visible_after_activation=true legacy_new_auto_placement_closed=true no_partial_auto_write=true")
}
