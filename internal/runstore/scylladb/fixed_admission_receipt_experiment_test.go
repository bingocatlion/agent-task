// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

type attachClockWireCase struct {
	name      string
	batch     bool
	existing  bool
	clockInIf bool
}

func TestScyllaExecutionFixedAdmissionCASReceiptClockRF3(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalogWithReplication(t, 3)
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	table := qualifiedTable(keyspace, "attach_clock_fixture")
	ddl := "CREATE TABLE " + table + " (runner_id text, kind int, version bigint, clock_ms bigint, marker text, PRIMARY KEY (runner_id,kind))"
	if err := session.QueryWithContext(ctx, ddl).Exec(); err != nil {
		t.Fatal(err)
	}
	if err := session.AwaitSchemaAgreement(ctx); err != nil {
		t.Fatal(err)
	}
	queue := FixedAdmissionQueue{session: session, table: table}
	// The guard value is intentionally different from a wall clock generated
	// by CQL so an old image cannot be mistaken for the committed value.
	const oldClock int64 = 17
	const head, receipt = 0, 1
	seed := "INSERT INTO " + table + " (runner_id,kind,version,clock_ms,marker) VALUES (?,?,1,?,'before')"
	insert := "INSERT INTO " + table + " (runner_id,kind,version,clock_ms,marker) VALUES (?,?,1,toUnixTimestamp(now()),'receipt') IF NOT EXISTS"
	update := "UPDATE " + table + " SET version=2,clock_ms=toUnixTimestamp(now()),marker='after' WHERE runner_id=? AND kind=? IF version=1"
	read := "SELECT version,clock_ms,writetime(clock_ms),marker FROM " + table + " WHERE runner_id=? AND kind=?"

	for _, arm := range []attachClockWireCase{
		{name: "single-insert"},
		{name: "single-update", existing: true},
		{name: "single-update-clock-in-guard", existing: true, clockInIf: true},
		{name: "batch-insert", batch: true},
		{name: "batch-update", batch: true, existing: true},
		{name: "batch-update-clock-in-guard", batch: true, existing: true, clockInIf: true},
	} {
		t.Run(arm.name, func(t *testing.T) {
			if arm.existing {
				if err := queue.query(ctx, seed, arm.name, head, oldClock).Consistency(gocql.LocalQuorum).Exec(); err != nil {
					t.Fatal(err)
				}
			}
			stmt := insert
			args := []any{arm.name, head}
			if arm.existing {
				stmt = update
				if arm.clockInIf {
					stmt += " AND clock_ms=?"
					args = append(args, oldClock)
				}
			}
			wire := make(map[string]any)
			wireRows := []map[string]any{wire}
			var applied bool
			var err error
			if arm.batch {
				batch := queue.admissionBatch(ctx)
				batch.Query(stmt, args...)
				batch.Query(insert, arm.name, receipt)
				var iter *gocql.Iter
				applied, iter, err = session.MapExecuteBatchCAS(batch, wire)
				if iter != nil {
					wireRows[0] = maps.Clone(wire)
					for {
						row := make(map[string]any)
						if !iter.MapScan(row) {
							break
						}
						wireRows = append(wireRows, row)
					}
					err = errors.Join(err, iter.Close())
				}
			} else {
				applied, err = queue.query(ctx, stmt, args...).Consistency(gocql.LocalQuorum).
					SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).Idempotent(false).MapScanCAS(wire)
			}
			if err != nil || !applied {
				t.Fatalf("CQL-generated clock write: applied=%t err=%v", applied, err)
			}
			kind, wantMarker, wantVersion := head, "receipt", int64(1)
			if arm.batch {
				kind = receipt
			} else if arm.existing {
				wantMarker, wantVersion = "after", 2
			}

			var stamp, writeTime, version int64
			var marker string
			for attempt := 0; attempt < 2; attempt++ {
				var ts, physicalWrite, gotVersion int64
				var gotMarker string
				err := peer.QueryWithContext(ctx, read, arm.name, kind).Consistency(gocql.LocalSerial).
					Scan(&gotVersion, &ts, &physicalWrite, &gotMarker)
				if err != nil || ts <= oldClock || physicalWrite <= 0 || gotVersion != wantVersion || gotMarker != wantMarker {
					t.Fatalf("peer did not read the exact persisted CQL result: version=%d clock=%d writetime=%d marker=%q err=%v",
						gotVersion, ts, physicalWrite, gotMarker, err)
				}
				if attempt == 1 && (ts != stamp || physicalWrite != writeTime || gotMarker != marker || gotVersion != version) {
					t.Fatal("independent serial reads disagreed on the persisted result")
				}
				stamp, writeTime, marker, version = ts, physicalWrite, gotMarker, gotVersion
			}

			// For a batch an equal clock is usable only if the response
			// identifies the specific receipt, not the head or another row.
			matches := false
			for i, row := range wireRows {
				keys := slices.Sorted(maps.Keys(row))
				wireClock, knownClock := row["clock_ms"].(int64)
				matchingRow := !arm.batch || row["runner_id"] == arm.name && fmt.Sprint(row["kind"]) == "1"
				matches = matches || knownClock && wireClock == stamp && matchingRow
				t.Logf("attach-cas-clock arm=%s row=%d keys=%v version=%v kind=%v marker=%v clock_ms=%v",
					arm.name, i, keys, row["version"], row["kind"], row["marker"], row["clock_ms"])
			}
			t.Logf("attach-cas-clock arm=%s applied=true peer_version=%d peer_clock_ms=%d peer_writetime_us=%d exact_committed_clock_returned=%t",
				arm.name, version, stamp, writeTime, matches)
		})
	}
}

func TestScyllaExecutionFixedAdmissionIndependentAttachProofRF3(t *testing.T) {
	f := testFixedAdmissionCoordinatorWithReplication(t, 3)
	proposed, dispatch := coordinatorRun("independent-attach-proof", f.actor)
	run, created, err := f.first.runs.CreateFixedAdmissionRun(f.ctx, proposed, dispatch)
	if err != nil || !created {
		t.Fatalf("create exact command: created=%t err=%v", created, err)
	}
	operation := admissionOperation(run.ID, 0, "enqueue")
	ticket, err := f.first.queue.Enqueue(f.ctx, coordinatorRunner, run.ID, operation)
	if err != nil {
		t.Fatal(err)
	}
	type observation struct {
		runVersion   int
		runUpdatedAt time.Time
		attachEvents int
	}
	observe := func(phase, state, status string) observation {
		t.Helper()
		receipt, found, err := f.peer.queue.ReadOperation(f.ctx, coordinatorRunner, operation)
		if err != nil || !found || receipt != ticket {
			t.Fatalf("%s changed the immutable original receipt: found=%t err=%v", phase, found, err)
		}
		currentTicket, found, err := f.peer.queue.ReadTicket(f.ctx, coordinatorRunner, run.ID)
		if err != nil || !found || currentTicket != ticket {
			t.Fatalf("%s changed the Runner's current ticket before queue settlement: found=%t err=%v", phase, found, err)
		}
		current, found, err := f.peer.runs.ReadFixedRunAdmission(f.ctx, run.ID)
		if err != nil || !found || current.State != state || current.Run.Status != status {
			t.Fatalf("%s command proof: found=%t state=%s status=%s err=%v", phase, found, current.State, current.Run.Status, err)
		}
		if current.State == FixedAdmissionQueued && current.Ticket != ticket {
			t.Fatalf("%s command bound a different ticket", phase)
		}
		public, err := f.peer.runs.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
		if err != nil || public.ID != current.Run.ID || public.Revision != current.Run.Revision ||
			public.Status != current.Run.Status || !public.UpdatedAt.Equal(current.Run.UpdatedAt) {
			t.Fatalf("%s by-key state disagreed with command authority: %v", phase, err)
		}
		heads, err := f.peer.runs.ListExecutionRunHeaders(f.ctx, []string{dispatch.ProjectID}, 0)
		if err != nil || len(heads) != 1 || heads[0].ID != run.ID || heads[0].Revision != public.Revision ||
			heads[0].Status != public.Status || !heads[0].UpdatedAt.Equal(public.UpdatedAt) {
			t.Fatalf("%s indexed header disagreed with the exact command: %v", phase, err)
		}
		var eventCount int
		for _, event := range public.Events {
			if event.Type == "run.queue_ticket" {
				eventCount++
				if event.ID != fmt.Sprintf("admission:run.queue_ticket:%s", operation) || event.Timestamp.After(public.UpdatedAt) ||
					phase == "A1" && !event.Timestamp.Equal(public.UpdatedAt) {
					t.Fatalf("%s published invalid attach event identity or clock", phase)
				}
			}
		}
		t.Logf("attach-proof phase=%s command_state=%s run_status=%s revision=%d attachment_events=%d queue_proofs_equal=true",
			phase, current.State, public.Status, public.Revision, eventCount)
		return observation{runVersion: public.Revision, runUpdatedAt: public.UpdatedAt, attachEvents: eventCount}
	}
	q1 := observe("Q1", FixedRunAwaitingTicket, "queued")
	if _, err := f.first.runs.AttachFixedRunTicket(f.ctx, ticket); err != nil {
		t.Fatal(err)
	}
	a1 := observe("A1", FixedAdmissionQueued, "queued")
	// Commit only the command cancellation. Stop at this durable boundary,
	// before queue rejection can make the Runner's two proofs different.
	if _, err := f.first.runs.CancelUnstartedFixedRun(f.ctx, ticket, "receipt proof fixture"); err != nil {
		t.Fatal(err)
	}
	c1 := observe("C1", FixedAdmissionQueued, "cancelled")
	if q1.attachEvents != 0 || a1.attachEvents != 1 || c1.attachEvents != 1 ||
		a1.runVersion != q1.runVersion+1 || c1.runVersion != a1.runVersion+1 ||
		a1.runUpdatedAt.Before(q1.runUpdatedAt) || c1.runUpdatedAt.Before(a1.runUpdatedAt) {
		t.Fatal("identical Runner proofs masked a missing or duplicated command transition")
	}
	exactReplay, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch)
	if err != nil || exactReplay.ID != run.ID || exactReplay.Revision != c1.runVersion ||
		exactReplay.Status != "cancelled" || !exactReplay.UpdatedAt.Equal(c1.runUpdatedAt) {
		t.Fatalf("exact POST replay did not observe canonical cancellation: %v", err)
	}
}
