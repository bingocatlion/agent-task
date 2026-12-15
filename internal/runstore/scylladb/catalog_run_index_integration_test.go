// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionCatalogResumesRunIndexWithoutRewritingV7Commands(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	db, plan := installScyllaCatalogBeforeProjectExtensions(t, ctx, session, keyspace)
	if len(plan) < catalogRunIndexVersion {
		t.Fatal("v8 execution migration unavailable")
	}
	for _, step := range plan[4 : catalogRunIndexVersion-1] {
		row, err := db.prepare(ctx, step)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.ensureMigrationSchema(ctx, plan[:step.Version], step); err != nil {
			t.Fatal(err)
		}
		if err := db.seal(ctx, row); err != nil {
			t.Fatal(err)
		}
	}
	before, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || before.Version != catalogRunIndexVersion-1 {
		t.Fatalf("predecessor version: %d, err=%v", before.Version, err)
	}
	legacy := &RunsRepo{session: session, table: qualifiedTable(keyspace, runCommandTable)}
	dispatch, live := createScyllaRun(t, ctx, legacy, "pre-index-running", "running")
	_, deleted := createScyllaRun(t, ctx, legacy, "pre-index-deleted", "queued")
	if ok, err := legacy.CancelQueuedRun(deleted.ID); err != nil || !ok {
		t.Fatalf("settle pre-index queued run: %t, %v", ok, err)
	}
	if err := legacy.DeleteRun(deleted.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := legacy.SealRunDispatch(dispatch.ProjectID, "pre-index-sealed"); !errors.Is(err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("pre-index seal: %v", err)
	}

	type rawEvidence struct {
		payload   []byte
		version   int64
		operation gocql.UUID
		updated   int64
	}
	readOriginal := func() rawEvidence {
		t.Helper()
		var old rawEvidence
		address, err := commandAddress(live.ID)
		if err != nil {
			t.Fatal(err)
		}
		query := "SELECT run_payload, command_version, operation_id, writetime(run_payload) FROM " + legacy.table + " WHERE command_id = ?"
		err = session.QueryWithContext(ctx, query, address).Consistency(gocql.LocalSerial).
			Scan(&old.payload, &old.version, &old.operation, &old.updated)
		if err != nil || old.updated == 0 || len(old.payload) == 0 {
			t.Fatalf("read raw run authority: %v", err)
		}
		return old
	}
	original := readOriginal()

	step := plan[catalogRunIndexVersion-1]
	prepared, err := db.prepare(ctx, step)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
		t.Fatal(err)
	}
	runs := runProjectionRepo(session, keyspace)
	address, err := commandAddress(live.ID)
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a stopped migration that materialized a run head before it
	// could publish the catalog receipt. The retry must keep those bytes.
	if err := runs.backfillRunIndex(ctx, address); err != nil {
		t.Fatal(err)
	}
	readHeaderTime := func() int64 {
		t.Helper()
		var wrote int64
		query := "SELECT writetime(run_header) FROM " + legacy.table + " WHERE command_id = ?"
		if err := session.QueryWithContext(ctx, query, address).Consistency(gocql.LocalSerial).Scan(&wrote); err != nil || wrote <= 0 {
			t.Fatalf("read materialized run header timestamp: %v", err)
		}
		return wrote
	}
	initialHeaderTime := readHeaderTime()
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	if _, err := OpenRunsRepo(ctx, second, keyspace); err == nil {
		t.Fatal("repository opened while v8 was still prepared")
	}
	upgraded := runConcurrentScyllaCatalog(t, ctx, keyspace, []*gocql.Session{session, second}, false)
	if !slices.Equal(upgraded.History[:before.Version], before.History) || upgraded.History[step.Version-1].BatchID != prepared.batch {
		t.Fatal("v8 resumption changed the predecessor ledger or replaced the prepared receipt")
	}
	after := readOriginal()
	if !bytes.Equal(after.payload, original.payload) || after.version != original.version || after.operation != original.operation ||
		after.updated != original.updated || readHeaderTime() != initialHeaderTime {
		t.Fatal("migration retry rewrote existing run evidence or its previously materialized header")
	}
	opened, err := OpenRunsRepo(ctx, second, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	list, err := opened.ListExecutionRunHeaders(ctx, []string{dispatch.ProjectID}, 8)
	if err != nil || len(list) != 1 || list[0].ID != live.ID || !list[0].CreatedAt.Equal(live.CreatedAt) {
		t.Fatalf("backfilled project listing: %v, %v", list, err)
	}
	if _, found, err := opened.RunAccess(deleted.ID); found || err != nil {
		t.Fatalf("deleted pre-index run must be an authorization miss: found=%t err=%v", found, err)
	}
	sealedID, err := RunIDForDispatch(dispatch.ProjectID, "pre-index-sealed")
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := opened.RunAccess(sealedID); found || err != nil {
		t.Fatalf("sealed pre-index command must be an authorization miss: found=%t err=%v", found, err)
	}
	replayed, err := opened.RunForDispatch(dispatch.ProjectID, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || replayed.ID != live.ID || replayed.Revision != live.Revision || len(replayed.Events) != len(live.Events) {
		t.Fatalf("read historical dispatch after index migration: %v", err)
	}
}
