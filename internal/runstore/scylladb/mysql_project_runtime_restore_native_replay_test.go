// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestMySQLScyllaRuntimeRestoreNativeReplayAndIndependentReadback(t *testing.T) {
	const keyspace = "fixture_plan"
	const sourceFormat = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	format, version := scyllaReturnSnapshotVersions(sourceFormat)
	original, err := newScyllaRuntimeRestoreNativeInventory(sourceFormat, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := original.add(artifactBlobTable, map[string]any{"artifact_key": "sealed-artifact", "run_id": "sealed-run", "blob_id": ""}); err != nil {
		t.Fatal(err)
	}
	old := original.added[original.orderedAddedCoordinates()[0]]
	inventory, err := newScyllaRuntimeRestoreNativeInventory(sourceFormat, []executionstorage.ScyllaMySQLNativeRow{executionstorage.ScyllaMySQLNativeRow(old)})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"new-first", "new-second"} {
		if err := inventory.add(artifactBlobTable, map[string]any{"artifact_key": name, "run_id": "ordinary-run", "blob_id": ""}); err != nil {
			t.Fatal(err)
		}
	}
	physicalIDs := make(map[string]gocql.UUID)
	for _, table := range slices.Sorted(maps.Keys(inventory.catalog)) {
		id, err := gocql.RandomUUID()
		if err != nil {
			t.Fatal(err)
		}
		physicalIDs[table] = id
	}
	nativeBaseline, err := inventory.sealedPhysicalSnapshot(keyspace, version, format, physicalIDs)
	if err != nil {
		t.Fatal(err)
	}
	nativeSHA, counts, err := inventory.digest()
	if err != nil {
		t.Fatal(err)
	}
	plan := MySQLScyllaRuntimeRestorePlan{Kind: scyllaRuntimeRestorePlanKind, Version: scyllaRuntimeRestorePlanVersion,
		Binding:              executionstorage.ScyllaMySQLReturnBinding{Source: executionstorage.ScyllaMySQLReverseSourceProof{Keyspace: keyspace, Format: sourceFormat}},
		NativeBaselineSHA256: nativeBaseline, NativeRowsSHA256: nativeSHA, NativeRowCounts: counts}
	plan.PlanSHA256, err = hashMySQLScyllaReport(plan)
	if err != nil {
		t.Fatal(err)
	}
	stored := map[string]ScyllaMySQLReverseNativeRow{old.text("artifact_key"): old}
	read := func(_ context.Context, capture scyllaReverseRowCapture) (map[string]gocql.UUID, error) {
		for _, row := range stored {
			if err := capture(row.Table, row.Columns, recommissionCells(row)); err != nil {
				return nil, err
			}
		}
		return physicalIDs, nil
	}
	fenced := true
	check := func(context.Context) error {
		if !fenced {
			return errors.New("fixture lost a MySQL writer fence")
		}
		return nil
	}
	interrupted := errors.New("fixture lost the first conditional insert response")
	writes := 0
	write := func(_ context.Context, row ScyllaMySQLReverseNativeRow) error {
		key := row.text("artifact_key")
		if stored[key].Table != "" {
			t.Fatalf("replay attempted to overwrite %s", key)
		}
		stored[key] = row
		writes++
		if writes == 1 {
			return interrupted
		}
		return nil
	}
	if err := inventory.restoreRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read, write, nil); !errors.Is(err, interrupted) || writes != 1 {
		t.Fatalf("did not leave one exact staged row after interruption: %v", err)
	}
	if err := inventory.verifyRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read); err == nil {
		t.Fatal("independent readback accepted an unfinished append")
	}
	if err := inventory.restoreRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read, write, nil); err != nil || writes != 2 {
		t.Fatalf("could not resume without a duplicate write: %v", err)
	}
	if err := inventory.restoreRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read, write, nil); err != nil || writes != 2 {
		t.Fatalf("verified replay performed another native write: %v", err)
	}
	if err := inventory.verifyRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read); err != nil {
		t.Fatal(err)
	}
	changed := cloneRecommissionRow(old)
	changed.Cells[slices.Index(changed.Columns, `"blob_id"`)] = nil
	stored[old.text("artifact_key")] = changed
	if err := inventory.verifyRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read); err == nil {
		t.Fatal("independent readback accepted a changed sealed NULL marker")
	}
	stored[old.text("artifact_key")] = old
	physicalIDs[artifactBlobTable], err = gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	if err := inventory.verifyRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read); err == nil {
		t.Fatal("independent readback accepted a substituted physical table")
	}
	fenced = false
	if err := inventory.restoreRuntimeNativeRows(t.Context(), plan, plan.PlanSHA256, check, read, write, nil); err == nil || writes != 2 {
		t.Fatal("unfenced restore reached the native writer")
	}
}

func TestMySQLScyllaRuntimeRestoreConditionalWireInsert(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	const sourceFormat = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	inventory, err := newScyllaRuntimeRestoreNativeInventory(sourceFormat, nil)
	if err != nil {
		t.Fatal(err)
	}
	id, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"new-artifact", "occupied-artifact"} {
		if err := inventory.add(artifactBlobTable, map[string]any{"artifact_key": key, "run_id": "ordinary-run", "upload_id": id,
			"size": int64(3), "chunks": 1, "digest": artifactDigest([]byte{0x00, 0xff, 0x63})}); err != nil {
			t.Fatal(err)
		}
	}
	config := testScyllaConnection(t, keyspace)
	peer, err := OpenConnection(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	target := &mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: config}, runs: versionedRunsRepo(session, keyspace, catalogMySQLIssueDispatchVersion)}
	table := qualifiedTable(keyspace, artifactBlobTable)
	if err := peer.QueryWithContext(ctx, "INSERT INTO "+table+" (artifact_key,run_id) VALUES (?,?)", "occupied-artifact", "sealed-run").Exec(); err != nil {
		t.Fatal(err)
	}
	for _, row := range inventory.added {
		key := row.text("artifact_key")
		if key == "occupied-artifact" {
			if err := inventory.insertRuntimeNativeRow(ctx, target, row); err == nil {
				t.Fatal("conditional insert overwrote an occupied physical coordinate")
			}
			continue
		}
		for range 2 {
			if err := inventory.insertRuntimeNativeRow(ctx, target, row); err != nil {
				t.Fatal(err)
			}
		}
		var actualRun string
		var actualID gocql.UUID
		var actualSize int64
		var actualChunks int
		err := peer.QueryWithContext(ctx, "SELECT run_id,upload_id,size,chunks FROM "+table+" WHERE artifact_key=?", key).
			Consistency(gocql.LocalQuorum).Scan(&actualRun, &actualID, &actualSize, &actualChunks)
		if err != nil || actualRun != "ordinary-run" || actualID != id || actualSize != 3 || actualChunks != 1 {
			t.Fatalf("independent CQL readback differs: %s %s %d %d %v", actualRun, actualID, actualSize, actualChunks, err)
		}
	}
	assertRuntimeNativeRestorePhysicalReplay(t, ctx, target, peer, config)
}

func assertRuntimeNativeRestorePhysicalReplay(t *testing.T, ctx context.Context, writer *mySQLScyllaTarget, separate *gocql.Session, config ConnectionConfig) {
	t.Helper()
	auditor := &mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: config}, admin: separate,
		runs: versionedRunsRepo(separate, config.Keyspace, mySQLReverseSourceCatalog)}
	plan := MySQLScyllaRuntimeRestorePlan{Kind: scyllaRuntimeRestorePlanKind, Version: scyllaRuntimeRestorePlanVersion,
		Binding: executionstorage.ScyllaMySQLReturnBinding{CandidateIdentitySHA256: strings.Repeat("d", 64),
			Source: executionstorage.ScyllaMySQLReverseSourceProof{Keyspace: config.Keyspace, ProjectID: "fixture-project", ScyllaCandidateSHA256: strings.Repeat("e", 64)}},
		AuthoritySHA256: strings.Repeat("a", 64), AuditSHA256: strings.Repeat("b", 64), SourceBindingSHA256: strings.Repeat("c", 64),
		CandidateRowsSHA256: strings.Repeat("f", 64), BatchID: "sql065_fixture"}
	snapshot, err := newScyllaRuntimeRestoreNativeInventory(0, nil)
	if err != nil {
		t.Fatal(err)
	}
	var baseline []executionstorage.ScyllaMySQLNativeRow
	ids, err := snapshot.scanRuntimeNativeRows(ctx, auditor, plan, func(table string, columns []string, cells []reverseSourceCell) error {
		row := executionstorage.ScyllaMySQLNativeRow{Table: table, Columns: slices.Clone(columns), Cells: make([][]byte, len(cells))}
		for index, cell := range cells {
			row.Cells[index] = slices.Clone(cell.data)
		}
		baseline = append(baseline, row)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err = newScyllaRuntimeRestoreNativeInventory(0, baseline)
	if err != nil {
		t.Fatal(err)
	}
	format, version := scyllaReturnSnapshotVersions(0)
	plan.NativeBaselineSHA256, err = snapshot.sealedPhysicalSnapshot(config.Keyspace, version, format, ids)
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"conditional-first", "conditional-second"} {
		if err := snapshot.add(artifactBlobTable, map[string]any{"artifact_key": key, "run_id": "ordinary-run"}); err != nil {
			t.Fatal(err)
		}
	}
	plan.NativeRowsSHA256, plan.NativeRowCounts, err = snapshot.digest()
	if err != nil {
		t.Fatal(err)
	}
	plan.PlanSHA256, err = hashMySQLScyllaReport(plan)
	if err != nil {
		t.Fatal(err)
	}
	journal, err := newScyllaRuntimeRestoreJournal(plan, "fixture_historical_restorer")
	if err != nil {
		t.Fatal(err)
	}
	prepared := false
	readback := func(ctx context.Context, capture scyllaReverseRowCapture) (map[string]gocql.UUID, error) {
		return journal.scan(ctx, snapshot, auditor, plan, prepared, capture)
	}
	prepare := func(ctx context.Context) error {
		if err := journal.prepare(ctx, writer); err != nil {
			return err
		}
		prepared = true
		return nil
	}
	checkFixture := func(ctx context.Context) error { return ctx.Err() }
	interrupted := errors.New("fixture lost native response after one CQL append")
	writes := 0
	write := func(ctx context.Context, row ScyllaMySQLReverseNativeRow) error {
		if err := snapshot.insertRuntimeNativeRow(ctx, writer, row); err != nil {
			return err
		}
		writes++
		if writes == 1 {
			return interrupted
		}
		return nil
	}
	if err := snapshot.restoreRuntimeNativeRows(ctx, plan, plan.PlanSHA256, checkFixture, readback, write, prepare); !errors.Is(err, interrupted) {
		t.Fatalf("fixture did not leave a recoverable CQL prefix: %v", err)
	}
	if err := snapshot.verifyRuntimeNativeRows(ctx, plan, plan.PlanSHA256, checkFixture, readback); err == nil {
		t.Fatal("independent session accepted an incomplete physical append")
	}
	if conflicting, err := newScyllaRuntimeRestoreJournal(plan, "different_restorer"); err != nil || conflicting.prepare(ctx, writer) == nil {
		t.Fatal("a different restorer replaced the durable plan preparation")
	}
	if err := snapshot.restoreRuntimeNativeRows(ctx, plan, plan.PlanSHA256, checkFixture, readback, write, prepare); err != nil || writes != 2 {
		t.Fatalf("fixture failed to independently confirm the resumed CQL append: %d %v", writes, err)
	}
	receipt, err := snapshot.readbackRuntimeNativeRestore(ctx, plan, plan.PlanSHA256, checkFixture, readback)
	if err != nil || receipt.RuntimeWriterAuthorized || receipt.PlanSHA256 != plan.PlanSHA256 || receipt.NativeRowsSHA256 != plan.NativeRowsSHA256 ||
		receipt.Binding != plan.Binding || receipt.NativeRowCounts[artifactBlobTable] != 2 {
		t.Fatalf("separate readback did not record the exact historical append: %+v %v", receipt, err)
	}
}

func TestMySQLScyllaRuntimeRestoreNativeGateRequiresCompleteImmutableArchive(t *testing.T) {
	const format = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	digest := strings.Repeat("a", 64)
	inventory, err := newScyllaRuntimeRestoreNativeInventory(format, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := inventory.add(artifactBlobTable, map[string]any{"artifact_key": "first", "run_id": "ordinary-run"}); err != nil {
		t.Fatal(err)
	}
	plan := MySQLScyllaRuntimeRestorePlan{Kind: scyllaRuntimeRestorePlanKind, Version: scyllaRuntimeRestorePlanVersion,
		Binding:              executionstorage.ScyllaMySQLReturnBinding{Source: executionstorage.ScyllaMySQLReverseSourceProof{Keyspace: "fixture_plan"}},
		NativeBaselineSHA256: digest, AddedRowCounts: map[string]int{"runner_tasks": 1}, RequiresNativeMapping: []string{"runner_tasks"}}
	bind := func() {
		t.Helper()
		plan.NativeRowsSHA256, plan.NativeRowCounts, err = inventory.digest()
		if err != nil {
			t.Fatal(err)
		}
		plan.PlanSHA256 = ""
		plan.PlanSHA256, err = hashMySQLScyllaReport(plan)
		if err != nil {
			t.Fatal(err)
		}
	}
	bind()
	if err := inventory.checkVerifiedPlan(plan, plan.PlanSHA256); err == nil {
		t.Fatal("historical application accepted a pending Runner task without exact archived evidence")
	}
	migration := MySQLScyllaProjectMigration{BatchID: "sql065_fixture", ProjectID: "fixture-project",
		SourceIdentitySHA256: digest, SourceSHA256: digest, TargetIdentitySHA256: digest}
	plan.ArchivedHistorySHA256, plan.ArchivedHistoryRows, err = inventory.addHistorical(migration, map[string][]scyllaRuntimeRestoreHistoricalRow{
		"runner_tasks": {{key: digest, sourceDigest: digest, data: []byte("exact typed fixture proof")}},
	})
	if err != nil {
		t.Fatal(err)
	}
	bind()
	if err := inventory.checkVerifiedPlan(plan, plan.PlanSHA256); err != nil || plan.RuntimeWriterAuthorized {
		t.Fatalf("complete archived evidence should allow only the data append: %v", err)
	}
	grants, err := inventory.runtimeRestorePermissions(plan, plan.PlanSHA256)
	if err != nil || len(grants) != 4 || !grants[[2]string{"<table fixture_plan." + mySQLStageRowsTable + ">", "MODIFY"}] ||
		!grants[[2]string{"<table fixture_plan." + artifactBlobTable + ">", "SELECT"}] {
		t.Fatalf("restorer did not receive only the planned per-table permissions: %v", err)
	}
	if err := inventory.add(projectTable, map[string]any{"project_id": "fixture-project"}); err != nil {
		t.Fatal(err)
	}
	bind()
	if _, err := inventory.runtimeRestorePermissions(plan, plan.PlanSHA256); err == nil {
		t.Fatal("a planned key alone authorized historical restorer access to project authority")
	}
}
