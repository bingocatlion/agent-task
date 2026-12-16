// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
)

func TestMySQLScyllaRuntimeRestoreDeltaPreservesSealedScope(t *testing.T) {
	const project = "fixture-project"
	digest := strings.Repeat("b", 64)
	instant := time.Unix(1700000000, 0).UTC()
	dispatch := func(project, key, run string) executionstorage.MySQLReverseStageRow {
		t.Helper()
		row, err := executionstorage.NewMySQLReverseStageRow("run_dispatch_keys", map[string]any{
			"project_id": project, "dispatch_key": key, "run_id": run, "fingerprint": digest, "created_at": instant,
		})
		if err != nil {
			t.Fatal(err)
		}
		return row
	}
	old := dispatch(project, "old", "run-old")
	new := dispatch(project, "new", "run-new")
	read := func(rows []executionstorage.MySQLReverseStageRow) scyllaRuntimeRestoreTableReader {
		return func(_ context.Context, name string, visit func(executionstorage.MySQLReverseStageRow) error) error {
			if name != "run_dispatch_keys" {
				t.Fatal("unexpected source relation")
			}
			for _, row := range rows {
				if err := visit(row); err != nil {
					return err
				}
			}
			return nil
		}
	}
	for _, test := range []struct {
		name  string
		rows  []executionstorage.MySQLReverseStageRow
		valid bool
	}{
		{"additive", []executionstorage.MySQLReverseStageRow{old, new}, true},
		{"removed history", []executionstorage.MySQLReverseStageRow{new}, false},
		{"changed history", []executionstorage.MySQLReverseStageRow{dispatch(project, "old", "different"), new}, false},
		{"foreign dispatch", []executionstorage.MySQLReverseStageRow{old, dispatch("foreign", "new", "run-new")}, false},
		{"duplicate coordinate", []executionstorage.MySQLReverseStageRow{old, new, new}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			delta := scyllaRuntimeRestoreDelta{previous: map[string]map[string]string{}, added: map[string][]scyllaRuntimeRestoreRow{}}
			err := delta.compare(t.Context(), executionstorage.ScyllaMySQLReverseSourceProof{ProjectID: project},
				[]executionstorage.MySQLReverseStageRow{old}, map[string]int{"run_dispatch_keys": len(test.rows)}, read(test.rows))
			if (err == nil) != test.valid {
				t.Fatalf("compare returned %v", err)
			}
			if test.valid && (len(delta.added["run_dispatch_keys"]) != 1 || delta.added["run_dispatch_keys"][0].runID != "run-new") {
				t.Fatal("old dispatch was included in the additive plan")
			}
		})
	}
}

func TestMySQLScyllaRuntimeRestoreProjectionRetainsIdentityAndApproval(t *testing.T) {
	const project, runID, dispatchKey = "fixture-project", "run-original", "fixture-dispatch"
	fingerprint := strings.Repeat("b", 64)
	instant := time.Unix(1700000000, 0).UTC()
	body := []byte("fixture artifact bytes")
	marshal := func(v any) []byte {
		t.Helper()
		body, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	record := executionstorage.MySQLMongoProjectRoot{
		Root: &executionstorage.MySQLSettledMigrationRoot{
			Dispatch:          executionstorage.MySQLDispatchAuditKey{Key: dispatchKey, RunID: runID, Fingerprint: fingerprint, Disposition: "present"},
			DispatchCreatedAt: instant,
			Run: executionstorage.MySQLMigrationRootRun{
				ID: runID, Status: "succeeded", WorkflowID: "fixture-workflow", Revision: sql.NullInt64{Int64: 2, Valid: true},
				CreatedAt: sql.NullTime{Time: instant, Valid: true}, UpdatedAt: sql.NullTime{Time: instant, Valid: true},
				Snapshot: marshal(domain.WorkflowDefinition{ID: "fixture-workflow", Nodes: []domain.WorkflowNode{{ID: "review", Type: "approval"}}}),
				ExecutionContext: marshal(domain.TelemetryContext{
					ProjectID: project, RunID: runID, ExecutionRunnerID: "fixture-runner", ResponsibleUserID: 7,
				}),
			},
			Nodes: []executionstorage.MySQLMigrationRootNode{{
				RunID: runID, NodeID: "review", Status: "succeeded", Attempt: 1,
				Payload: marshal(domain.NodeRun{NodeID: "review", Status: "succeeded", Attempt: 1,
					Approval: &domain.NodeApproval{UserID: 7, Login: "fixture", Attempt: 1}}),
			}},
		},
		Artifacts: []executionstorage.MySQLMongoArtifact{{
			Header: executionstorage.MySQLMigrationRootArtifact{
				Verified: executionstorage.MySQLMigrationArtifact{ID: "fixture-artifact", NodeID: "review", Attempt: 1,
					SizeBytes: int64(len(body)), SHA256: artifactDigest(body)},
				CreatedAt: sql.NullTime{Time: instant, Valid: true},
			},
			Chunks: [][]byte{body},
		}},
	}
	collect := func(_ context.Context, key string) (executionstorage.MySQLMongoProjectRoot, []executionstorage.MySQLMongoProofRow, error) {
		if key != dispatchKey {
			t.Fatalf("unexpected requested dispatch %q", key)
		}
		return record, []executionstorage.MySQLMongoProofRow{{Kind: "run", ID: runID, Encoded: []byte("proof")}}, nil
	}
	migration := MySQLScyllaProjectMigration{BatchID: "fixture-batch", ProjectID: project, SourceIdentitySHA256: fingerprint,
		SourceSHA256: strings.Repeat("a", 64), TargetIdentitySHA256: strings.Repeat("c", 64)}
	delta := scyllaRuntimeRestoreDelta{added: map[string][]scyllaRuntimeRestoreRow{
		"runs":               {{runID: runID}},
		"run_dispatch_keys":  {{runID: runID, dispatchKey: dispatchKey, fingerprint: fingerprint}},
		"runner_tasks":       {{runID: runID, runnerID: "fixture-runner", recordID: "fixture-task"}},
		"runner_task_events": {{recordID: "fixture-task"}},
	}}
	const format = executionstorage.ScyllaMySQLReverseNativeIssueFormat
	inventory, err := newScyllaRuntimeRestoreNativeInventory(format, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, digest, err := delta.project(t.Context(), migration, runID, nil, collect, inventory)
	if err != nil || len(got) != 1 || got[0].RunID != runID || got[0].DispatchKey != dispatchKey ||
		got[0].Fingerprint != fingerprint || got[0].Approvals != 1 || got[0].Artifacts != 1 || !validMySQLHistorySHA256(digest) {
		t.Fatalf("unexpected restore projection: %+v %v", got, err)
	}
	if replay, digest2, err := delta.project(t.Context(), migration, runID, nil, collect, nil); err != nil || digest2 != digest || !slices.Equal(got, replay) {
		t.Fatalf("replay changed the exact projected command: %+v %v", replay, err)
	}
	nativeDigest, counts, err := inventory.digest()
	if err != nil || !validMySQLHistorySHA256(nativeDigest) || counts[runCommandTable] != 1 || counts[mySQLRunAliasTable] != 1 ||
		counts[artifactBlobTable] != 1 || counts[artifactChunkTable] != 1 || counts[mySQLStageRowsTable] != 1 ||
		counts[runIndexTable] != 2 || counts[runIndexBucketsTable] != 2 {
		t.Fatalf("incorrect physical Run projection: %+v %v", counts, err)
	}
	var previousBucket executionstorage.ScyllaMySQLNativeRow
	for key, row := range inventory.added {
		if key.table == runIndexBucketsTable {
			previousBucket = executionstorage.ScyllaMySQLNativeRow(row)
			break
		}
	}
	sealed := []executionstorage.ScyllaMySQLNativeRow{previousBucket}
	shared, err := newScyllaRuntimeRestoreNativeInventory(format, sealed)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := delta.project(t.Context(), migration, runID, sealed, collect, shared); err != nil {
		t.Fatal(err)
	}
	if sha, counts, err := shared.digest(); err != nil || sha == nativeDigest || counts[runIndexBucketsTable] != 1 || counts[runIndexTable] != 2 {
		t.Fatalf("an existing immutable index bucket should require no new write: %+v %v", counts, err)
	}
	batch := migration.batchUUID()
	artifactKey := mySQLInlineArtifactAddress(runID, "fixture-artifact")
	upload := mySQLStageUUID(batch.String(), migration.SourceSHA256, "artifact", artifactKey)
	for _, collision := range []struct {
		table, column string
		value         []byte
	}{
		{runCommandTable, `"command_id"`, []byte(got[0].CommandAddress)},
		{mySQLRunAliasTable, `"run_id"`, []byte(runID)},
		{runIndexTable, `"command_id"`, []byte(got[0].CommandAddress)},
		{mySQLStageRowsTable, `"batch_id"`, batch[:]},
		{mySQLRunPublicationTable, `"batch_id"`, batch[:]},
		{artifactBlobTable, `"artifact_key"`, []byte(artifactKey)},
		{artifactBlobTable, `"upload_id"`, upload[:]},
		{artifactChunkTable, `"upload_id"`, upload[:]},
	} {
		archive := []executionstorage.ScyllaMySQLNativeRow{{Table: collision.table,
			Columns: []string{collision.column}, Cells: [][]byte{collision.value}}}
		if _, _, err := delta.project(t.Context(), migration, runID, archive, collect, nil); err == nil {
			t.Fatalf("plan accepted a sealed native collision in %s %s", collision.table, collision.column)
		}
	}
	delta.added["runner_task_events"][0].recordID = "foreign-task"
	if _, _, err := delta.project(t.Context(), migration, runID, nil, collect, nil); err == nil {
		t.Fatal("plan accepted an event detached from the new Runner task cohort")
	}
}
