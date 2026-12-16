// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"agentflow/migrations"
)

func TestScyllaCheckpointMigrationReleases(t *testing.T) {
	for _, release := range []struct{ sql, digest string }{
		{migrations.ExecutionMySQLScyllaReverseRelease, "b5561d9fb1fd520ed2b1bbfc9900eb4763d92067ef394ebd228493fae5c9aaf0"},
		{migrations.ExecutionMySQLScyllaRunnerHistoryRelease, "3cf1b0a2a6aee7209b510ce423b6a9388dff79eb0f528def61e9b7411d005865"},
		{migrations.ExecutionMySQLScyllaReconciliationRelease, "28be9ff33b7353334a2b658d053829694e50c83e30e70d6c1215c3557e3b8f5c"},
		{migrations.ExecutionMySQLScyllaReturnRelease, "f3fd4dfd7f6a927d5635f98b0a72c8998b2c2582c25124224b285834c9a58bb6"},
		{migrations.ExecutionMySQLScyllaCheckpointRelease, "619f22ce30ad731436f4b37fddcb797dea2e11c7a4820deb929954ea700faaae"},
	} {
		if mysqlReverseHash(release.sql) != release.digest {
			t.Fatalf("changed released SQL %s", release.digest)
		}
	}
	old := ScyllaMySQLReconciliationReceipt{Version: 1}
	raw, err := json.Marshal(old)
	if err != nil || bytes.Contains(raw, []byte("checkpoint")) || len(old.binding()) != 10 {
		t.Fatal("v1 receipt or binding changed")
	}
}

func TestScyllaCheckpointHistoryBindsBytesAndOrder(t *testing.T) {
	receipt := ScyllaMySQLReconciliationReceipt{Version: 2, CheckpointVersion: 60, CheckpointReleaseSHA256: checkpointRelease("stage").ReleaseSHA256}
	row := func(index int64, data []byte) MySQLReverseStageRow {
		t.Helper()
		r, err := NewScyllaMySQLCheckpointRow(ScyllaCheckpointChunks, map[string]any{"checkpoint_id": "retained", "chunk_index": index, "bucket": int64(0), "sha256": "constant", "chunk_data": data})
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	first, last := row(0, []byte{0, 255}), row(1, []byte{42})
	bind := func(r ScyllaMySQLReconciliationReceipt, rows ...MySQLReverseStageRow) string {
		t.Helper()
		digest, counts, ordered, err := bindMySQLReverseStageRows(scyllaCheckpointRelations, r.binding(), rows)
		if err != nil || counts[ScyllaCheckpointChunks] != 2 || ordered[0].Values[1] != int64(0) {
			t.Fatalf("checkpoint ordering: %v", err)
		}
		return digest
	}
	digest := bind(receipt, last, first)
	if digest != bind(receipt, first, last) || digest == bind(receipt, row(0, []byte{1, 255}), last) {
		t.Fatal("chunk digest ignored data or depended on arrival order")
	}
	changed := receipt
	changed.CheckpointReleaseSHA256 = "different"
	if digest == bind(changed, first, last) || slices.Equal(receipt.binding(), changed.binding()) {
		t.Fatal("checkpoint history lost its SQL release binding")
	}
	if _, _, _, err := bindMySQLReverseStageRows(scyllaCheckpointRelations, receipt.binding(), []MySQLReverseStageRow{first, first}); err == nil {
		t.Fatal("duplicate chunk accepted")
	}
	if _, _, _, err := bindMySQLReverseStageRows(scyllaMySQLRunnerHistoryRelations(), nil, []MySQLReverseStageRow{first}); err == nil {
		t.Fatal("legacy history accepted a workspace chunk")
	}
}
