// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestScyllaMySQLRuntimeHistoricalArchiveRetiresRunnerCredential(t *testing.T) {
	const format = ScyllaMySQLReverseNativeIssueFormat
	const table = "runners"
	relation, err := scyllaMySQLRestoreRelation(format, table)
	if err != nil {
		t.Fatal(err)
	}
	credential := strings.Repeat("a", 64)
	values := make([]any, len(relation.columns))
	values[slices.Index(relation.columns, "id")] = "runner-archived"
	values[slices.Index(relation.columns, "session_token_hash")] = credential
	values[slices.Index(relation.columns, "session_expires_at")] = time.Date(2026, 12, 16, 1, 2, 3, 456789000, time.UTC)
	row := MySQLReverseStageRow{Table: table, Columns: relation.columns, Values: values}
	key, digest, err := ScyllaMySQLRestoreRowEvidence(format, row)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := EncodeScyllaMySQLRuntimeHistory(format, row)
	var frame scyllaMySQLRuntimeHistoryFrame
	if err != nil || json.Unmarshal(payload, &frame) != nil || frame.SourceKeySHA256 != key || frame.SourceRowSHA256 != digest ||
		frame.RetiredRunnerCredentialSHA256 == "" || bytes.Contains(payload, []byte(credential)) ||
		frame.Values[slices.Index(relation.columns, "session_token_hash")] != nil {
		t.Fatal("historical archive failed to retire the Runner credential while preserving its source binding")
	}
	if saved := frame.Values[slices.Index(relation.columns, "session_expires_at")]; saved != "2026-12-16T01:02:03.456789Z" {
		t.Fatalf("retired session clock changed: %v", saved)
	}
}

func TestScyllaMySQLRuntimeHistoricalArchiveKeepsExactRunnerEventClock(t *testing.T) {
	const format = ScyllaMySQLReverseNativeIssueFormat
	instant := time.Date(2026, 12, 16, 1, 2, 3, 456789123, time.UTC)
	row, err := NewScyllaMySQLRunnerHistoryRow("runner_task_events", map[string]any{"task_id": "runner-task", "seq": int64(19),
		"type": "output", "data": "archived output\x00tail", "ts": instant.Truncate(time.Microsecond), "ts_exact_utc": instant.Format(time.RFC3339Nano)})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := EncodeScyllaMySQLRuntimeHistory(format, row)
	var frame scyllaMySQLRuntimeHistoryFrame
	if err != nil || json.Unmarshal(payload, &frame) != nil || frame.Values[slices.Index(row.Columns, "ts")] != "2026-12-16T01:02:03.456789Z" ||
		frame.Values[slices.Index(row.Columns, "ts_exact_utc")] != "2026-12-16T01:02:03.456789123Z" ||
		frame.Values[slices.Index(row.Columns, "data")] != "archived output\x00tail" || frame.RetiredRunnerCredentialSHA256 != "" {
		t.Fatal("historical Runner event lost its ordinary MySQL or exact Runner representation")
	}
}
