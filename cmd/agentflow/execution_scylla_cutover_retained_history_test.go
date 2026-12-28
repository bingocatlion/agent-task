// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/go-sql-driver/mysql"
)

const scyllaPreservePredecessorFixtureEnv = "MANTIS_EXECUTION_TEST_SCYLLA_PRESERVE_PREDECESSOR"

func testScyllaCutoverRetainedHistoryCommands(t *testing.T, target reverseCandidateFixture, predecessorDSN, historicalRunID string,
	command func(string, string, string) *exec.Cmd, stageSHA, appliedSHA string, run func(string, string) []byte, retained map[string]int,
) map[string]int {
	t.Helper()
	rejectHistory := func() {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, target.admin)
		raw, err := command(verifyScyllaCutoverRetainedHistory, stageSHA, appliedSHA).CombinedOutput()
		if err == nil || !bytes.Contains(raw, []byte("does not match the retained predecessor")) || json.Valid(raw) {
			t.Fatal("combined MySQL history verification accepted a changed predecessor")
		}
	}
	if retained == nil {
		rejectHistory()
		t.Log("RECOMMISSION_CUTOVER_EXECUTION_HISTORY_GUARD verified rejection of the missing predecessor")
		retained = restoreScyllaPredecessorFixture(t, target, predecessorDSN, historicalRunID)
	}
	receipt := run(verifyScyllaCutoverRetainedHistory, appliedSHA)
	var proof executionstorage.ScyllaMySQLRetainedExecutionHistoryReceipt
	if err := json.Unmarshal(receipt, &proof); err != nil || proof.Kind != "scylladb-mysql-retained-execution-history" ||
		proof.MaterializationSHA256 != appliedSHA || len(proof.PredecessorAuditSHA256) != 64 ||
		len(proof.PredecessorRowsSHA256) != 64 || len(proof.TargetRowsSHA256) != 64 ||
		!sameScyllaFixtureRowCounts(proof.PredecessorRows, retained) || proof.TargetRows["runs"] <= retained["runs"] ||
		proof.TargetRows["runner_tasks"] <= retained["runner_tasks"] || proof.TargetRows["issue_dispatch_attempts"] != retained["issue_dispatch_attempts"] {
		t.Fatal("combined MySQL history receipt omitted predecessor or materialized rows")
	}
	mysqlExecFixture(t, target.admin, "UPDATE runs SET revision=revision+1 WHERE id=?", myScyllaFixtureRun)
	rejectHistory()
	mysqlExecFixture(t, target.admin, "UPDATE runs SET revision=revision-1 WHERE id=?", myScyllaFixtureRun)
	if replay := run(verifyScyllaCutoverRetainedHistory, appliedSHA); !bytes.Equal(replay, receipt) {
		t.Fatal("combined MySQL history receipt changed after restoring the original Run")
	}
	t.Log("RECOMMISSION_CUTOVER_EXECUTION_RETAINED_HISTORY verified frozen MySQL predecessor, merged rows, drift refusal and exact replay")
	return retained
}

func sameScyllaFixtureRowCounts(a, b map[string]int) bool {
	for table, count := range a {
		if b[table] != count {
			return false
		}
	}
	for table, count := range b {
		if a[table] != count {
			return false
		}
	}
	return true
}

// The fixture copies execution data from the actual frozen predecessor, using
// a separate connection from the subprocess that independently verifies it.
func restoreScyllaPredecessorFixture(t *testing.T, target reverseCandidateFixture, predecessorDSN, historicalRunID string) map[string]int {
	t.Helper()
	ctx := t.Context()
	sourceDB := openReverseCandidateFixture(t, predecessorDSN)
	defer sourceDB.Close()
	var uuid string
	if err := sourceDB.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&uuid); err != nil || uuid == "" || uuid == target.binding.ServerUUID {
		t.Fatal("could not identify a distinct MySQL predecessor for the fixture restore")
	}
	source, err := sourceDB.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		t.Fatal("could not begin a read-only MySQL predecessor fixture snapshot")
	}
	defer source.Rollback()
	destination, err := target.admin.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("could not begin the MySQL fixture restore transaction")
	}
	defer destination.Rollback()

	counts := make(map[string]int)
	for _, table := range []string{"runs", "run_dispatch_keys", "run_nodes", "run_events", "run_logs", "run_telemetry",
		"run_artifacts", "run_artifact_blobs", "run_artifact_blob_chunks", "issue_dispatch_attempts", "runner_tasks", "runner_task_events"} {
		name := quoteReverseCandidateFixtureName(table)
		// The destination derives stored observation index columns from the
		// exact copied payload. MySQL rejects explicit generated-column values.
		writable := scyllaPredecessorFixtureColumns(t, source, table)
		rows, err := source.QueryContext(ctx, "SELECT "+strings.Join(writable, ",")+" FROM "+name)
		if err != nil {
			t.Fatalf("could not read predecessor fixture relation %s: %T", table, err)
		}
		columns, err := rows.Columns()
		if err != nil || len(columns) == 0 {
			rows.Close()
			t.Fatalf("could not read predecessor fixture columns for %s", table)
		}
		idColumn := slices.Index(columns, "id")
		columnTypes, err := rows.ColumnTypes()
		if err != nil {
			rows.Close()
			t.Fatalf("could not read predecessor fixture column types for %s", table)
		}
		values, bindings := make([]any, len(columns)), make([]any, len(columns))
		parameters := make([]string, len(columns))
		for i, column := range columns {
			columns[i] = quoteReverseCandidateFixtureName(column)
			bindings[i] = &values[i]
			parameters[i] = "?"
			if columnTypes[i].DatabaseTypeName() == "JSON" {
				parameters[i] = "CAST(? AS JSON)"
			}
		}
		insert := "INSERT INTO " + name + " (" + strings.Join(columns, ",") + ") VALUES (" + strings.Join(parameters, ",") + ")"
		for rows.Next() {
			if err := rows.Scan(bindings...); err != nil {
				rows.Close()
				t.Fatalf("could not decode predecessor fixture relation %s: %T", table, err)
			}
			for i, value := range values {
				switch cell := value.(type) {
				case []byte:
					if columnTypes[i].DatabaseTypeName() == "JSON" {
						values[i] = string(cell)
					}
				case time.Time:
					values[i] = cell.Format("2006-01-02 15:04:05.000000")
				}
			}
			if _, err := destination.ExecContext(ctx, insert, values...); err != nil {
				rows.Close()
				var serverError *mysql.MySQLError
				if errors.As(err, &serverError) {
					if table == "runs" && serverError.Number == 1062 && idColumn >= 0 {
						kind := classifyScyllaPredecessorRunCollision(t, destination, values[idColumn], historicalRunID)
						t.Fatalf("could not restore predecessor fixture relation runs (MySQL error 1062, %s)", kind)
					}
					t.Fatalf("could not restore predecessor fixture relation %s (MySQL error %d)", table, serverError.Number)
				}
				t.Fatalf("could not restore predecessor fixture relation %s: %T", table, err)
			}
			counts[table]++
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			t.Fatalf("predecessor fixture snapshot ended early for %s: %T", table, err)
		}
		rows.Close()
	}
	if counts["runs"] == 0 || counts["issue_dispatch_attempts"] == 0 {
		t.Fatal("frozen predecessor fixture lacks original Runs or Issue dispatches")
	}
	if err := source.Commit(); err != nil {
		t.Fatal("could not finish the read-only predecessor snapshot")
	}
	if err := destination.Commit(); err != nil {
		t.Fatal("could not commit restored predecessor fixture rows")
	}
	return counts
}

func scyllaPredecessorFixtureColumns(t *testing.T, source *sql.Tx, table string) []string {
	t.Helper()
	rows, err := source.QueryContext(t.Context(), `SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND GENERATION_EXPRESSION='' ORDER BY ORDINAL_POSITION`, table)
	if err != nil {
		t.Fatalf("could not read writable predecessor columns for %s: %T", table, err)
	}
	defer rows.Close()
	var columns []string
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			t.Fatalf("could not decode writable predecessor columns for %s: %T", table, err)
		}
		columns = append(columns, quoteReverseCandidateFixtureName(column))
	}
	if err := rows.Err(); err != nil || len(columns) == 0 {
		t.Fatalf("missing writable predecessor columns for %s: %T", table, err)
	}
	return columns
}

func classifyScyllaPredecessorRunCollision(t *testing.T, destination *sql.Tx, id any, historicalRunID string) string {
	t.Helper()
	var existing, source string
	if err := destination.QueryRowContext(t.Context(), "SELECT id, CAST(? AS CHAR) FROM runs WHERE id=?", id, id).Scan(&existing, &source); err != nil {
		return "run key lookup unavailable"
	}
	switch {
	case existing != source:
		return "run identity differs under target collation"
	case source == historicalRunID:
		return "workload before v29 already materialized"
	case source == myScyllaFixtureRun:
		return "original SQL Run already materialized"
	case strings.HasPrefix(source, "run-sc-"):
		return "another ScyllaDB Run already materialized"
	default:
		return "another SQL Run already materialized"
	}
}
