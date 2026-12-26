// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"net"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestMySQLRetainedRunEvidenceLive(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_REVERSE_MYSQL_CODEC_DSN")
	if dsn == "" {
		t.Skip("requires a disposable loopback MySQL codec fixture")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid disposable MySQL codec fixture DSN")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || cfg.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(cfg.DBName, "mantis_test_reverse_codec_") {
		t.Fatal("retained run evidence requires the loopback MySQL codec fixture")
	}
	ctx := t.Context()
	db, err := ConnectMySQL(ctx, dsn, false)
	if err != nil {
		t.Fatal("open disposable MySQL codec fixture")
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal("reserve disposable MySQL connection")
	}
	defer conn.Close()

	// Temporary tables shadow any tables made by the other codec tests and
	// close with this connection. Only the columns read by this audit are needed.
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := conn.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, ddl := range []string{
		"CREATE TEMPORARY TABLE run_nodes (run_id VARCHAR(64), node_id VARCHAR(64), payload JSON, PRIMARY KEY (run_id,node_id))",
		"CREATE TEMPORARY TABLE run_events (run_id VARCHAR(64), seq BIGINT, event_id VARCHAR(64), type VARCHAR(64), node_id VARCHAR(64), payload JSON, PRIMARY KEY (run_id,seq))",
		"CREATE TEMPORARY TABLE run_telemetry (run_id VARCHAR(64), seq BIGINT, payload JSON, PRIMARY KEY (run_id,seq))",
		"CREATE TEMPORARY TABLE run_artifacts (id VARCHAR(64) PRIMARY KEY, run_id VARCHAR(64), node_id VARCHAR(64), attempt INT, blob_id VARCHAR(64), size_bytes BIGINT, sha256 VARCHAR(64), content MEDIUMTEXT)",
		"CREATE TEMPORARY TABLE run_artifact_blobs (run_id VARCHAR(64), id VARCHAR(64), size BIGINT, digest VARCHAR(64), PRIMARY KEY (run_id,id))",
		"CREATE TEMPORARY TABLE run_artifact_blob_chunks (run_id VARCHAR(64), blob_id VARCHAR(64), sequence BIGINT, data MEDIUMBLOB, PRIMARY KEY (run_id,blob_id,sequence))",
	} {
		exec(ddl + " ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")
	}
	const runID = "original-run"
	exec("INSERT INTO run_nodes VALUES (?,?,?), (?,?,?), (?,?,?)",
		runID, "approval", `{"nodeId":"approval","approval":{"userId":17,"attempt":2,"reworkCount":1}}`,
		runID, "without-approval", `{"nodeId":"without-approval","approval":null}`,
		"other-run", "approval", `{"nodeId":"approval","approval":{"userId":37,"attempt":1,"reworkCount":0}}`)
	exec("INSERT INTO run_events VALUES (?,?,?,?,?,?), (?,?,?,?,?,?), (?,?,?,?,?,?)",
		runID, 1, "legacy-approval", "gate.approved", "approval", `{}`,
		runID, 8, "packed-rejection", "gate.rejected", "review",
		`{"id":"packed-rejection","runId":"original-run","nodeId":"review","type":"gate.rejected"}`,
		"other-run", 3, "foreign-approval", "gate.approved", "approval", `{}`)
	exec("INSERT INTO run_telemetry VALUES (?,?,?), (?,?,?)",
		runID, 2, `{"id":"verified-decision","runId":"original-run","nodeId":"approval","name":"node.passed","sequence":2,"category":"verification","phase":"finish"}`,
		runID, 4, `{"id":"progress","runId":"original-run","nodeId":"approval","name":"node.passed","category":"verification","phase":"start"}`)
	inline := "原始审批说明"
	blob := []byte{0, 1, 0xff}
	inlineDigest := fmt.Sprintf("%x", sha256.Sum256([]byte(inline)))
	blobDigest := fmt.Sprintf("%x", sha256.Sum256(blob))
	exec("INSERT INTO run_artifacts VALUES (?,?,?,2,NULL,NULL,NULL,?), (?,?,?,2,?,?,?,NULL)",
		"inline-artifact", runID, "approval", inline,
		"runner-artifact", runID, "approval", "blob", len(blob), blobDigest)
	exec("INSERT INTO run_artifact_blobs VALUES (?,?,?,?)", runID, "blob", len(blob), blobDigest)
	exec("INSERT INTO run_artifact_blob_chunks VALUES (?,?,0,?)", runID, "blob", blob)

	dispatches := []MySQLDispatchAuditKey{
		{Key: "original-dispatch", RunID: runID, Run: &MySQLDispatchAuditRun{Status: "succeeded"}},
		{Key: "retired-dispatch", RunID: "retired-run"},
	}
	want := []MySQLMigrationRunEvidence{{
		Key: "original-dispatch", RunID: runID,
		Approvals: []MySQLMigrationApproval{{NodeID: "approval", UserID: 17, Attempt: 2, ReworkCount: 1}},
		Decisions: []MySQLMigrationDecision{
			{Source: "run_events", ID: "legacy-approval", Type: "gate.approved", NodeID: "approval", Sequence: 1},
			{Source: "run_events", ID: "packed-rejection", Type: "gate.rejected", NodeID: "review", Sequence: 8},
			{Source: "run_telemetry", ID: "verified-decision", Type: "node.passed", NodeID: "approval", Sequence: 2},
		},
		Artifacts: []MySQLMigrationArtifact{
			{ID: "inline-artifact", NodeID: "approval", Attempt: 2, Source: "run_artifacts.content", SizeBytes: int64(len(inline)), SHA256: inlineDigest},
			{ID: "runner-artifact", NodeID: "approval", Attempt: 2, BlobID: "blob", Source: "run_artifact_blob_chunks.data", SizeBytes: int64(len(blob)), SHA256: blobDigest},
		},
	}}
	t.Run("retains-scoped-originals", func(t *testing.T) {
		tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		got, err := readMySQLMigrationRunEvidence(ctx, tx, dispatches)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("retained run changed: %+v, err=%v", got, err)
		}
	})
	for _, tc := range []struct {
		name, change, wantError string
	}{
		{"wrong-approval-node", "UPDATE run_nodes SET payload=JSON_SET(payload,'$.nodeId','other') WHERE run_id='original-run' AND node_id='approval'", "invalid or out-of-scope structured approval receipt"},
		{"negative-approver", "UPDATE run_nodes SET payload=JSON_SET(payload,'$.approval.userId',-1) WHERE run_id='original-run' AND node_id='approval'", "invalid or out-of-scope structured approval receipt"},
		{"event-from-another-run", "UPDATE run_events SET payload=JSON_SET(payload,'$.runId','other-run') WHERE seq=8", "invalid or out-of-scope retained decision identity"},
		{"event-id-disagreement", "UPDATE run_events SET payload=JSON_SET(payload,'$.id','different') WHERE seq=8", "physical and packed decision event identities conflict"},
		{"blank-legacy-id", "UPDATE run_events SET event_id='' WHERE seq=1", "invalid retained decision event ID or type"},
		{"telemetry-missing-run", "UPDATE run_telemetry SET payload=JSON_REMOVE(payload,'$.runId') WHERE seq=2", "decision telemetry has missing or conflicting identity"},
		{"telemetry-sequence-disagreement", "UPDATE run_telemetry SET payload=JSON_SET(payload,'$.sequence',3) WHERE seq=2", "decision telemetry has missing or conflicting identity"},
		{"incorrect-inline-size", "UPDATE run_artifacts SET size_bytes=1 WHERE id='inline-artifact'", "stored metadata conflicts with its content"},
		{"missing-blob-manifest", "DELETE FROM run_artifact_blobs WHERE id='blob'", "referenced MySQL artifact blob manifest is missing"},
		{"noncontiguous-chunk", "UPDATE run_artifact_blob_chunks SET sequence=1 WHERE blob_id='blob'", "MySQL artifact blob has inconsistent chunk scope, sequence, or size"},
		{"corrupt-blob-content", "UPDATE run_artifact_blob_chunks SET data=UNHEX('000100') WHERE blob_id='blob'", "MySQL artifact blob content does not match its manifest size and digest"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tx, err := conn.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if result, err := tx.ExecContext(ctx, tc.change); err != nil {
				t.Fatal(err)
			} else if changed, err := result.RowsAffected(); err != nil || changed != 1 {
				t.Fatalf("fixture expected one modified row, got %d: %v", changed, err)
			}
			if got, err := readMySQLMigrationRunEvidence(ctx, tx, dispatches); got != nil || err == nil || !strings.Contains(err.Error(), tc.wantError) {
				t.Fatalf("wanted %q with no evidence, got %+v, err=%v", tc.wantError, got, err)
			}
		})
	}
}
