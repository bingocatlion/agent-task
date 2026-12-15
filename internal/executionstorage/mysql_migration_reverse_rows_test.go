// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

func TestMySQLReverseManifestJSONReadback(t *testing.T) {
	documents := []struct {
		body []byte
		want string
	}{
		{nil, `[]`},
		{[]byte("null"), `[null]`},
		{[]byte(`{"large":18446744073709551615,"scientific":9.5367431640625e-7,"exact":1.25E+2}`), `[{"exact":125,"large":18446744073709551615,"scientific":0.00000095367431640625}]`},
		{[]byte(`{"small":-2.5e-3}`), `[{"small":-0.0025}]`},
	}
	for _, doc := range documents {
		value, err := decodeMySQLReverseCell("j", &doc.body)
		if err != nil {
			t.Fatal(err)
		}
		if err := normalizeReversePortableJSON("fixture.payload", &value); err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(value)
		if err != nil || string(raw) != doc.want {
			t.Fatalf("readback of %s = %s, %v; want %s", doc.body, raw, err, doc.want)
		}
	}
}

func TestMySQLReverseManifestRowsLive(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_REVERSE_MYSQL_CODEC_DSN")
	if dsn == "" {
		t.Skip("requires a disposable loopback MySQL 8.4 codec database")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid disposable MySQL codec fixture DSN")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || host != "127.0.0.1" || cfg.Net != "tcp" || !strings.HasPrefix(cfg.DBName, "mantis_test_reverse_codec_") {
		t.Fatal("MySQL reverse codec test requires a loopback mantis_test_reverse_codec_* database")
	}
	ctx := t.Context()
	database, err := ConnectMySQL(ctx, dsn, false)
	if err != nil {
		t.Fatal("open disposable MySQL codec fixture")
	}
	defer database.Close()
	var count int
	var isolated bool
	err = database.QueryRowContext(ctx, `SELECT
		(SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE()),
		DATABASE() = ? AND VERSION() LIKE '8.4.%' AND NOT @@GLOBAL.read_only
		AND NOT @@GLOBAL.super_read_only`, cfg.DBName).Scan(&count, &isolated)
	if err != nil || !isolated || count != 0 {
		t.Fatalf("requires a fresh writable MySQL 8.4 codec fixture: %v", err)
	}
	relations := mysqlReverseRelations()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := database.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	for _, relation := range relations {
		var columns, key []string
		for i, name := range relation.columns {
			datatype := map[string]string{
				"s": "VARCHAR(128)", "i": "BIGINT", "b": "BOOLEAN", "d": "DATETIME(6)", "j": "JSON", "x": "MEDIUMBLOB",
			}[relation.kinds[i]]
			if relation.name == "run_dispatch_keys" && name == "created_at" {
				datatype = "DATETIME(3)"
			}
			columns = append(columns, quoteMySQLReverseName(name)+" "+datatype)
		}
		for _, name := range relation.key {
			key = append(key, quoteMySQLReverseName(name))
		}
		columns = append(columns, "PRIMARY KEY ("+strings.Join(key, ", ")+")")
		exec("CREATE TABLE " + quoteMySQLReverseName(relation.name) + " (" + strings.Join(columns, ", ") +
			") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci")
	}
	start := func() *sql.Tx {
		t.Helper()
		tx, err := database.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback() })
		return tx
	}
	tx := start()
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err == nil || !strings.Contains(err.Error(), "run_dispatch_keys.created_at") {
		t.Fatalf("millisecond date passed candidate schema validation: %v", err)
	}
	_ = tx.Rollback()
	exec(`ALTER TABLE run_dispatch_keys MODIFY COLUMN created_at DATETIME(6)`)
	tx = start()
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		t.Fatal(err)
	}

	chunk := []byte{0x00, 0xff, 0x88, 0x00, 0x29}
	instant := time.Date(2026, 12, 15, 18, 7, 8, 123456000, time.FixedZone("fixture", 8*60*60))
	insert := func(table string, cells map[string]any) {
		t.Helper()
		row := mysqlReverseFixtureRow(t, relations, table, cells)
		if err := insertMySQLReverseRow(ctx, tx, relations, row); err != nil {
			t.Fatal(err)
		}
	}
	insert("users", map[string]any{"id": int64(9007199254740993), "login_name": "𠮷", "created_at": instant})
	// Bytewise PostgreSQL order is Z before é, unlike the candidate's default collation.
	insert("runs", map[string]any{"id": "é", "input": "tail ", "quota_exempt": true, "usage_json": json.RawMessage("null")})
	insert("runs", map[string]any{"id": "Z", "quota_exempt": false})
	insert("run_logs", map[string]any{"run_id": "Z", "seq": int64(7), "payload": json.RawMessage(`{"fraction":0.00000095367431640625,"integer":18446744073709551615}`)})
	insert("run_dispatch_keys", map[string]any{"project_id": "codec", "dispatch_key": "original_key", "run_id": "Z", "fingerprint": strings.Repeat("f", 64), "created_at": instant})
	insert("run_artifact_blob_chunks", map[string]any{"run_id": "Z", "blob_id": "blob", "sequence": int64(0), "data": chunk})

	plan := PostgresMySQLReversePlan{ProjectID: "codec", BatchID: "test", DigestFormat: postgresReverseMigrationFormat, OriginalSourceSHA256: strings.Repeat("a", 64), ForwardStagedTargetSHA256: strings.Repeat("b", 64)}
	sum := sha256.Sum256(chunk)
	utc := "2026-12-15T10:07:08.123456Z"
	expected := map[string][]map[string]any{
		"users": {{"id": int64(9007199254740993), "login_name": "𠮷", "created_at": utc}},
		"runs": {
			{"id": "Z", "quota_exempt": false},
			{"id": "é", "input": "tail ", "quota_exempt": true, "usage_json": []any{nil}},
		},
		"run_logs": {{"run_id": "Z", "seq": int64(7), "payload": []any{map[string]any{
			"fraction": json.Number("0.00000095367431640625"), "integer": json.Number("18446744073709551615"),
		}}}},
		"run_dispatch_keys":        {{"project_id": "codec", "dispatch_key": "original_key", "run_id": "Z", "fingerprint": strings.Repeat("f", 64), "created_at": utc}},
		"run_artifact_blob_chunks": {{"run_id": "Z", "blob_id": "blob", "sequence": int64(0), "data": []any{len(chunk), hex.EncodeToString(sum[:])}}},
	}
	expectedDigest, expectedCounts := expectedMySQLReverseManifest(t, relations, plan, expected)
	assertDigest := func(tx *sql.Tx, matches bool) {
		t.Helper()
		digest, counts, err := digestMySQLReverseRows(ctx, tx, relations, plan)
		if err != nil || (digest == expectedDigest) != matches || !maps.Equal(counts, expectedCounts) {
			t.Fatalf("MySQL readback did not preserve the expected digest and counts: matched=%v counts=%v error=%v", digest == expectedDigest, counts, err)
		}
	}
	assertDigest(tx, true)
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	// MySQL treats these different Run IDs as equal on the target index.
	tx = start()
	insert("runs", map[string]any{"id": "rollback"})
	conflict := mysqlReverseFixtureRow(t, relations, "runs", map[string]any{"id": "z"})
	if err := insertMySQLReverseRow(ctx, tx, relations, conflict); err == nil {
		t.Fatal("collating Run identity collision was accepted")
	}
	_ = tx.Rollback()
	tx = start()
	assertDigest(tx, true)
	_ = tx.Rollback()

	// Each change keeps counts fixed and invalidates the source digest.
	for _, query := range []string{
		"UPDATE run_artifact_blob_chunks SET data = 0x00ff880028",
		"UPDATE runs SET usage_json = CAST('null' AS JSON) WHERE BINARY id = BINARY 'Z'",
		"UPDATE run_dispatch_keys SET created_at = created_at + INTERVAL 1 MICROSECOND",
	} {
		tx = start()
		if _, err := tx.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
		assertDigest(tx, false)
		_ = tx.Rollback()
	}
}

func mysqlReverseFixtureRow(t *testing.T, relations []mysqlReverseRelation, table string, cells map[string]any) PostgresMySQLReverseStageRow {
	t.Helper()
	index := slices.IndexFunc(relations, func(relation mysqlReverseRelation) bool { return table == relation.name })
	if index < 0 {
		t.Fatalf("unknown fixture relation %s", table)
	}
	columns := relations[index].columns
	values := make([]any, len(columns))
	for column, value := range cells {
		pos := slices.Index(columns, column)
		if pos < 0 {
			t.Fatalf("unknown fixture column %s.%s", table, column)
		}
		values[pos] = value
	}
	return PostgresMySQLReverseStageRow{Table: table, Columns: columns, Values: values}
}

func expectedMySQLReverseManifest(t *testing.T, relations []mysqlReverseRelation, plan PostgresMySQLReversePlan,
	tables map[string][]map[string]any,
) (string, map[string]int) {
	t.Helper()
	digest := sha256.New()
	encoder := json.NewEncoder(digest)
	encode := func(value any) {
		t.Helper()
		if err := encoder.Encode(value); err != nil {
			t.Fatal(err)
		}
	}
	encode([]any{"sha256/sql-settled-history-manifest-v1", plan.ProjectID, plan.BatchID, plan.OriginalSourceSHA256, plan.ForwardStagedTargetSHA256})
	counts := make(map[string]int, len(relations))
	for _, relation := range relations {
		encode([]any{relation.name, relation.fields})
		counts[relation.name] = len(tables[relation.name])
		for _, cells := range tables[relation.name] {
			for i, name := range relation.columns {
				if _, present := cells[name]; !present && relation.kinds[i] == "j" {
					cells[name] = []any{}
				}
			}
			encode(mysqlReverseFixtureRow(t, relations, relation.name, cells).Values)
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), counts
}
