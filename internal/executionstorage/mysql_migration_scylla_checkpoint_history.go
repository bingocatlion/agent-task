// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"agentflow/migrations"
)

const (
	scyllaNativeCheckpointTable = "mantis_execution_workspace_checkpoint_chunks"
	scyllaCheckpointLedger      = "execution_scylladb_checkpoint_schema"
	ScyllaCheckpointHistory     = "execution_scylladb_checkpoint_history"
	ScyllaCheckpointChunks      = "execution_scylladb_checkpoint_chunks"
	ScyllaCheckpointCurrent     = "execution_scylladb_checkpoint_current"
	scyllaCheckpointVersion     = 60
)

var scyllaCheckpointManifest = []reverseManifestRelation{
	{ScyllaCheckpointHistory, "run_id:s node_attempt:i project_id:s responsible_user_id:i runner_id:s runner_owner_id:i task_id:s runner_attempt:i task_version:i task_operation:s worker_generation:i workspace_identity:s checkpoint_id:s generation:i saved_ms:i decision_user_id:i decided_ms:i disposition:s archive_bytes:i archive_chunks:i sha256:s", "run_id, node_attempt", ""},
	{ScyllaCheckpointChunks, "checkpoint_id:s chunk_index:i bucket:i sha256:s chunk_data:x", "checkpoint_id, chunk_index", ""},
	{ScyllaCheckpointCurrent, "run_id:s node_attempt:i checkpoint_id:s generation:i", "run_id", ""},
}

var scyllaCheckpointRelations = func() []mysqlReverseRelation {
	relations := mysqlReverseRelationsFor(scyllaCheckpointManifest)
	// SQL 060 requires a binary, no-pad collation. Scan the clustered key
	// directly so MySQL never has to filesort multi-megabyte archive rows.
	for i, r := range relations {
		if r.name == ScyllaCheckpointChunks {
			relations[i].selectRows = "SELECT checkpoint_id,chunk_index,bucket,sha256,chunk_data FROM " + ScyllaCheckpointChunks + " FORCE INDEX (PRIMARY) ORDER BY checkpoint_id,chunk_index"
		}
	}
	return relations
}()

func NewScyllaMySQLCheckpointRow(table string, cells map[string]any) (MySQLReverseStageRow, error) {
	return newMySQLReverseStageRow(scyllaCheckpointRelations, table, cells)
}

type scyllaCheckpointCatalog struct {
	Version             int    `json:"version"`
	ReleaseSHA256       string `json:"releaseSha256"`
	VerifiedStageSHA256 string `json:"verifiedStageSha256"`
}

func checkpointRelease(verified string) scyllaCheckpointCatalog {
	return scyllaCheckpointCatalog{scyllaCheckpointVersion, mysqlReverseHash(migrations.ExecutionMySQLScyllaCheckpointRelease), verified}
}

// Only the authenticated 053 archive can select the extra migration. The
// operator cannot request it for a different project or a v1 reconciliation.
func needsCheckpointHistory(ctx context.Context, tx *sql.Tx, stage ScyllaMySQLReverseCandidateReceipt) (bool, error) {
	needed := false
	digest, count, err := visitScyllaMySQLArchive(ctx, tx, func(row ScyllaMySQLNativeRow) error {
		if row.Table == scyllaNativeCheckpointTable {
			needed = true
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	if digest != stage.Source.NativeEvidenceSHA256 || count != stage.NativeRows {
		return false, errors.New("ScyllaDB checkpoint catalog requires the verified native archive")
	}
	return needed, nil
}

func checkCheckpointShape(ctx context.Context, tx *sql.Tx) error {
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaCheckpointLedger); err != nil {
		return err
	}
	if err := checkMySQLReverseRowCatalog(ctx, tx, scyllaCheckpointRelations); err != nil {
		return err
	}
	var unique bool
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*)=1 AND SUM(COLUMN_NAME='checkpoint_id' AND NON_UNIQUE=0 AND SUB_PART IS NULL AND IS_VISIBLE='YES')=1
 FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? AND INDEX_NAME='checkpoint_identity'`, ScyllaCheckpointHistory).Scan(&unique); err != nil {
		return err
	}
	if !unique {
		return errors.New("SQL 060 requires a unique immutable checkpoint identity")
	}
	types := map[string]string{"run_id": "varchar(64)", "project_id": "varchar(191)", "runner_id": "varchar(191)", "task_id": "varchar(191)", "task_operation": "varchar(36)", "workspace_identity": "varchar(64)", "checkpoint_id": "varchar(36)", "disposition": "varchar(16)", "sha256": "varchar(64)", "chunk_data": "mediumblob"}
	for _, r := range scyllaCheckpointRelations {
		rows, err := tx.QueryContext(ctx, `SELECT COLUMN_NAME,COLUMN_TYPE,COALESCE(COLLATION_NAME,''),IS_NULLABLE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=? ORDER BY ORDINAL_POSITION`, r.name)
		if err != nil {
			return err
		}
		i := 0
		for rows.Next() {
			var name, typ, collation, nullable string
			if err := rows.Scan(&name, &typ, &collation, &nullable); err != nil {
				return errors.Join(err, rows.Close())
			}
			expected := types[name]
			if expected == "" {
				expected = "bigint"
			}
			if i >= len(r.columns) || name != r.columns[i] || typ != expected || nullable != "NO" || r.kinds[i] == "s" && collation != "utf8mb4_0900_bin" {
				return errors.Join(errors.New("ScyllaDB checkpoint history differs from audited SQL 060"), rows.Close())
			}
			i++
		}
		if err := rows.Err(); err != nil {
			return errors.Join(err, rows.Close())
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if i != len(r.columns) {
			return errors.New("incomplete ScyllaDB checkpoint history catalog")
		}
	}
	return nil
}

func checkCheckpointCatalog(ctx context.Context, tx *sql.Tx, verified string, install bool) error {
	if err := checkCheckpointShape(ctx, tx); err != nil {
		return err
	}
	want := checkpointRelease(verified)
	var got scyllaCheckpointCatalog
	found, err := readStrictMongoMySQLReverseReceipt(ctx, tx, scyllaCheckpointLedger, &got)
	if err != nil {
		return err
	}
	if !found && install {
		raw, err := json.Marshal(want)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "INSERT INTO "+scyllaCheckpointLedger+" (slot,receipt) VALUES (1,CAST(? AS JSON))", string(raw)); err != nil {
			return err
		}
		return checkCheckpointCatalog(ctx, tx, verified, false)
	}
	if !found || got != want {
		return errors.New("ScyllaDB checkpoint history requires the exact SQL 060 release and verified stage")
	}
	return nil
}

// DDL autocommits. Replay first rechecks the sealed stage, then checks every
// installed column before publishing the insert-only catalog receipt.
func installCheckpointHistory(ctx context.Context, conn *sql.Conn, intent ScyllaMySQLReverseCandidateIntent, verified, account string) error {
	for _, stmt := range strings.Split(migrations.ExecutionMySQLScyllaCheckpointRelease, ";") {
		if strings.TrimSpace(stmt) == "" {
			continue
		}
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := checkMySQLReverseCandidateMaintenance(ctx, tx, intent.Candidate, account, true); err != nil {
		return err
	}
	if _, err := checkScyllaMySQLRunnerHistoryStage(ctx, tx, intent, verified); err != nil {
		return err
	}
	if err := checkCheckpointCatalog(ctx, tx, verified, true); err != nil {
		return err
	}
	return tx.Commit()
}

// A partially applied, empty catalog can be resumed by the maintenance
// account. Any installed receipt is immutable and specific to this stage.
func checkOptionalCheckpointRelease(ctx context.Context, tx *sql.Tx, stage ScyllaMySQLReverseCandidateReceipt, needed bool) error {
	var installed bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=?)`, scyllaCheckpointLedger).Scan(&installed); err != nil || !installed {
		return err
	}
	if !needed {
		return errors.New("unexpected checkpoint schema without a sealed checkpoint archive")
	}
	if err := checkMySQLReverseJournalTable(ctx, tx, scyllaCheckpointLedger); err != nil {
		return err
	}
	var got scyllaCheckpointCatalog
	found, err := readStrictMongoMySQLReverseReceipt(ctx, tx, scyllaCheckpointLedger, &got)
	if err != nil || !found {
		return err
	}
	digest, err := mysqlReverseReceiptSHA256(stage)
	if err != nil || got != checkpointRelease(digest) {
		return errors.New("ScyllaDB checkpoint history catalog differs from the authenticated stage")
	}
	return checkCheckpointShape(ctx, tx)
}

// Reassemble the logical byte stream independently of both the source and
// the manifest digest. Count both sides of the joins to catch orphan rows.
func verifyCheckpointReadback(ctx context.Context, tx *sql.Tx, counts map[string]int) error {
	mismatch := errors.New("ScyllaDB checkpoint readback differs from its exact attempts, pointer or archive bytes")
	rows, err := tx.QueryContext(ctx, `SELECT h.checkpoint_id,h.disposition,h.archive_bytes,h.archive_chunks,h.sha256,
  p.run_id IS NOT NULL,c.chunk_index,c.bucket,c.sha256,c.chunk_data
  FROM execution_scylladb_checkpoint_chunks c FORCE INDEX (PRIMARY)
  STRAIGHT_JOIN execution_scylladb_checkpoint_history h ON c.checkpoint_id=h.checkpoint_id
  LEFT JOIN execution_scylladb_checkpoint_current p ON p.run_id=h.run_id AND p.node_attempt=h.node_attempt
   AND p.checkpoint_id=h.checkpoint_id AND p.generation=h.generation
  ORDER BY c.checkpoint_id,c.chunk_index`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var id, want string
	var size, nchunks, attempts, current, total, index, received int
	digest := sha256.New()
	complete := func() bool {
		return index == nchunks && received == size && hex.EncodeToString(digest.Sum(nil)) == want
	}
	for rows.Next() {
		var key, disposition, whole, chunk string
		var length, n, seq, bucket int
		var pointed bool
		var data []byte
		if err := rows.Scan(&key, &disposition, &length, &n, &whole, &pointed, &seq, &bucket, &chunk, &data); err != nil {
			return err
		}
		if key != id {
			if id != "" && !complete() {
				return mismatch
			}
			if key == "" || length <= 0 || n <= 0 || disposition != "approved" && disposition != "rejected" || pointed != (disposition == "approved") {
				return mismatch
			}
			id, want, size, nchunks, index, received = key, whole, length, n, 0, 0
			attempts++
			if pointed {
				current++
			}
			digest.Reset()
		}
		sum := sha256.Sum256(data)
		if seq != index || bucket != index/8 || len(data) != min(1<<20, size-received) || len(data) == 0 || hex.EncodeToString(sum[:]) != chunk {
			return mismatch
		}
		digest.Write(data)
		index++
		total++
		received += len(data)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !complete() || attempts != counts[ScyllaCheckpointHistory] || current != counts[ScyllaCheckpointCurrent] || total != counts[ScyllaCheckpointChunks] {
		return mismatch
	}
	return nil
}
