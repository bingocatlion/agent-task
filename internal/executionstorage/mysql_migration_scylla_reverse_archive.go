// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
)

// ScyllaMySQLReverseMaxNativeRows bounds the authenticated project archive.
const ScyllaMySQLReverseMaxNativeRows = 100000
const scyllaMySQLReverseMaxNativeBytes = 384 << 20

// ScyllaMySQLNativeRow is the required offline evidence, including exact CQL
// v4 cells, null markers and source-local Runner or control receipts. It can
// contain sensitive data and does not authorize runtime recovery.
type ScyllaMySQLNativeRow struct {
	Table   string
	Columns []string
	Cells   [][]byte
}

func HashScyllaMySQLNativeRows(rows []ScyllaMySQLNativeRow) (string, error) {
	if len(rows) == 0 || len(rows) > ScyllaMySQLReverseMaxNativeRows {
		return "", errors.New("ScyllaDB reverse evidence must include the complete bounded native archive")
	}
	digest := newScyllaMySQLArchiveDigest()
	var total int
	for i, row := range rows {
		raw, err := packScyllaMySQLNativeRow(row)
		if err != nil {
			return "", err
		}
		if len(raw) > scyllaMySQLReverseMaxNativeBytes-total {
			return "", errors.New("ScyllaDB reverse evidence exceeds its archive byte limit")
		}
		total += len(raw)
		writeScyllaMySQLArchiveRow(digest, i, raw)
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func newScyllaMySQLArchiveDigest() hash.Hash {
	digest := sha256.New()
	digest.Write([]byte("scylladb-mysql-reverse-native-archive-v1\x00"))
	return digest
}

func writeScyllaMySQLArchiveRow(digest hash.Hash, position int, raw []byte) {
	// Position is fixed-width, followed by the SHA-256 of the exact row bytes.
	var positionBytes [8]byte
	binary.BigEndian.PutUint64(positionBytes[:], uint64(position))
	digest.Write(positionBytes[:])
	cell := sha256.Sum256(raw)
	digest.Write(cell[:])
}

func packScyllaMySQLNativeRow(row ScyllaMySQLNativeRow) ([]byte, error) {
	if row.Table == "" || len(row.Columns) == 0 || len(row.Columns) != len(row.Cells) {
		return nil, errors.New("invalid native ScyllaDB reverse evidence row")
	}
	return json.Marshal(row)
}

func insertScyllaMySQLArchive(ctx context.Context, tx *sql.Tx, rows []ScyllaMySQLNativeRow) error {
	for i, row := range rows {
		raw, err := packScyllaMySQLNativeRow(row)
		if err != nil {
			return err
		}
		result, err := tx.ExecContext(ctx, "INSERT INTO "+scyllaMySQLReverseNativeTable+" (`position`,payload) VALUES (?,?)", i, raw)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n != 1 {
			return errors.New("ScyllaDB reverse archive insertion did not write exactly one row")
		}
	}
	return nil
}

func digestScyllaMySQLArchive(ctx context.Context, tx *sql.Tx) (string, int, error) {
	return visitScyllaMySQLArchive(ctx, tx, nil)
}

func visitScyllaMySQLArchive(ctx context.Context, tx *sql.Tx, visit func(ScyllaMySQLNativeRow) error) (string, int, error) {
	rows, err := tx.QueryContext(ctx, "SELECT `position`, payload FROM "+scyllaMySQLReverseNativeTable+" ORDER BY `position`")
	if err != nil {
		return "", 0, err
	}
	defer rows.Close()
	digest := newScyllaMySQLArchiveDigest()
	var count, total int
	for rows.Next() {
		var pos int
		var body []byte
		if err := rows.Scan(&pos, &body); err != nil {
			return "", 0, err
		}
		if pos != count || count == ScyllaMySQLReverseMaxNativeRows || len(body) > scyllaMySQLReverseMaxNativeBytes-total || !json.Valid(body) {
			return "", 0, fmt.Errorf("ScyllaDB reverse MySQL candidate archive is invalid at position %d", count)
		}
		if visit != nil {
			var row ScyllaMySQLNativeRow
			if err := json.Unmarshal(body, &row); err != nil || row.Table == "" || len(row.Columns) == 0 || len(row.Columns) != len(row.Cells) {
				return "", 0, fmt.Errorf("ScyllaDB reverse MySQL candidate archive row has invalid native coordinates at position %d", count)
			}
			if err := visit(row); err != nil {
				return "", 0, err
			}
		}
		total += len(body)
		writeScyllaMySQLArchiveRow(digest, count, body)
		count++
	}
	if err := rows.Err(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(digest.Sum(nil)), count, nil
}
