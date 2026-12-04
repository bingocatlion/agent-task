// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"mantis.local/mantis/hub/storage"
)

// VerifyReturnTargetRows detects changes to a staged target independently of
// the source projection checksum and of SQLite's physical page layout.
func VerifyReturnTargetRows(ctx context.Context, db *sql.DB, stage storage.ReturnStage) error {
	scripts, err := LoadMigrations()
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	status, err := inspectMigrations(ctx, tx, scripts)
	if err != nil {
		return err
	}
	if status.Version < cutoverReturnAuthorityVersion || status.Version != status.TargetVersion {
		return errors.New("restage this PostgreSQL return before sealing the source")
	}
	authority, err := readStagedReturnAuthority(ctx, tx, stage)
	if err != nil {
		return err
	}
	if err := verifyReturnTargetRows(ctx, tx, stage, authority); err != nil {
		return err
	}
	return tx.Commit()
}

func verifyReturnTargetRows(ctx context.Context, tx *sql.Tx, stage storage.ReturnStage, authority storage.ReturnAuthority) error {
	actual, err := returnTargetChecksum(ctx, tx, stage, authority)
	if err != nil {
		return err
	}
	if actual != stage.TargetSHA256 {
		return errors.New("SQLite return target rows do not match the staged checksum")
	}
	return nil
}

func returnTargetChecksum(ctx context.Context, tx *sql.Tx, stage storage.ReturnStage, authority storage.ReturnAuthority) (string, error) {
	hash := sha256.New()
	encoder := json.NewEncoder(hash)
	stage.TargetSHA256 = ""
	if err := errors.Join(encoder.Encode(stage), encoder.Encode(authority)); err != nil {
		return "", err
	}
	objects, err := schemaObjects(ctx, tx)
	if err != nil {
		return "", err
	}
	for _, object := range objects {
		if object.kind != "table" || object.name == "storage_return_stage" {
			continue
		}
		if err := hashReturnTable(ctx, tx, object.name, encoder); err != nil {
			return "", fmt.Errorf("checksum SQLite return relation %s: %w", object.name, err)
		}
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func hashReturnTable(ctx context.Context, tx *sql.Tx, table string, encoder *json.Encoder) error {
	if err := encoder.Encode(table); err != nil {
		return err
	}
	order, err := returnTableOrder(ctx, tx, table)
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, "SELECT * FROM "+quoteCutoverName(table)+" ORDER BY "+order)
	if err != nil {
		return err
	}
	defer rows.Close()
	columns, err := rows.Columns()
	if err != nil {
		return err
	}
	values, addresses := make([]any, len(columns)), make([]any, len(columns))
	for i := range values {
		addresses[i] = &values[i]
	}
	for rows.Next() {
		if err := rows.Scan(addresses...); err != nil {
			return err
		}
		if err := encoder.Encode(values); err != nil {
			return err
		}
	}
	return rows.Err()
}

func returnTableOrder(ctx context.Context, tx *sql.Tx, table string) (string, error) {
	rows, err := tx.QueryContext(ctx, `SELECT name,pk FROM pragma_table_info(?) ORDER BY pk,cid`, table)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	var primary, columns []string
	for rows.Next() {
		var column string
		var pk int
		if err := rows.Scan(&column, &pk); err != nil {
			return "", err
		}
		column = quoteCutoverName(column)
		columns = append(columns, column)
		if pk > 0 {
			primary = append(primary, column)
		}
	}
	if len(primary) > 0 {
		columns = primary
	}
	return strings.Join(columns, ","), rows.Err()
}
