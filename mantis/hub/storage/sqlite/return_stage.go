// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

const cutoverReturnStageVersion = 45
const cutoverReturnAuthorityVersion = 52

func readReturnStage(ctx context.Context, db cutoverReader) (*storage.ReturnStage, error) {
	var data []byte
	err := db.QueryRowContext(ctx, `SELECT receipt FROM storage_return_stage WHERE id=1`).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var stage storage.ReturnStage
	if err := json.Unmarshal(data, &stage); err != nil || !validReturnStage(stage) {
		return nil, errors.New("invalid SQLite return staging receipt")
	}
	return &stage, nil
}

func validReturnStage(stage storage.ReturnStage) bool {
	return stage.Phase == "return-staged" && cutoverIDPattern.MatchString(stage.TargetID) &&
		cutoverDigest.MatchString(stage.SourceSHA256) && stage.PostgresReturn.Phase == "frozen" && stage.PostgresReturn.Epoch >= 3 &&
		(stage.TargetSHA256 == "" || cutoverDigest.MatchString(stage.TargetSHA256))
}

// StageReturn replaces no existing authority. Data and all writer fences commit together.
func (s Schema) StageReturn(ctx context.Context, image storage.ReturnImage, targetKeyFile, graphDir string,
	encodePublication func(storage.RuntimePlanPublication) (string, error), encodeTaskDetail func(storage.RuntimeTask) ([]byte, error)) (storage.ReturnStage, error) {
	if image.Source.Phase != "frozen" || image.Source.Epoch < 3 || !cutoverIDPattern.MatchString(image.Source.CutoverID) {
		return storage.ReturnStage{}, errors.New("a frozen PostgreSQL return image is required")
	}
	if !cutoverDigest.MatchString(image.Authority.OwnerProof) || !cutoverDigest.MatchString(image.Authority.KeyLedgerSHA256) ||
		image.Authority.KeyLedgerRows < 0 {
		return storage.ReturnStage{}, errors.New("verified PostgreSQL Owner and key ledger are required for return staging")
	}
	scripts, err := LoadMigrations()
	if err != nil {
		return storage.ReturnStage{}, err
	}
	var random [16]byte
	if _, err := rand.Read(random[:]); err != nil {
		return storage.ReturnStage{}, err
	}
	out := storage.ReturnStage{Phase: "return-staged", TargetID: "sqlite-" + hex.EncodeToString(random[:]),
		PostgresReturn: image.Source, Copied: make(map[string]int64), Deferred: image.Deferred,
		Reconciled: map[string]int64{"runtime_owners": 1, "plan_content_keys": image.Authority.KeyLedgerRows}}
	_, err = s.transact(ctx, nil, func(tx *sql.Tx) (storage.MigrationStatus, error) {
		status, err := inspectMigrations(ctx, tx, scripts)
		if err != nil {
			return status, err
		}
		if status.Version < cutoverReturnAuthorityVersion || status.Version != status.TargetVersion {
			return status, errors.New("apply current SQLite migrations before staging a return image")
		}
		frozen, err := readCutover(ctx, tx)
		if err != nil {
			return status, err
		}
		var empty bool
		if err := tx.QueryRowContext(ctx, `SELECT NOT EXISTS(SELECT 1 FROM projects)`).Scan(&empty); err != nil {
			return status, err
		}
		if !empty || frozen.Phase != "writable" || frozen.Epoch != 1 {
			return status, errors.New("the SQLite return destination must be a new database")
		}
		writer := returnContentWriter{keyFile: targetKeyFile, encodePublication: encodePublication, encodeTaskDetail: encodeTaskDetail}
		if err := s.stageReturnInTx(ctx, tx, image, &out, &writer, graphDir); err != nil {
			return status, err
		}
		return status, checkSchema(ctx, tx, scripts, false)
	})
	if err == nil {
		return out, nil
	}
	current, err := s.reconcileCutoverWrite(ctx, CutoverState{}, err, func(ctx context.Context, tx *sql.Tx, current CutoverState) error {
		stage := current.ReturnStage
		if stage == nil || stage.TargetID != out.TargetID || stage.PostgresReturn != out.PostgresReturn ||
			stage.SourceSHA256 != out.SourceSHA256 || stage.TargetSHA256 != out.TargetSHA256 {
			return errors.New("the current SQLite stage does not confirm this return image")
		}
		authority, err := readStagedReturnAuthority(ctx, tx, *stage)
		if err != nil {
			return err
		}
		if authority != image.Authority {
			return errors.New("the staged SQLite return authority does not match the source image")
		}
		if err := verifyReturnTargetRows(ctx, tx, *stage, authority); err != nil {
			return err
		}
		return VerifyReturnContent(ctx, tx, targetKeyFile, graphDir)
	})
	if err != nil {
		return storage.ReturnStage{}, err
	}
	return *current.ReturnStage, nil
}

func (s Schema) stageReturnInTx(ctx context.Context, tx *sql.Tx, image storage.ReturnImage, out *storage.ReturnStage, writer *returnContentWriter, graphDir string) error {
	digest := sha256.New()
	encode := json.NewEncoder(digest)
	if err := errors.Join(encode.Encode(image.Source), encode.Encode(image.Deferred), encode.Encode(image.Authority)); err != nil {
		return err
	}
	if err := importReturnTables(ctx, tx, image.Tables, out.Copied, encode, writer); err != nil {
		return err
	}
	if err := importReturnGraphs(ctx, tx, image.OpenGraphs, out.Copied, encode, writer, graphDir); err != nil {
		return err
	}
	if err := importReturnTables(ctx, tx, image.GraphLinks, out.Copied, encode, writer); err != nil {
		return err
	}
	out.SourceSHA256 = hex.EncodeToString(digest.Sum(nil))
	if _, err := tx.ExecContext(ctx, `UPDATE storage_cutover SET phase='frozen',epoch=?,cutover_id=?,changed_at=? WHERE id=1`,
		image.Source.Epoch, image.Source.CutoverID, s.now().UnixMilli()); err != nil {
		return err
	}
	targetSHA256, err := returnTargetChecksum(ctx, tx, *out, image.Authority)
	if err != nil {
		return err
	}
	out.TargetSHA256 = targetSHA256
	receipt, err := json.Marshal(out)
	if err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO storage_return_stage(id,receipt,owner_proof,source_key_ledger_sha256) VALUES(1,?,?,?)`,
		string(receipt), image.Authority.OwnerProof, image.Authority.KeyLedgerSHA256); err != nil {
		return err
	}
	return changeCutoverFences(ctx, tx, true)
}

func importReturnTables(ctx context.Context, tx *sql.Tx, projections []storage.CutoverTable, copied map[string]int64, encode *json.Encoder, writer *returnContentWriter) error {
	for _, table := range projections {
		if table.Name == "agent_credentials" {
			// SQLite generates a base credential when an Agent row is inserted.
			// Replace these placeholders with exact PostgreSQL generations.
			if _, err := tx.ExecContext(ctx, `DELETE FROM agent_credentials`); err != nil {
				return err
			}
		}
		if err := encode.Encode(table.Name); err != nil {
			return err
		}
		count, err := importReturnTable(ctx, tx, table, encode, writer)
		if err != nil {
			return fmt.Errorf("import SQLite return relation %s: %w", table.Name, err)
		}
		copied[table.Name] = count
	}
	return nil
}

func importReturnTable(ctx context.Context, tx *sql.Tx, table storage.CutoverTable, encode *json.Encoder, writer *returnContentWriter) (int64, error) {
	columns := make([]string, len(table.Columns))
	values := make([]string, len(table.Columns))
	for i, name := range table.Columns {
		columns[i] = quoteCutoverName(name)
		values[i] = "?" + strconv.Itoa(i+1)
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO `+quoteCutoverName(table.Relation)+`(`+strings.Join(columns, ",")+`) VALUES(`+strings.Join(values, ",")+`)`)
	if err != nil {
		return 0, err
	}
	defer func() { _ = stmt.Close() }()
	rows, err := table.Open(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	var count int64
	for rows.Next() {
		row, err := rows.Values()
		if err != nil {
			return count, err
		}
		if err := encodeReturnRow(encode, row); err != nil {
			return count, err
		}
		for i, item := range row {
			switch value := item.(type) {
			case time.Time:
				row[i] = value.UnixMilli()
			case storage.ReturnContent:
				row[i], err = writer.seal(ctx, tx, value)
			case storage.RuntimePlanPublication:
				row[i], err = writer.encodePublication(value)
			case storage.RuntimeTask:
				row[i], err = writer.encodeTaskDetail(value)
			case []byte:
				if (table.Name == "projects" && table.Columns[i] == "rule_name") || (table.Name == "rules" && table.Columns[i] == "body") ||
					(table.Name == "rule_set_releases" && table.Columns[i] == "notes") {
					row[i] = string(value)
				}
			}
			if err != nil {
				return count, err
			}
		}
		if _, err := stmt.ExecContext(ctx, row...); err != nil {
			return count, err
		}
		count++
	}
	return count, rows.Err()
}

func encodeReturnRow(encode *json.Encoder, row []any) error {
	stable := make([]any, len(row))
	for i, item := range row {
		switch value := item.(type) {
		case time.Time:
			stable[i] = value.UTC()
		case storage.ReturnContent:
			stable[i] = sha256.Sum256(value.Body)
		default:
			stable[i] = item
		}
	}
	return encode.Encode(stable)
}
