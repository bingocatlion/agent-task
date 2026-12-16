// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
)

// CollectScyllaMySQLRuntimeRestoreRoot detaches the already-audited settled
// graph and its byte-verified artifacts. The supplied root remains owned by
// the caller's frozen MySQL transaction.
func CollectScyllaMySQLRuntimeRestoreRoot(ctx context.Context, root *MySQLSettledMigrationRoot) (MySQLMongoProjectRoot, []MySQLMongoProofRow, error) {
	var zero MySQLMongoProjectRoot
	if root == nil || root.tx == nil || root.Run.ID == "" {
		return zero, nil, errors.New("SQL 065 restore requires an active audited MySQL settled root")
	}
	copyRoot := *root
	record := MySQLMongoProjectRoot{Root: &copyRoot}
	builder := mysqlMongoProjectExportBuilder{snapshot: new(MySQLMongoProjectSnapshot), rootID: root.Run.ID}
	if err := builder.collectRun(ctx, &record); err != nil {
		return zero, nil, err
	}
	return record, builder.snapshot.ProofRows, nil
}

// ScyllaMySQLRestoreRowEvidence uses the existing typed SQL codec to compare
// original and post-write rows without exposing payloads or SQL keys.
func ScyllaMySQLRestoreRowEvidence(format int, row MySQLReverseStageRow) (key, digest string, err error) {
	relation, err := scyllaMySQLRestoreRelation(format, row.Table)
	if err != nil {
		return "", "", err
	}
	key, values, err := scyllaMySQLRestoreRowValues(relation, row)
	if err != nil {
		return "", "", err
	}
	digest, err = mysqlReverseReceiptSHA256([]any{row.Table, relation.fields, values})
	return key, digest, err
}

func scyllaMySQLRestoreRelation(format int, table string) (mysqlReverseRelation, error) {
	relations := append(scyllaMySQLReverseRelations(format), scyllaMySQLRunnerHistoryRelations()...)
	relations = append(relations, scyllaCheckpointRelations...)
	relations = append(relations, scyllaMySQLRuntimePostWriteRelations...)
	relations = append(relations, scyllaMySQLRuntimeCheckpointRelations...)
	for _, relation := range relations {
		if relation.name == table {
			return relation, nil
		}
	}
	return mysqlReverseRelation{}, errors.New("SQL 065 restore encountered a row outside the typed history manifests")
}

func scyllaMySQLRestoreRowValues(relation mysqlReverseRelation, row MySQLReverseStageRow) (key string, values []any, err error) {
	if err := orderMySQLReverseStageGroup(relation, []MySQLReverseStageRow{row}); err != nil {
		return "", nil, err
	}
	values = make([]any, len(row.Columns))
	for i, column := range row.Columns {
		values[i], err = mysqlReverseManifestValue(row.Table+"."+column, relation.kinds[i], row.Values[i], false)
		if err != nil {
			return "", nil, err
		}
	}
	keys := make([]any, len(relation.key))
	for i, field := range relation.key {
		keys[i] = values[slices.Index(relation.columns, field)]
	}
	key, err = mysqlReverseReceiptSHA256([]any{row.Table, keys})
	return key, values, err
}

type scyllaMySQLRuntimeHistoryFrame struct {
	Version                       int      `json:"version"`
	Table                         string   `json:"table"`
	Manifest                      []string `json:"typedManifest"`
	Values                        []any    `json:"values"`
	SourceKeySHA256               string   `json:"sourceKeySha256"`
	SourceRowSHA256               string   `json:"sourceRowSha256"`
	RetiredRunnerCredentialSHA256 string   `json:"retiredRunnerCredentialSha256,omitempty"`
}

// EncodeScyllaMySQLRuntimeHistory preserves SQL-only chronology and evidence
// in a historical partition. A Runner session hash remains committed through
// the source digest and a domain-separated retirement proof, without storing
// a reusable authentication verifier. Checkpoint body digests bind to the
// independently projected immutable native chunk stream.
func EncodeScyllaMySQLRuntimeHistory(format int, row MySQLReverseStageRow) ([]byte, error) {
	switch row.Table {
	case "runners", "runner_tasks", "runner_task_events", "run_asset_pins", "run_workspace_checkpoints", "run_workspace_checkpoint_chunks":
	default:
		return nil, errors.New("SQL 065 restore lacks a historical projection for this typed SQL relation")
	}
	relation, err := scyllaMySQLRestoreRelation(format, row.Table)
	if err != nil {
		return nil, err
	}
	key, values, err := scyllaMySQLRestoreRowValues(relation, row)
	if err != nil {
		return nil, err
	}
	source, err := mysqlReverseReceiptSHA256([]any{row.Table, relation.fields, values})
	if err != nil {
		return nil, err
	}
	frame := scyllaMySQLRuntimeHistoryFrame{Version: 1, Table: row.Table, Manifest: relation.fields, Values: values,
		SourceKeySHA256: key, SourceRowSHA256: source}
	if row.Table == "runners" {
		index := slices.Index(relation.columns, "session_token_hash")
		if index < 0 {
			return nil, errors.New("SQL 065 restore Runner history lacks its credential retirement field")
		}
		if hash, _ := values[index].(string); hash != "" {
			frame.RetiredRunnerCredentialSHA256 = mysqlReverseHash("mantis/sql065/retired-runner-session/v1\x00" + hash)
			frame.Values[index] = nil
		}
	}
	return json.Marshal(frame)
}
