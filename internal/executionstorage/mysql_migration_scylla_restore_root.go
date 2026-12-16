// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"context"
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
	relations := append(scyllaMySQLReverseRelations(format), scyllaMySQLRunnerHistoryRelations()...)
	relations = append(relations, scyllaCheckpointRelations...)
	relations = append(relations, scyllaMySQLRuntimePostWriteRelations...)
	relations = append(relations, scyllaMySQLRuntimeCheckpointRelations...)
	for _, relation := range relations {
		if relation.name != row.Table {
			continue
		}
		return scyllaMySQLRestoreRowEvidence(relation, row)
	}
	return "", "", errors.New("SQL 065 restore encountered a row outside the typed history manifests")
}

func scyllaMySQLRestoreRowEvidence(relation mysqlReverseRelation, row MySQLReverseStageRow) (key, digest string, err error) {
	if err := orderMySQLReverseStageGroup(relation, []MySQLReverseStageRow{row}); err != nil {
		return "", "", err
	}
	values := make([]any, len(row.Columns))
	for i, column := range row.Columns {
		values[i], err = mysqlReverseManifestValue(row.Table+"."+column, relation.kinds[i], row.Values[i], false)
		if err != nil {
			return "", "", err
		}
	}
	keys := make([]any, len(relation.key))
	for i, field := range relation.key {
		keys[i] = values[slices.Index(relation.columns, field)]
	}
	key, err = mysqlReverseReceiptSHA256([]any{row.Table, keys})
	if err != nil {
		return "", "", err
	}
	digest, err = mysqlReverseReceiptSHA256([]any{row.Table, relation.fields, values})
	return key, digest, err
}
