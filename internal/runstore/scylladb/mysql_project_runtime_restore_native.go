// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// The prepared native inventory is immutable append-only evidence. Cells are
// recorded with the source catalog's exact wire layout, including SQL-origin
// data and nil optional columns. Publication and writer grants are separate.
type scyllaRuntimeRestoreNativeInventory struct {
	catalog          map[string]catalogTable
	shapes           *scyllaRecommissionBaseline
	sealed           map[recommissionCoordinate][32]byte
	added            map[recommissionCoordinate]ScyllaMySQLReverseNativeRow
	historicalSHA256 string
	historicalRows   map[string]int
	dispatches       map[string]string
}

func newScyllaRuntimeRestoreNativeInventory(format int, baseline []executionstorage.ScyllaMySQLNativeRow) (*scyllaRuntimeRestoreNativeInventory, error) {
	_, version := scyllaReturnSnapshotVersions(format)
	tables, err := reverseSourceTablesForCatalog(version)
	if err != nil {
		return nil, err
	}
	inventory := &scyllaRuntimeRestoreNativeInventory{catalog: make(map[string]catalogTable, len(tables)),
		shapes: &scyllaRecommissionBaseline{shapes: make(map[string]recommissionRowShape, len(tables))},
		sealed: make(map[recommissionCoordinate][32]byte, len(baseline)), added: make(map[recommissionCoordinate]ScyllaMySQLReverseNativeRow),
		dispatches: make(map[string]string)}
	for _, table := range tables {
		keys, values, err := reverseSourceColumns(table)
		if err != nil {
			return nil, err
		}
		inventory.catalog[table.name] = table
		inventory.shapes.shapes[table.name] = recommissionRowShape{columns: append(keys, values...), keys: len(keys)}
	}
	for _, raw := range baseline {
		row := ScyllaMySQLReverseNativeRow(raw)
		cells := recommissionCells(row)
		coordinate, err := inventory.shapes.coordinate(row.Table, row.Columns, cells)
		if err != nil {
			return nil, err
		}
		if _, found := inventory.sealed[coordinate]; found {
			return nil, errors.New("SQL 065 restore has duplicate coordinates in the sealed ScyllaDB inventory")
		}
		inventory.sealed[coordinate] = reverseSourceRowDigest(cells)
	}
	return inventory, nil
}

func (i *scyllaRuntimeRestoreNativeInventory) addExecution(intent MySQLScyllaProjectMigration, projection mySQLStageProjection,
	proof []executionstorage.MySQLMongoProofRow,
) error {
	for _, command := range projection.commands {
		if err := i.addRun(command); err != nil {
			return err
		}
	}
	for _, artifact := range projection.artifacts {
		for sequence, data := range artifact.Chunks {
			if err := i.add(artifactChunkTable, map[string]any{"upload_id": artifact.Upload, "sequence": sequence,
				"data": data, "digest": artifactDigest(data)}); err != nil {
				return err
			}
		}
		if err := i.add(artifactBlobTable, map[string]any{"artifact_key": artifact.Key, "run_id": artifact.RunID, "blob_id": artifact.BlobID,
			"upload_id": artifact.Upload, "size": artifact.Size, "chunks": len(artifact.Chunks), "digest": artifact.SHA256}); err != nil {
			return err
		}
	}
	return visitMySQLStageProofRows(executionstorage.MySQLMongoIssueDispatchExportVersion, proof,
		func(kind string, position int64, id string, data []byte) error {
			return i.add(mySQLStageRowsTable, map[string]any{"batch_id": intent.batchUUID(), "kind": kind, "position": position,
				"source_id": id, "data": data, "digest": artifactDigest(data)})
		})
}

func (i *scyllaRuntimeRestoreNativeInventory) addRun(command runCommand) error {
	origin, err := json.Marshal(command.mySQLOrigin)
	if err != nil {
		return err
	}
	graph, err := encodeRunGraphProjection(command.run, true)
	if err != nil {
		return err
	}
	header, err := encodeRunHeader(command.run)
	if err != nil {
		return err
	}
	if err := i.add(runCommandTable, map[string]any{"command_id": command.address, "project_id": command.projectID,
		"dispatch_key": command.key, "fingerprint": command.fingerprint, "command_state": command.state, "command_version": command.version,
		"operation_id": command.operation, "run_status": command.run.Status, "lease_generation": int64(command.run.Generation),
		"run_payload": graph, "run_header": header, "mysql_dispatch_origin": origin}); err != nil {
		return err
	}
	if err := i.add(mySQLRunAliasTable, map[string]any{"run_id": command.run.ID, "command_id": command.address,
		"batch_id": command.mySQLOrigin.BatchID, "operation_id": command.operation}); err != nil {
		return err
	}
	indexes := reverseRunIndexes{rows: make(map[runIndexCandidate]bool), buckets: make(map[runIndexPartition]bool)}
	if err := indexes.expect(command, true); err != nil {
		return err
	}
	for key := range indexes.rows {
		if err := i.add(runIndexTable, map[string]any{"scope": key.partition.scope, "shard": key.partition.shard,
			"month": key.partition.month, "created_at_ns": key.created, "command_id": key.address}); err != nil {
			return err
		}
	}
	for bucket := range indexes.buckets {
		if err := i.add(runIndexBucketsTable, map[string]any{"scope": bucket.scope, "shard": bucket.shard, "month": bucket.month}); err != nil {
			return err
		}
	}
	i.dispatches[command.address] = mySQLDispatchIdentityDigest(command)
	return nil
}

func (i *scyllaRuntimeRestoreNativeInventory) add(table string, values map[string]any) error {
	shape := i.shapes.shapes[table]
	row := ScyllaMySQLReverseNativeRow{Table: table, Columns: shape.columns, Cells: make([][]byte, len(shape.columns))}
	catalog := i.catalog[table].columns
	for name, value := range values {
		index := slices.Index(shape.columns, `"`+name+`"`)
		if index < 0 {
			return errors.New("SQL 065 restore planning encountered a column outside the sealed ScyllaDB catalog")
		}
		var typ gocql.Type
		switch catalog[name].dataType {
		case "text":
			typ = gocql.TypeVarchar
		case "uuid":
			typ = gocql.TypeUUID
		case "int":
			typ = gocql.TypeInt
		case "bigint":
			typ = gocql.TypeBigInt
		case "blob":
			typ = gocql.TypeBlob
		default:
			return errors.New("SQL 065 restore planning encountered a native column without an exact wire codec")
		}
		encoded, err := gocql.Marshal(gocql.NewNativeType(4, typ), value)
		if err != nil {
			return errors.New("SQL 065 restore planning could not encode a native cell")
		}
		row.Cells[index] = encoded
	}
	return i.addWireRow(row)
}

func (i *scyllaRuntimeRestoreNativeInventory) addWireRow(row ScyllaMySQLReverseNativeRow) error {
	cells := recommissionCells(row)
	key, err := i.shapes.coordinate(row.Table, row.Columns, cells)
	if err != nil {
		return err
	}
	if before, exists := i.sealed[key]; exists {
		if row.Table == runIndexBucketsTable && before == reverseSourceRowDigest(cells) {
			return nil // A bucket's key-only marker may be shared by many Runs.
		}
		return errors.New("SQL 065 restore native projection collides with a non-shareable sealed row")
	}
	if prepared, exists := i.added[key]; exists {
		if row.Table == runIndexBucketsTable && sameRecommissionCells(row, prepared) {
			return nil
		}
		return errors.New("SQL 065 restore native projection has duplicate immutable coordinates")
	}
	i.added[key] = row
	return nil
}

func (i *scyllaRuntimeRestoreNativeInventory) orderedAddedCoordinates() []recommissionCoordinate {
	return slices.SortedFunc(maps.Keys(i.added), func(a, b recommissionCoordinate) int {
		if table := cmp.Compare(a.table, b.table); table != 0 {
			return table
		}
		return bytes.Compare(a.key[:], b.key[:])
	})
}

func (i *scyllaRuntimeRestoreNativeInventory) digest() (string, map[string]int, error) {
	keys := i.orderedAddedCoordinates()
	rows := make([]executionstorage.ScyllaMySQLNativeRow, 0, len(keys))
	counts := make(map[string]int)
	for _, key := range keys {
		rows = append(rows, executionstorage.ScyllaMySQLNativeRow(i.added[key]))
		counts[key.table]++
	}
	digest, err := executionstorage.HashScyllaMySQLNativeRows(rows)
	return digest, counts, err
}
