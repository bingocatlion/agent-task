// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
)

type scyllaMySQLPredecessorMaterialization struct {
	relations                         []mysqlReverseRelation
	binding                           []string
	predecessorSHA256, combinedSHA256 string
	owned                             []MySQLReverseStageRow
}

func planScyllaMySQLPredecessorMaterialization(ctx context.Context, tx *sql.Tx, candidate MySQLReverseCandidate, stageSHA, projectionSHA string,
	history ScyllaMySQLRetainedExecutionHistory, projected []MySQLReverseStageRow,
) (scyllaMySQLPredecessorMaterialization, error) {
	var plan scyllaMySQLPredecessorMaterialization
	relations := scyllaMySQLRetainedExecutionRelations(history.Checkpoints)
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return plan, err
	}
	binding := []string{"scylladb-mysql-protected-predecessor-v1", mysqlReverseCandidateIdentity(candidate), stageSHA, projectionSHA, history.Audit.AuditSHA256}
	predecessor, _, _, err := bindMySQLReverseStageRows(relations, binding, history.Rows)
	if err != nil {
		return plan, err
	}
	owned, _, err := partitionScyllaMySQLRetainedRows(relations, history.Rows, projected)
	if err != nil {
		return plan, err
	}
	combined, _, _, err := bindMySQLReverseStageRows(relations, binding, slices.Concat(history.Rows, owned))
	if err != nil {
		return plan, err
	}
	return scyllaMySQLPredecessorMaterialization{relations: relations, binding: binding,
		predecessorSHA256: predecessor, combinedSHA256: combined, owned: owned}, nil
}

func (plan scyllaMySQLPredecessorMaterialization) verify(ctx context.Context, tx *sql.Tx, present bool) error {
	observed, _, err := digestMySQLReverseBoundRows(ctx, tx, plan.relations, plan.binding)
	want := plan.predecessorSHA256
	if present {
		want = plan.combinedSHA256
	}
	if err != nil || observed != want {
		return errors.Join(errScyllaMySQLRetainedHistory, err)
	}
	return nil
}

// partitionScyllaMySQLRetainedRows separates rows already present in the
// authenticated predecessor from rows the materialization must own. An
// existing key can be shared only if its complete typed row is identical.
func partitionScyllaMySQLRetainedRows(relations []mysqlReverseRelation, predecessor, projected []MySQLReverseStageRow,
) (owned []MySQLReverseStageRow, shared map[string]int, err error) {
	byName := make(map[string]mysqlReverseRelation, len(relations))
	for _, relation := range relations {
		byName[relation.name] = relation
	}
	type coordinate struct{ table, key string }
	coordinates := func(row MySQLReverseStageRow) (coordinate, error) {
		relation, ok := byName[row.Table]
		if !ok || !slices.Equal(row.Columns, relation.columns) || len(row.Values) != len(row.Columns) {
			return coordinate{}, errScyllaMySQLRetainedHistory
		}
		keys := make([]any, 0, len(relation.key))
		for _, name := range relation.key {
			key := row.Values[slices.Index(row.Columns, name)]
			switch key.(type) {
			case string, int64:
				keys = append(keys, key)
			default:
				return coordinate{}, fmt.Errorf("MySQL retained %s row lacks its typed primary key", row.Table)
			}
		}
		packed, err := json.Marshal(keys)
		return coordinate{row.Table, string(packed)}, err
	}
	prior := make(map[coordinate]MySQLReverseStageRow, len(predecessor))
	for _, row := range predecessor {
		key, err := coordinates(row)
		if err != nil {
			return nil, nil, err
		}
		if _, exists := prior[key]; exists {
			return nil, nil, fmt.Errorf("MySQL predecessor repeats a primary key in %s", row.Table)
		}
		prior[key] = row
	}
	owned = make([]MySQLReverseStageRow, 0, len(projected))
	shared = make(map[string]int)
	seen := make(map[coordinate]bool, len(projected))
	for _, row := range projected {
		key, err := coordinates(row)
		if err != nil {
			return nil, nil, err
		}
		if seen[key] {
			return nil, nil, fmt.Errorf("MySQL projection repeats a primary key in %s", row.Table)
		}
		seen[key] = true
		old, exists := prior[key]
		if !exists {
			owned = append(owned, row)
			continue
		}
		if err := compareScyllaMySQLRetainedRow(byName[row.Table], old, row); err != nil {
			return nil, nil, err
		}
		shared[row.Table]++
	}
	return owned, shared, nil
}

func compareScyllaMySQLRetainedRow(relation mysqlReverseRelation, prior, projected MySQLReverseStageRow) error {
	for index, column := range relation.columns {
		field, kind := relation.name+"."+column, relation.kinds[index]
		old, err := mysqlReverseManifestValue(field, kind, prior.Values[index], false)
		if err != nil {
			return err
		}
		current, err := mysqlReverseManifestValue(field, kind, projected.Values[index], false)
		if err != nil {
			return err
		}
		a, err := json.Marshal(old)
		if err != nil {
			return err
		}
		b, err := json.Marshal(current)
		if err != nil {
			return err
		}
		if !bytes.Equal(a, b) {
			return fmt.Errorf("MySQL predecessor and projection disagree on %s", field)
		}
	}
	return nil
}
