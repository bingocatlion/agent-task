// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func missingMongoPlanDrafts(drafts storage.RuntimeArchivePlanDrafts, copied, previousCoverage map[string]int64) (bool, error) {
	var existing int
	for name, expected := range drafts.Counts {
		if count, found := copied[name]; found {
			if count != expected {
				return false, mongoTargetRowMismatch(name)
			}
			existing++
		}
	}
	if existing == len(drafts.Tables) {
		return false, nil
	}
	if existing != 0 {
		return false, errors.New("the PostgreSQL stage has incomplete MongoDB OpenSpec projection coverage")
	}
	for _, name := range []string{"plan_previews", "plan_stages", "plan_import_conflicts"} {
		if count := drafts.Counts[name]; count != 0 {
			previousCoverage[name] += count
		}
	}
	if drafts.SourceParts != 0 {
		previousCoverage["plan_bundle_parts"] += drafts.SourceParts
	}
	if drafts.SourceKeys != 0 {
		previousCoverage["plan_content_keys"] += drafts.SourceKeys
	}
	return true, nil
}

func (s *Schema) stageMongoPlanDrafts(ctx context.Context, tx pgx.Tx, tenant string, drafts storage.RuntimeArchivePlanDrafts,
	copied map[string]int64, augment bool) error {
	if _, err := s.stageCutoverPlans(ctx, tx, tenant, drafts.Tables, copied, augment); err != nil {
		return err
	}
	for name, count := range drafts.Counts {
		if copied[name] != count {
			return mongoTargetRowMismatch(name)
		}
	}
	return nil
}

func (s *Schema) verifyMongoPlanDrafts(ctx context.Context, tx pgx.Tx, tenant string, drafts storage.RuntimeArchivePlanDrafts,
	verified map[string]int64, usedKeys map[mongoContentKey]bool) error {
	if len(drafts.Tables) == 0 {
		return nil
	}
	ring, err := s.contentKeys()
	if err != nil {
		return err
	}
	for _, table := range drafts.Tables {
		count, err := verifyMongoPlanDraftRows(ctx, tx, ring, tenant, table, usedKeys)
		if err != nil {
			return err
		}
		if count != drafts.Counts[table.Name] {
			return mongoTargetRowMismatch(table.Name)
		}
		verified[table.Name] = count
	}
	return nil
}

func verifyMongoPlanDraftRows(ctx context.Context, tx pgx.Tx, ring *storage.ContentKeyring, tenant string,
	table storage.CutoverTable, usedKeys map[mongoContentKey]bool) (_ int64, resultErr error) {
	seals, known := cutoverPlanSeals[table.Name]
	if !known || table.Name != table.Relation {
		return 0, errors.New("unrecognized MongoDB OpenSpec cutover relation")
	}
	relation := pgx.Identifier{"mantis", table.Relation}.Sanitize()
	var count int64
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+relation).Scan(&count); err != nil {
		return 0, err
	}
	var where, read []string
	var metadata, protected []int
	positions := make(map[string]int, len(table.Columns))
	for i, column := range table.Columns {
		positions[column] = i
		quoted := pgx.Identifier{column}.Sanitize()
		if _, sealed := seals[column]; sealed {
			read = append(read, quoted)
			protected = append(protected, i)
		} else {
			metadata = append(metadata, i)
			where = append(where, quoted+" IS NOT DISTINCT FROM $"+strconv.Itoa(len(metadata)))
		}
	}
	query := "SELECT " + strings.Join(read, ",") + " FROM " + relation + " WHERE " + strings.Join(where, " AND ")
	rows, err := table.Open(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, rows.Close()) }()
	var seen int64
	for rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return 0, err
		}
		err = matchMongoPlanDraftRow(ctx, tx, ring, tenant, table, query, positions, metadata, protected, values, usedKeys)
		if err != nil {
			return 0, err
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if count != seen {
		return 0, mongoTargetRowMismatch(table.Name)
	}
	return seen, nil
}

func matchMongoPlanDraftRow(ctx context.Context, tx pgx.Tx, ring *storage.ContentKeyring, tenant string, table storage.CutoverTable, query string,
	positions map[string]int, metadata, protected []int, values []any, usedKeys map[mongoContentKey]bool) error {
	expected := make([][]byte, len(protected))
	actual := make([][]byte, len(protected))
	dest := make([]any, len(protected))
	for j, i := range protected {
		expected[j], _ = values[i].([]byte)
		defer clear(expected[j])
		dest[j] = &actual[j]
	}
	args := make([]any, 0, len(metadata))
	for _, i := range metadata {
		args = append(args, values[i])
	}
	err := tx.QueryRow(ctx, query, args...).Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return mongoTargetRowMismatch(table.Name)
	}
	if err != nil {
		return err
	}
	project := values[positions["project_id"]].(string)
	keys := runtimePlanKeys{keyring: ring, project: project, scope: runtimePlanKeyNamespace + tenant}
	for j, i := range protected {
		if values[i] == nil && actual[j] == nil {
			continue
		}
		format := cutoverPlanSeals[table.Name][table.Columns[i]]
		binding := []string{format[0]}
		for _, coordinate := range format[1:] {
			binding = append(binding, fmt.Sprint(values[positions[coordinate]]))
		}
		keyID, keyErr := storage.ContentEnvelopeKeyID(actual[j])
		body, err := keys.open(actual[j], binding...)
		match := values[i] != nil && keyErr == nil && err == nil && bytes.Equal(expected[j], body)
		clear(body)
		if !match {
			return mongoTargetRowMismatch(table.Name)
		}
		usedKeys[mongoContentKey{project, keyID}] = true
	}
	return nil
}
