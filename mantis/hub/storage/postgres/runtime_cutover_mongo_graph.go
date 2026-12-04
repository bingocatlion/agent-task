// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"errors"
	"reflect"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const mongoGraphSnapshots = "repository_graph_snapshots"

type mongoGraphs struct {
	open       func(context.Context) (storage.CutoverGraphs, error)
	tables     []storage.CutoverTable
	counts     map[string]int64
	sourceKeys int64
}

func prepareMongoGraphs(image storage.RuntimeArchive) (mongoGraphs, error) {
	tables, counts := runtimeStageGraphBuilds(image)
	out := mongoGraphs{open: image.OpenGraphs, counts: make(map[string]int64), sourceKeys: int64(image.GraphSourceKeyCount)}
	for _, table := range tables {
		if count := counts[table.Name]; count != 0 {
			out.tables = append(out.tables, table)
			out.counts[table.Name] = count
		}
	}
	var receipts [][]any
	for _, receipt := range image.RepositoryReceipts {
		if receipt.Kind == storage.GraphPublicationKind {
			receipts = append(receipts, scyllaReceiptRow(image.Tenant, receipt.CommandKey, receipt.Receipt))
		}
	}
	if len(receipts) != 0 {
		const name = "graph_publication_receipts"
		out.tables = append(out.tables, scyllaReceiptTable(name, receipts))
		out.counts[name] = int64(len(receipts))
	}
	if (image.GraphSnapshotCount == 0) != (image.OpenGraphs == nil) ||
		(image.GraphSnapshotCount == 0) != (image.GraphSourceKeyCount == 0) ||
		image.GraphSnapshotCount > 0 && counts["repository_graph_builds"] == 0 {
		return mongoGraphs{}, errors.New("invalid MongoDB graph coverage in the staging projection")
	}
	if image.GraphSnapshotCount > 0 {
		out.counts[mongoGraphSnapshots] = int64(image.GraphSnapshotCount)
	}
	return out, nil
}

// missingMongoGraphs allows the older, fully deferred graph group to be added in one commit.
func missingMongoGraphs(graphs mongoGraphs, copied, previousCoverage map[string]int64) (bool, error) {
	var existing int
	for name, expected := range graphs.counts {
		if count, found := copied[name]; found {
			if count != expected {
				return false, mongoTargetRowMismatch(name)
			}
			existing++
		}
	}
	if existing == len(graphs.counts) {
		return false, nil
	}
	if existing != 0 {
		return false, errors.New("the PostgreSQL stage has incomplete MongoDB graph projection coverage")
	}
	for name, count := range graphs.counts {
		if name == "graph_publication_receipts" {
			name = "command_receipts"
		}
		previousCoverage[name] += count
	}
	if graphs.sourceKeys != 0 {
		previousCoverage["repository_graph_content_keys"] += graphs.sourceKeys
	}
	return true, nil
}

func (s *Schema) stageMongoGraphs(ctx context.Context, tx pgx.Tx, tenant string, graphs mongoGraphs, copied map[string]int64,
	augment bool, objects map[cutoverGraphCoordinate]runtimeGraphObject) error {
	if _, err := s.stageCutoverGraphs(ctx, tx, tenant, graphs.open, copied, augment, objects); err != nil {
		return err
	}
	if _, err := copyCutoverProjections(ctx, tx, tenant, graphs.tables, copied, augment); err != nil {
		return err
	}
	for name, count := range graphs.counts {
		if copied[name] != count {
			return mongoTargetRowMismatch(name)
		}
	}
	return nil
}

func (s *Schema) verifyMongoGraphs(ctx context.Context, tx pgx.Tx, tenant string, graphs mongoGraphs,
	verified map[string]int64, usedKeys map[mongoContentKey]bool) (resultErr error) {
	if graphs.open == nil {
		return nil
	}
	if err := s.requireGraphBlobs(); err != nil {
		return err
	}
	if err := lockGraphUse(ctx, tx); err != nil {
		return err
	}
	var count int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM mantis.repository_graph_snapshots`).Scan(&count); err != nil {
		return err
	}
	if count != graphs.counts[mongoGraphSnapshots] {
		return mongoTargetRowMismatch(mongoGraphSnapshots)
	}
	rows, err := graphs.open(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, rows.Close()) }()
	var seen int64
	for rows.Next() {
		expected, err := rows.Graph(ctx)
		if err != nil {
			return err
		}
		err = s.matchMongoGraph(ctx, tx, tenant, expected, usedKeys)
		clear(expected.Body)
		if err != nil {
			return err
		}
		seen++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if seen != count {
		return mongoTargetRowMismatch(mongoGraphSnapshots)
	}
	verified[mongoGraphSnapshots] = seen
	return nil
}

func (s *Schema) matchMongoGraph(ctx context.Context, tx pgx.Tx, tenant string, expected storage.CutoverGraph,
	usedKeys map[mongoContentKey]bool) error {
	ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: expected.Project}, RepositoryID: expected.RepositoryID}
	actual, object, err := readRuntimeGraphSnapshot(ctx, tx, ref, expected.ID)
	if errors.Is(err, pgx.ErrNoRows) {
		return mongoTargetRowMismatch(mongoGraphSnapshots)
	}
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(expected.GraphSnapshot, actual) {
		return mongoTargetRowMismatch(mongoGraphSnapshots)
	}
	keys, err := s.runtimeGraphKeys(ctx, tx, ref.ProjectKey, false)
	if err != nil {
		return err
	}
	sealed, err := s.readRuntimeGraphEnvelope(ctx, ref, actual, object)
	if err != nil {
		return mongoTargetRowMismatch(mongoGraphSnapshots)
	}
	key, keyErr := storage.ContentEnvelopeKeyID(sealed)
	body, err := openRuntimeGraphEnvelope(keys, ref.RepositoryID, actual, sealed)
	defer clear(body)
	if keyErr != nil || err != nil || !bytes.Equal(expected.Body, body) {
		return mongoTargetRowMismatch(mongoGraphSnapshots)
	}
	usedKeys[mongoContentKey{ref.Project, key}] = true
	return nil
}
