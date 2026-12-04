// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"errors"
	"io"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) captureSnapshotGraphs(ctx context.Context, capture func(storage.SnapshotFile, io.Reader) error) (err error) {
	cursor, err := s.db.Collection(graphSnapshotCollection).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return probeError(ctx, "MongoDB backup could not read the graph snapshot references")
	}
	defer func() { err = errors.Join(err, cursor.Close(ctx)) }()
	for cursor.Next(ctx) {
		var snapshot graphSnapshotDocument
		if err := cursor.Decode(&snapshot); err != nil {
			return probeError(ctx, "MongoDB backup could not decode a graph snapshot reference")
		}
		if err := s.captureSnapshotGraph(ctx, snapshot, capture); err != nil {
			return err
		}
	}
	if cursor.Err() != nil {
		return probeError(ctx, "MongoDB backup could not finish reading the graph snapshot references")
	}
	return nil
}

func (s *Store) captureSnapshotGraph(ctx context.Context, row graphSnapshotDocument, capture func(storage.SnapshotFile, io.Reader) error) (err error) {
	if err := validateGraphSnapshot(row.ID, row); err != nil {
		return err
	}
	if err := s.requireGraphObjects(); err != nil {
		return err
	}
	guard, err := s.lockGraphProject(ctx, row.ID.Repository.Scope, false)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, guard.Close()) }()
	sealed, err := s.readGraphEnvelope(ctx, row)
	if err != nil {
		return err
	}
	raw, err := s.decryptGraphEnvelope(row, sealed)
	if err != nil {
		return err
	}
	clear(raw)
	return capture(snapshotGraphFile(row), bytes.NewReader(sealed))
}

func snapshotGraphFile(row graphSnapshotDocument) storage.SnapshotFile {
	return storage.SnapshotFile{Path: "graphs/" + graphBlobDirectory(row.ID.Repository) + "/" + row.Object.Digest + ".json",
		Size: row.Object.Size, SHA256: row.Object.Digest}
}
