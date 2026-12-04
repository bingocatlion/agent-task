// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// DumpCatalogSnapshot writes native BSON for the managed catalog from one
// majority-committed MongoDB snapshot. The caller must discard dst on error.
func (s *Store) DumpCatalogSnapshot(ctx context.Context, dst io.Writer) (storage.MigrationStatus, error) {
	return s.DumpCatalogSnapshotWithGraphs(ctx, dst, nil)
}

// DumpCatalogSnapshotWithGraphs captures each encrypted graph object under its
// project lock, using references from the same snapshot as the BSON archive.
func (s *Store) DumpCatalogSnapshotWithGraphs(ctx context.Context, dst io.Writer, capture func(storage.SnapshotFile, io.Reader) error) (storage.MigrationStatus, error) {
	var empty storage.MigrationStatus
	plans, err := readCatalogs()
	if err != nil {
		return empty, err
	}
	audited, err := s.auditCatalog(ctx, plans)
	if err != nil {
		return empty, err
	}
	if audited.Version != len(plans) {
		return empty, errors.New("MongoDB backup requires a fully migrated catalog")
	}
	session, err := s.db.Client().StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		return empty, probeError(ctx, "MongoDB backup snapshot session could not be started")
	}
	defer session.EndSession(ctx)
	ctx = mongo.NewSessionContext(ctx, session)
	ledger, captured, err := s.snapshotLedger(ctx, plans)
	if err != nil {
		return empty, err
	}
	if session.SnapshotTime().IsZero() || !slices.Equal(captured.History, audited.History) || !slices.Equal(captured.Attempts, audited.Attempts) {
		return empty, errors.New("MongoDB backup could not pin the audited migration ledger")
	}
	if err := s.writeCatalogSnapshot(ctx, dst, plans, ledger); err != nil {
		return empty, err
	}
	if capture != nil {
		if err := s.captureSnapshotGraphs(ctx, capture); err != nil {
			return empty, err
		}
	}
	return captured, nil
}

func (s *Store) snapshotLedger(ctx context.Context, plans []migrationCatalog) ([]bson.Raw, storage.MigrationStatus, error) {
	var empty storage.MigrationStatus
	cursor, err := s.db.Collection(ledgerCollection).Find(ctx, bson.D{},
		options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(len(plans)+1)))
	if err != nil {
		return nil, empty, probeError(ctx, "MongoDB backup could not read the snapshot ledger")
	}
	var raw []bson.Raw
	if err := cursor.All(ctx, &raw); err != nil {
		return nil, empty, probeError(ctx, "MongoDB backup could not decode the snapshot ledger")
	}
	rows := make([]ledgerRecord, len(raw))
	for i, doc := range raw {
		if err := bson.Unmarshal(doc, &rows[i]); err != nil {
			return nil, empty, errors.New("MongoDB backup snapshot has an invalid ledger record")
		}
	}
	status, err := inspectLedger(rows, plans)
	return raw, status, err
}

func (s *Store) writeCatalogSnapshot(ctx context.Context, dst io.Writer, plans []migrationCatalog, ledger []bson.Raw) error {
	archive := zip.NewWriter(dst)
	entry, err := archive.CreateHeader(&zip.FileHeader{Name: ledgerCollection + ".bson", Method: zip.Store})
	if err != nil {
		return err
	}
	for _, row := range ledger {
		if _, err := entry.Write(row); err != nil {
			return err
		}
	}
	for _, name := range catalogSnapshotCollections(plans) {
		entry, err := archive.CreateHeader(&zip.FileHeader{Name: name + ".bson", Method: zip.Store})
		if err != nil {
			return err
		}
		if err := s.writeSnapshotCollection(ctx, entry, name); err != nil {
			return err
		}
	}
	return archive.Close()
}

func catalogSnapshotCollections(plans []migrationCatalog) []string {
	var names []string
	for _, plan := range plans {
		for _, def := range plan.Collections {
			names = append(names, def.Name)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

func (s *Store) writeSnapshotCollection(ctx context.Context, dst io.Writer, name string) (err error) {
	cursor, err := s.db.Collection(name).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return probeError(ctx, fmt.Sprintf("MongoDB backup could not read collection %s", name))
	}
	defer func() { err = errors.Join(err, cursor.Close(ctx)) }()
	for cursor.Next(ctx) {
		if name == receiptCollection {
			if err := rejectPendingRetentionSnapshot(cursor.Current); err != nil {
				return err
			}
		}
		if _, err := dst.Write(cursor.Current); err != nil {
			return err
		}
	}
	if cursor.Err() != nil {
		return probeError(ctx, fmt.Sprintf("MongoDB backup could not finish reading collection %s", name))
	}
	return nil
}
