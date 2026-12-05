// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const mongoRestoreState = "restoring"

// RestoreCatalogSnapshot restores a validated archive into an empty database.
// A durable reservation blocks Hub startup until the original ledger is published.
// stageGraphs must finish preparing all archived graph objects before publication.
func (s *Store) RestoreCatalogSnapshot(ctx context.Context, src io.ReaderAt, size int64,
	stageGraphs func(context.Context, []storage.SnapshotFile) error) (storage.MigrationStatus, error) {
	var empty storage.MigrationStatus
	status, graphs, err := InspectCatalogSnapshotWithGraphs(ctx, src, size)
	if err != nil {
		return empty, err
	}
	if len(graphs) > 0 && stageGraphs == nil {
		return empty, errors.New("MongoDB restore requires the archived graph objects before publication")
	}
	plans, err := readCatalogs()
	if err != nil {
		return empty, err
	}
	archive, err := zip.NewReader(src, size)
	if err != nil {
		return empty, err
	}
	archiveID, err := fingerprintRestoreArchive(ctx, src, size)
	if err != nil {
		return empty, err
	}
	complete, err := s.reserveCatalogRestore(ctx, plans[0].Ledger, archiveID)
	if err != nil {
		return empty, err
	}
	if complete {
		return s.Audit(ctx)
	}
	plans = plans[:status.Version]
	for _, plan := range plans {
		if err := s.checkCatalog(ctx, plan, true); err != nil {
			return empty, err
		}
	}
	files := make(map[string]*zip.File, len(archive.File))
	for _, entry := range archive.File {
		files[entry.Name] = entry
	}
	counts := make(map[string]int64)
	for _, name := range catalogSnapshotCollections(plans) {
		count, err := s.stageRestoreCollection(ctx, archiveID, name, files[name+".bson"])
		if err != nil {
			return empty, fmt.Errorf("MongoDB restore collection %s: %w", name, err)
		}
		counts[name] = count
	}
	if stageGraphs != nil {
		if err := stageGraphs(ctx, graphs); err != nil {
			return empty, err
		}
	}
	if err := s.publishCatalogRestore(ctx, archiveID, counts, files[ledgerCollection+".bson"]); err != nil {
		return empty, err
	}
	return s.Audit(ctx)
}

func fingerprintRestoreArchive(ctx context.Context, src io.ReaderAt, size int64) (string, error) {
	reader := io.NewSectionReader(src, 0, size)
	digest := sha256.New()
	for remaining := size; remaining > 0; {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		copied, err := io.CopyN(digest, reader, min(remaining, 4<<20))
		if err != nil {
			return "", err
		}
		remaining -= copied
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

type catalogRestoreRecord struct {
	Version  int              `bson:"_id"`
	State    string           `bson:"state"`
	Archive  string           `bson:"restore_archive"`
	Progress map[string]int64 `bson:"restore_progress"`
}

func (s *Store) reserveCatalogRestore(ctx context.Context, definition collectionDefinition, archive string) (bool, error) {
	ledger := s.db.Collection(ledgerCollection)
	filter := bson.D{{Key: "_id", Value: 1}}
	var row catalogRestoreRecord
	err := ledger.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "_id", Value: 1}})).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		names, listErr := s.db.ListCollectionNames(ctx, bson.D{})
		if listErr != nil {
			return false, listErr
		}
		if len(names) > 1 || (len(names) == 1 && names[0] != ledgerCollection) {
			return false, errors.New("MongoDB restore requires an empty target database")
		}
		if err := s.ensureCollection(ctx, definition, true); err != nil {
			return false, err
		}
		// Reserving version 1 competes with first startup and other restores
		// on the same unique ledger key.
		_, insertErr := ledger.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "state", Value: mongoRestoreState},
			{Key: "sha256", Value: archive}, {Key: "restore_archive", Value: archive},
			{Key: "prepared_at", Value: time.Now().UTC()}, {Key: "restore_progress", Value: bson.D{}}})
		if !mongo.IsDuplicateKeyError(insertErr) {
			return false, insertErr
		}
		err = ledger.FindOne(ctx, filter).Decode(&row)
	}
	if err != nil {
		return false, err
	}
	if row.Version != 1 || row.Archive != archive || (row.State != mongoRestoreState && row.State != appliedState) {
		return false, errors.New("MongoDB target already contains a catalog or is reserved by another backup")
	}
	return row.State == appliedState, nil
}

func restoreReservationFilter(archive string) bson.D {
	return bson.D{{Key: "_id", Value: 1}, {Key: "state", Value: mongoRestoreState}, {Key: "restore_archive", Value: archive}}
}

// lockCatalogRestore serializes each batch with publication and other operators
// retrying the same archive. It must run inside the write transaction.
func (s *Store) lockCatalogRestore(ctx context.Context, archive string) (catalogRestoreRecord, error) {
	var row catalogRestoreRecord
	err := s.db.Collection(ledgerCollection).FindOneAndUpdate(ctx, restoreReservationFilter(archive),
		bson.D{{Key: "$inc", Value: bson.D{{Key: "restore_fence", Value: 1}}}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return row, fault("CONFLICT", "The MongoDB restore reservation is no longer active. Audit the target and retry the original archive.")
	}
	return row, err
}

func (s *Store) stageRestoreCollection(ctx context.Context, archive, name string, file *zip.File) (int64, error) {
	const maxBatchBytes = 8 << 20
	const maxBatchRows = 128
	var offset int64
	var rows []bson.Raw
	var batchBytes int
	flush := func() error {
		if len(rows) == 0 {
			return nil
		}
		if err := s.stageRestoreBatch(ctx, archive, name, offset, rows); err != nil {
			return err
		}
		offset += int64(len(rows))
		clear(rows)
		rows, batchBytes = rows[:0], 0
		return nil
	}
	if err := walkSnapshotDocuments(ctx, file, func(raw bson.Raw) error {
		if raw.Lookup("_id").IsZero() {
			return errors.New("archived BSON document is missing its original _id")
		}
		if batchBytes+len(raw) > maxBatchBytes || len(rows) == maxBatchRows {
			if err := flush(); err != nil {
				return err
			}
		}
		rows = append(rows, raw)
		batchBytes += len(raw)
		return nil
	}); err != nil {
		return 0, err
	}
	if err := flush(); err != nil {
		return 0, err
	}
	count, err := s.db.Collection(name).CountDocuments(ctx, bson.D{}, options.Count().SetHint("_id_"))
	if err != nil {
		return 0, err
	}
	if count != offset {
		return 0, errors.New("target collection count does not match the restored archive")
	}
	return offset, nil
}

func (s *Store) stageRestoreBatch(ctx context.Context, archive, name string, offset int64, rows []bson.Raw) error {
	_, err := runTransaction(ctx, s.db.Client(), archive, func(ctx context.Context) (bool, error) {
		marker, err := s.lockCatalogRestore(ctx, archive)
		if err != nil {
			return false, err
		}
		end := offset + int64(len(rows))
		if marker.Progress[name] >= end {
			return true, nil
		}
		if marker.Progress[name] != offset {
			return false, fault("CONFLICT", "MongoDB restore progress does not match the archived batch boundary.")
		}
		if _, err := s.db.Collection(name).InsertMany(ctx, rows); err != nil {
			return false, err
		}
		_, err = s.db.Collection(ledgerCollection).UpdateOne(ctx, restoreReservationFilter(archive),
			bson.D{{Key: "$set", Value: bson.D{{Key: "restore_progress." + name, Value: end}}}})
		return err == nil, err
	})
	return err
}

func (s *Store) publishCatalogRestore(ctx context.Context, archive string, counts map[string]int64, file *zip.File) error {
	var rows []bson.Raw
	if err := walkSnapshotDocuments(ctx, file, func(raw bson.Raw) error {
		rows = append(rows, raw)
		return nil
	}); err != nil {
		return err
	}
	if len(rows) == 0 {
		return errors.New("MongoDB restore archive has no migration ledger")
	}
	first, err := markPublishedRestore(rows[0], archive)
	if err != nil {
		return err
	}
	_, err = runTransaction(ctx, s.db.Client(), archive, func(ctx context.Context) (bool, error) {
		marker, err := s.lockCatalogRestore(ctx, archive)
		if err != nil {
			return false, err
		}
		for name, count := range counts {
			if marker.Progress[name] != count {
				return false, fault("CONFLICT", "MongoDB restore cannot publish a catalog with incomplete collections.")
			}
		}
		if counts[mongoReturnActivationCollection] != 0 {
			if err := s.fenceRestoredMongoReturn(ctx, counts[mongoReturnActivationCollection]); err != nil {
				return false, err
			}
		}
		ledger := s.db.Collection(ledgerCollection)
		if _, err := ledger.ReplaceOne(ctx, restoreReservationFilter(archive), first); err != nil {
			return false, err
		}
		if len(rows) > 1 {
			if _, err := ledger.InsertMany(ctx, rows[1:]); err != nil {
				return false, err
			}
		}
		return true, nil
	})
	return err
}

func markPublishedRestore(first bson.Raw, archive string) (bson.D, error) {
	elements, err := first.Elements()
	if err != nil {
		return nil, err
	}
	marked := make(bson.D, 0, len(elements)+1)
	for _, element := range elements {
		if element.Key() != "restore_archive" {
			marked = append(marked, bson.E{Key: element.Key(), Value: element.Value()})
		}
	}
	return append(marked, bson.E{Key: "restore_archive", Value: archive}), nil
}

// Native restore assigns a new collection UUID. An imported activation is
// an audit receipt only, so an open lane must be fenced before the ledger publishes.
func (s *Store) fenceRestoredMongoReturn(ctx context.Context, count int64) error {
	active, err := s.readMongoReturnActivation(ctx)
	if err != nil {
		return err
	}
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return err
	}
	if count != 1 || active == nil || gate.Reservation == nil || *gate.Reservation != active.Reservation {
		return errors.New("MongoDB restored activation has no consistent reservation")
	}
	prior, err := s.tenantWriteState(ctx, active.Reservation.Tenant)
	if err != nil {
		return err
	}
	if prior.Epoch < active.WriteEpoch {
		return errors.New("MongoDB restored activation has an invalid write epoch")
	}
	if prior.Phase != tenantWriteOpen {
		return nil
	}
	next := prior
	next.Phase, next.Operation, next.LastCancelled = tenantWriteSealed, active.Reservation.ReturnID, ""
	return s.applyTenantWriteTransition(ctx, prior, next)
}
