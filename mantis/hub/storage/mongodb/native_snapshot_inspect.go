// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

const maxNativeBSONDocument = 16 << 20

// InspectCatalogSnapshot validates the managed namespaces, ledger and BSON
// framing from an archive without connecting to a restoration target.
func InspectCatalogSnapshot(ctx context.Context, src io.ReaderAt, size int64) (storage.MigrationStatus, error) {
	return inspectCatalogSnapshot(ctx, src, size, nil)
}

// InspectCatalogSnapshotWithGraphs also returns the protected file references
// recorded in the database archive, including references from historical snapshots.
func InspectCatalogSnapshotWithGraphs(ctx context.Context, src io.ReaderAt, size int64) (storage.MigrationStatus, []storage.SnapshotFile, error) {
	var graphs []storage.SnapshotFile
	status, err := inspectCatalogSnapshot(ctx, src, size, func(name string, raw bson.Raw) error {
		if name != graphSnapshotCollection {
			return nil
		}
		file, err := archiveGraphFile(raw)
		if err == nil {
			graphs = append(graphs, file)
		}
		return err
	})
	if err != nil {
		return storage.MigrationStatus{}, nil, err
	}
	return status, graphs, nil
}

func archiveGraphFile(raw bson.Raw) (storage.SnapshotFile, error) {
	var row graphSnapshotDocument
	if err := bson.Unmarshal(raw, &row); err != nil {
		return storage.SnapshotFile{}, err
	}
	if err := validateGraphSnapshot(row.ID, row); err != nil {
		return storage.SnapshotFile{}, err
	}
	return snapshotGraphFile(row), nil
}

func inspectCatalogSnapshot(ctx context.Context, src io.ReaderAt, size int64, visit func(string, bson.Raw) error) (storage.MigrationStatus, error) {
	var empty storage.MigrationStatus
	plans, err := readCatalogs()
	if err != nil {
		return empty, err
	}
	archive, err := zip.NewReader(src, size)
	if err != nil {
		return empty, fmt.Errorf("invalid MongoDB catalog archive: %w", err)
	}
	files := make(map[string]*zip.File, len(archive.File))
	for _, member := range archive.File {
		if !member.Mode().IsRegular() || member.Method != zip.Store || files[member.Name] != nil {
			return empty, errors.New("MongoDB catalog archive has an invalid or duplicate member")
		}
		files[member.Name] = member
	}
	status, err := inspectArchivedLedger(ctx, files[ledgerCollection+".bson"], plans)
	if err != nil {
		return empty, err
	}
	names := catalogSnapshotCollections(plans[:status.Version])
	if len(files) != len(names)+1 {
		return empty, errors.New("MongoDB catalog archive does not have the exact managed collection set")
	}
	for _, name := range names {
		inspect := func(raw bson.Raw) error {
			if name == receiptCollection {
				if err := rejectPendingRetentionSnapshot(raw); err != nil {
					return err
				}
			}
			if visit == nil {
				return nil
			}
			return visit(name, raw)
		}
		if err := walkSnapshotDocuments(ctx, files[name+".bson"], inspect); err != nil {
			return empty, fmt.Errorf("MongoDB catalog archive has an invalid collection %s: %w", name, err)
		}
	}
	return status, nil
}

func inspectArchivedLedger(ctx context.Context, file *zip.File, plans []migrationCatalog) (storage.MigrationStatus, error) {
	var rows []ledgerRecord
	err := walkSnapshotDocuments(ctx, file, func(raw bson.Raw) error {
		var row ledgerRecord
		if len(rows) == len(plans) || bson.Unmarshal(raw, &row) != nil {
			return errors.New("MongoDB catalog archive contains an invalid ledger record")
		}
		rows = append(rows, row)
		return nil
	})
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	status, err := inspectLedger(rows, plans)
	if err != nil {
		return storage.MigrationStatus{}, err
	}
	if status.Version == 0 || status.Version != len(rows) {
		return storage.MigrationStatus{}, errors.New("MongoDB catalog archive ledger has no complete source version")
	}
	return status, nil
}

func walkSnapshotDocuments(ctx context.Context, file *zip.File, apply func(bson.Raw) error) (err error) {
	if file == nil {
		return errors.New("missing BSON member")
	}
	input, err := file.Open()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, input.Close()) }()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var prefix [4]byte
		if _, err := io.ReadFull(input, prefix[:]); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
		size := binary.LittleEndian.Uint32(prefix[:])
		if size < 5 || size > maxNativeBSONDocument {
			return errors.New("invalid BSON document size")
		}
		raw := make(bson.Raw, int(size))
		copy(raw, prefix[:])
		if _, err := io.ReadFull(input, raw[len(prefix):]); err != nil {
			return err
		}
		if err := raw.Validate(); err != nil {
			return err
		}
		if apply != nil {
			if err := apply(raw); err != nil {
				return err
			}
		}
	}
}
