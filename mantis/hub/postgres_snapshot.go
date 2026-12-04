// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

const postgresSnapshotArchive = "mantis.pgdump"

var snapshotGraphBackupPath = regexp.MustCompile(`^graphs/repo_[0-9a-f]{64}/[0-9a-f]{64}\.json$`)

type postgresSnapshotSource interface {
	DumpSnapshotWithGraphs(context.Context, string, io.Writer, func([]storage.SnapshotFile) error) (storage.SnapshotManifest, error)
	OpenSnapshotGraph(context.Context, storage.SnapshotFile) (io.ReadCloser, error)
}

type postgresSnapshotTarget interface {
	CheckSnapshotTarget(context.Context) error
	CheckSnapshotKeys([]storage.SnapshotContentKey) error
	RestoreNativeSnapshot(context.Context, string, string, storage.SnapshotManifest, []storage.SnapshotFile) error
}

func BackupPostgres(ctx context.Context, schema postgresSnapshotSource, dsn, destination string) (storage.SnapshotManifest, error) {
	return newSnapshotDirectory(destination, func(directory string) (storage.SnapshotManifest, error) {
		archive, err := os.OpenFile(filepath.Join(directory, postgresSnapshotArchive), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return storage.SnapshotManifest{}, err
		}
		manifest, dumpErr := schema.DumpSnapshotWithGraphs(ctx, dsn, archive, func(graphs []storage.SnapshotFile) error {
			return copyPostgresBackupGraphs(ctx, schema, directory, graphs)
		})
		if err := errors.Join(dumpErr, archive.Sync(), archive.Close()); err != nil {
			return storage.SnapshotManifest{}, err
		}
		database, err := identifySnapshotFile(ctx, directory, postgresSnapshotArchive)
		if err != nil {
			return storage.SnapshotManifest{}, err
		}

		manifest.Format = snapshotFormat
		manifest.Files = append([]storage.SnapshotFile{database}, manifest.Files...)
		if err := writeSnapshotManifest(directory, manifest); err != nil {
			return storage.SnapshotManifest{}, err
		}
		return manifest, nil
	})
}

func copyPostgresBackupGraphs(ctx context.Context, schema postgresSnapshotSource, directory string, graphs []storage.SnapshotFile) error {
	for _, graph := range graphs {
		if !validSnapshotGraphMember(graph) {
			return errors.New("invalid PostgreSQL backup graph reference")
		}
		file, err := schema.OpenSnapshotGraph(ctx, graph)
		if err != nil {
			return err
		}
		if err := copySnapshotFile(ctx, directory, graph, file); err != nil {
			return err
		}
	}
	return nil
}

func validSnapshotGraphMember(file storage.SnapshotFile) bool {
	return snapshotGraphBackupPath.MatchString(file.Path) &&
		strings.HasSuffix(file.Path, "/"+file.SHA256+".json") && file.Size > 0 && file.Size <= 134217728+128
}

func RestorePostgresBundle(ctx context.Context, schema postgresSnapshotTarget, dsn, source, destination string) (storage.SnapshotManifest, error) {
	if err := schema.CheckSnapshotTarget(ctx); err != nil {
		return storage.SnapshotManifest{}, err
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer func() { _ = root.Close() }()
	manifest, files, err := readSnapshotManifest(root, "postgres", postgresSnapshotArchive)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	if err := schema.CheckSnapshotKeys(manifest.ContentKeys); err != nil {
		return storage.SnapshotManifest{}, err
	}
	graphs := make([]storage.SnapshotFile, 0, len(files)-1)
	for name, file := range files {
		if name != postgresSnapshotArchive {
			if !validSnapshotGraphMember(file) {
				return storage.SnapshotManifest{}, errors.New("invalid PostgreSQL backup graph member")
			}
			graphs = append(graphs, file)
		}
	}
	slices.SortFunc(graphs, func(a, b storage.SnapshotFile) int { return strings.Compare(a.Path, b.Path) })

	stage, err := os.MkdirTemp("", "mantis-postgres-restore-")
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer os.RemoveAll(stage)
	if err := copyFromSnapshot(ctx, root, stage, files[postgresSnapshotArchive]); err != nil {
		return storage.SnapshotManifest{}, err
	}
	if _, err := newSnapshotDirectory(destination, func(directory string) (storage.SnapshotManifest, error) {
		for _, graph := range graphs {
			if err := copyFromSnapshot(ctx, root, directory, graph); err != nil {
				return storage.SnapshotManifest{}, err
			}
		}
		return manifest, nil
	}); err != nil {
		return storage.SnapshotManifest{}, err
	}
	err = schema.RestoreNativeSnapshot(ctx, dsn, filepath.Join(stage, postgresSnapshotArchive), manifest, graphs)
	if err != nil {
		// The database outcome might be uncertain after a connection failure.
		// Keep verified graph assets until an operator checks the destination.
		return storage.SnapshotManifest{}, fmt.Errorf("PostgreSQL restore did not finish verification; prepared graph files are retained: %w", err)
	}
	return manifest, nil
}
