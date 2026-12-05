// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/mongodb"
)

func backupMongoDatabase(ctx context.Context, flags *flag.FlagSet, keyFile, output string) (storage.SnapshotManifest, error) {
	keys, err := mongoBackupKeys(keyFile)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	store, err := openMongoSchema(ctx, flags, mongodb.Options{ContentKeyFile: os.Getenv("MANTIS_CONTENT_KEY_FILE"),
		GraphBlobDir: os.Getenv("MANTIS_GRAPH_BLOB_DIR")})
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	manifest, backupErr := hub.BackupMongoBundle(ctx, store, keys, output)
	return manifest, errors.Join(backupErr, (mongoDatabaseCloser{store}).Close())
}

func mongoBackupKeys(keyFile string) (*storage.ContentKeyring, error) {
	if keyFile == "" {
		keyFile = os.Getenv("MANTIS_MONGODB_BACKUP_KEY_FILE")
	}
	if keyFile == "" {
		return nil, errors.New("set MANTIS_MONGODB_BACKUP_KEY_FILE or -backup-key-file")
	}
	return storage.LoadContentKeys(keyFile)
}

func restoreMongoDatabase(ctx context.Context, flags *flag.FlagSet, keyFile, directory string) error {
	keys, err := mongoBackupKeys(keyFile)
	if err != nil {
		return err
	}
	options := mongodb.Options{ContentKeyFile: os.Getenv("MANTIS_CONTENT_KEY_FILE"), GraphBlobDir: os.Getenv("MANTIS_GRAPH_BLOB_DIR")}
	var contentKeys *storage.ContentKeyring
	if options.ContentKeyFile != "" {
		contentKeys, err = storage.LoadContentKeys(options.ContentKeyFile)
		if err != nil {
			return err
		}
	}
	manifest, err := hub.RestoreMongoBundle(ctx, keys, directory, mongodb.InspectCatalogSnapshotWithGraphs,
		func(archive hub.MongoRestoreArchive) (err error) {
			if len(archive.Graphs) != 0 && options.GraphBlobDir == "" {
				return errors.New("set MANTIS_GRAPH_BLOB_DIR for the MongoDB backup's graph objects")
			}
			if err := mongodb.CheckCatalogRestoreContent(ctx, archive.Catalog, archive.CatalogSize, contentKeys, archive.OpenGraph); err != nil {
				return err
			}
			store, err := openMongoSchema(ctx, flags, options)
			if err != nil {
				return err
			}
			defer func() { err = errors.Join(err, (mongoDatabaseCloser{store}).Close()) }()
			_, err = store.RestoreCatalogSnapshot(ctx, archive.Catalog, archive.CatalogSize,
				func(ctx context.Context, _ []storage.SnapshotFile) error {
					return store.RestoreCatalogGraphObjects(ctx, archive.Catalog, archive.CatalogSize, archive.OpenGraph)
				})
			if err != nil {
				return err
			}
			return store.CheckRestoredCatalogGraphs(ctx, archive.Catalog, archive.CatalogSize)
		})
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(manifest)
}
