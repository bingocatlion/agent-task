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
	"mantis.local/mantis/hub/storage/graphblob"
	"mantis.local/mantis/hub/storage/scylladb"
)

func openScyllaTenantStore(ctx context.Context) (*scylladb.TenantStore, error) {
	config, err := loadScyllaConfig()
	if err != nil {
		return nil, err
	}
	return scylladb.OpenTenants(ctx, config)
}

func openScyllaSnapshotStore(ctx context.Context) (*scylladb.TenantStore, error) {
	blobPath := os.Getenv("MANTIS_GRAPH_BLOB_DIR")
	keyPath := os.Getenv("MANTIS_CONTENT_KEY_FILE")
	if blobPath == "" && keyPath == "" {
		return openScyllaTenantStore(ctx)
	}
	if keyPath == "" {
		return nil, errors.New("set MANTIS_CONTENT_KEY_FILE for the ScyllaDB backup's graph objects")
	}
	keys, err := storage.LoadContentKeys(keyPath)
	if err != nil {
		return nil, err
	}
	config, err := loadScyllaConfig()
	if err != nil {
		return nil, err
	}
	if blobPath == "" {
		return scylladb.OpenTenantsWithContentKeys(ctx, config, keys)
	}
	return scylladb.OpenTenantsWithGraphStorage(ctx, config, graphblob.Local{Directory: blobPath}, keys)
}

func flagGiven(flags *flag.FlagSet, name string) bool {
	present := false
	flags.Visit(func(f *flag.Flag) { present = present || f.Name == name })
	return present
}

func scyllaBackupKeys(path string) (*storage.ContentKeyring, error) {
	if path == "" {
		path = os.Getenv("MANTIS_SCYLLADB_BACKUP_KEY_FILE")
	}
	if path == "" {
		return nil, errors.New("set MANTIS_SCYLLADB_BACKUP_KEY_FILE or -backup-key-file")
	}
	return storage.LoadContentKeys(path)
}

func backupScyllaDatabase(ctx context.Context, tenant, operation, keyFile, directory string) (storage.SnapshotManifest, error) {
	if !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(operation) {
		return storage.SnapshotManifest{}, errors.New("ScyllaDB db-backup requires valid -tenant and -operation")
	}
	keys, err := scyllaBackupKeys(keyFile)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	store, err := openScyllaSnapshotStore(ctx)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer store.Close()
	return hub.BackupScyllaBundle(ctx, store, keys, tenant, operation, directory)
}

func restoreScyllaDatabase(ctx context.Context, tenant, keyFile, directory string) error {
	if !storage.ValidRuntimeIdentifier(tenant) {
		return errors.New("ScyllaDB db-restore requires a valid -tenant")
	}
	keys, err := scyllaBackupKeys(keyFile)
	if err != nil {
		return err
	}
	manifest, archive, err := hub.LoadScyllaBackup(ctx, keys, tenant, directory)
	if err != nil {
		return err
	}
	store, err := openScyllaSnapshotStore(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	if _, err := store.RestoreTenantArchive(ctx, archive); err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(manifest)
}

func databaseScyllaFreeze(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("db-scylla-freeze", flag.ContinueOnError)
	tenant := flags.String("tenant", "", "Tenant whose freeze to inspect")
	operation := flags.String("operation", "", "Freeze operation to release")
	generation := flags.Int64("generation", 0, "Exact freeze generation to release")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || !storage.ValidRuntimeIdentifier(*tenant) {
		return errors.New("db-scylla-freeze requires a valid -tenant")
	}
	thaw := flagGiven(flags, "operation") || flagGiven(flags, "generation")
	if thaw && (!storage.ValidRuntimeIdentifier(*operation) || *generation < 1) {
		return errors.New("ScyllaDB thaw requires a valid -operation and positive -generation")
	}
	store, err := openScyllaTenantStore(ctx)
	if err != nil {
		return err
	}
	defer store.Close()
	if thaw {
		return store.EndTenantWriteFreezeByID(ctx, *tenant, *operation, *generation)
	}
	freeze, err := store.CurrentTenantWriteFreeze(ctx, *tenant)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(freeze)
}
