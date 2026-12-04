// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

const (
	scyllaSnapshotArchive = "tenant.archive"
	scyllaSnapshotScope   = "mantis/scylladb/backup/v1"
	maxScyllaArchiveBytes = 1 << 30
)

var ErrScyllaBackupIntegrity = errors.New("ScyllaDB backup bundle integrity check failed")

type scyllaArchiveExporter interface {
	BeginTenantWriteFreeze(context.Context, string, string) (scylladb.TenantPin, error)
	ExportFrozenTenantArchive(context.Context, scylladb.TenantPin) (scylladb.TenantArchive, error)
}

// BackupScyllaBundle writes an encrypted tenant archive to a new directory.
// It keeps the source frozen for verification and an explicit generation-matched thaw.
func BackupScyllaBundle(ctx context.Context, source scyllaArchiveExporter, keys *storage.ContentKeyring, tenant, operation, destination string) (storage.SnapshotManifest, error) {
	if keys == nil || !storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(operation) {
		return storage.SnapshotManifest{}, errors.New("ScyllaDB backup requires a tenant, freeze operation and backup keyring")
	}
	return newSnapshotDirectory(destination, func(directory string) (storage.SnapshotManifest, error) {
		var empty storage.SnapshotManifest
		freeze, err := source.BeginTenantWriteFreeze(ctx, tenant, operation)
		if err != nil {
			return empty, err
		}
		archive, err := source.ExportFrozenTenantArchive(ctx, freeze)
		if err != nil {
			return empty, err
		}
		if archive.Tenant != tenant || archive.CatalogVersion < 1 {
			return empty, ErrScyllaBackupIntegrity
		}
		tag, err := keys.VerificationTag(keys.ActiveID(), scyllaSnapshotScope+"/"+tenant)
		if err != nil {
			return empty, err
		}
		manifest := storage.SnapshotManifest{Format: snapshotFormat, Engine: "scylladb", SchemaVersion: archive.CatalogVersion,
			CreatedAt: time.Now().UTC(), ContentKeys: []storage.SnapshotContentKey{{Tenant: tenant, ID: keys.ActiveID(), Tag: hex.EncodeToString(tag)}}}
		binding, err := scyllaSnapshotBinding(manifest)
		if err != nil {
			return empty, err
		}
		raw, err := json.Marshal(archive)
		if err != nil {
			return empty, err
		}
		if len(raw) >= maxScyllaArchiveBytes {
			return empty, errors.New("ScyllaDB archive exceeds the 1 GiB envelope limit")
		}
		sealed, err := keys.Seal(scyllaSnapshotScope, tenant, binding, raw)
		if err != nil {
			return empty, err
		}
		if len(sealed) > maxScyllaArchiveBytes {
			return empty, errors.New("ScyllaDB archive exceeds the 1 GiB envelope limit")
		}
		member, err := writeScyllaArchive(ctx, directory, sealed)
		if err != nil {
			return empty, err
		}
		manifest.Files = []storage.SnapshotFile{member}
		if err := writeSnapshotManifest(directory, manifest); err != nil {
			return empty, err
		}
		return manifest, nil
	})
}

func scyllaSnapshotBinding(manifest storage.SnapshotManifest) ([]byte, error) {
	// The file digest is derived from the envelope and verified separately.
	manifest.Files = nil
	return json.Marshal(manifest)
}

func writeScyllaArchive(ctx context.Context, directory string, sealed []byte) (storage.SnapshotFile, error) {
	if err := ctx.Err(); err != nil {
		return storage.SnapshotFile{}, err
	}
	file, err := os.OpenFile(filepath.Join(directory, scyllaSnapshotArchive), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return storage.SnapshotFile{}, err
	}
	_, writeErr := file.Write(sealed)
	if err := errors.Join(writeErr, file.Sync(), file.Close()); err != nil {
		return storage.SnapshotFile{}, err
	}
	digest := sha256.Sum256(sealed)
	return storage.SnapshotFile{Path: scyllaSnapshotArchive, Size: int64(len(sealed)), SHA256: hex.EncodeToString(digest[:])}, nil
}

// LoadScyllaBackup authenticates the bundle for the requested tenant before
// the native store independently verifies and restores the archive graph.
func LoadScyllaBackup(ctx context.Context, keys *storage.ContentKeyring, tenant, directory string) (storage.SnapshotManifest, scylladb.TenantArchive, error) {
	var empty storage.SnapshotManifest
	var blank scylladb.TenantArchive
	if keys == nil || !storage.ValidRuntimeIdentifier(tenant) {
		return empty, blank, errors.New("ScyllaDB restore requires a tenant and backup keyring")
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return empty, blank, err
	}
	defer func() { _ = root.Close() }()
	manifest, files, err := readSnapshotManifest(root, "scylladb", scyllaSnapshotArchive)
	if err != nil {
		return empty, blank, err
	}
	member := files[scyllaSnapshotArchive]
	if len(files) != 1 || len(manifest.ContentKeys) != 1 || manifest.ContentKeys[0].Tenant != tenant || member.Size > maxScyllaArchiveBytes {
		return empty, blank, ErrScyllaBackupIntegrity
	}
	key := manifest.ContentKeys[0]
	tag, err := keys.VerificationTag(key.ID, scyllaSnapshotScope+"/"+tenant)
	if err != nil || key.Tag != hex.EncodeToString(tag) {
		return empty, blank, errors.Join(ErrScyllaBackupIntegrity, err)
	}
	sealed, err := readScyllaArchive(ctx, root, member)
	if err != nil {
		return empty, blank, err
	}
	envelopeID, err := storage.ContentEnvelopeKeyID(sealed)
	if err != nil || envelopeID != key.ID {
		return empty, blank, errors.Join(ErrScyllaBackupIntegrity, err)
	}
	binding, err := scyllaSnapshotBinding(manifest)
	if err != nil {
		return empty, blank, err
	}
	raw, err := keys.Open(scyllaSnapshotScope, tenant, binding, sealed)
	if err != nil {
		return empty, blank, errors.Join(ErrScyllaBackupIntegrity, err)
	}
	var archive scylladb.TenantArchive
	if err := json.Unmarshal(raw, &archive); err != nil || archive.Tenant != tenant || archive.CatalogVersion != manifest.SchemaVersion {
		return empty, blank, errors.Join(ErrScyllaBackupIntegrity, err)
	}
	return manifest, archive, nil
}

func readScyllaArchive(ctx context.Context, root *os.Root, member storage.SnapshotFile) ([]byte, error) {
	file, err := openSnapshotMember(root, scyllaSnapshotArchive)
	if err != nil {
		return nil, err
	}
	defer func() { _ = file.Close() }()
	sealed, err := io.ReadAll(io.LimitReader(snapshotReader{ctx, file}, member.Size+1))
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(sealed)
	if int64(len(sealed)) != member.Size || hex.EncodeToString(digest[:]) != member.SHA256 {
		return nil, ErrScyllaBackupIntegrity
	}
	return sealed, nil
}
