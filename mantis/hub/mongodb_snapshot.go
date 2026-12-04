// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bufio"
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
)

const (
	mongoSnapshotArchive = "mantis.bson.zip.aead"
	mongoSnapshotProof   = "manifest.auth"
	mongoManifestScope   = "mantis/mongodb/backup/manifest/v1"
	mongoBackupSubject   = "catalog"
)

type mongoSnapshotSource interface {
	DumpCatalogSnapshotWithGraphs(context.Context, io.Writer, func(storage.SnapshotFile, io.Reader) error) (storage.MigrationStatus, error)
}

type mongoSnapshotInspector func(context.Context, io.ReaderAt, int64) (storage.MigrationStatus, []storage.SnapshotFile, error)

// MongoRestoreArchive exposes only authenticated, privately staged files.
// The archive and graph readers are valid only during the restore callback.
type MongoRestoreArchive struct {
	Catalog     io.ReaderAt
	CatalogSize int64
	Graphs      []storage.SnapshotFile
	OpenGraph   func(storage.SnapshotFile) (io.ReadCloser, error)
}

// BackupMongoBundle archives the encrypted database and its published graph objects.
func BackupMongoBundle(ctx context.Context, source mongoSnapshotSource, keys *storage.ContentKeyring, destination string) (storage.SnapshotManifest, error) {
	var empty storage.SnapshotManifest
	if keys == nil {
		return empty, errors.New("MongoDB backup requires an independent backup keyring")
	}
	return newSnapshotDirectory(destination, func(directory string) (storage.SnapshotManifest, error) {
		archive, err := os.OpenFile(filepath.Join(directory, mongoSnapshotArchive), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return empty, err
		}
		sealer := &mongoSnapshotSealer{ctx: ctx, dst: archive, keys: keys}
		buffer := bufio.NewWriterSize(sealer, mongoSnapshotChunk)
		var files []storage.SnapshotFile
		status, dumpErr := source.DumpCatalogSnapshotWithGraphs(ctx, buffer, func(member storage.SnapshotFile, data io.Reader) error {
			if !validSnapshotGraphMember(member) {
				return errors.New("invalid MongoDB snapshot graph reference")
			}
			if err := copySnapshotFile(ctx, directory, member, io.NopCloser(data)); err != nil {
				return err
			}
			files = append(files, member)
			return nil
		})
		if dumpErr != nil {
			return empty, errors.Join(dumpErr, archive.Close())
		}
		if err := errors.Join(buffer.Flush(), archive.Sync(), archive.Close()); err != nil {
			return empty, err
		}
		file, err := identifySnapshotFile(ctx, directory, mongoSnapshotArchive)
		if err != nil {
			return empty, err
		}
		manifest := storage.SnapshotManifest{Format: snapshotFormat, Engine: "mongodb", SchemaVersion: status.Version,
			CreatedAt: time.Now().UTC(), Files: append([]storage.SnapshotFile{file}, files...)}
		if err := writeMongoSnapshotProof(directory, keys, manifest); err != nil {
			return empty, err
		}
		return manifest, writeSnapshotManifest(directory, manifest)
	})
}

// VerifyMongoBackup authenticates every member and checks the BSON archive
// and graph-reference set without opening a target database.
func VerifyMongoBackup(ctx context.Context, keys *storage.ContentKeyring, source string,
	inspect mongoSnapshotInspector) (storage.SnapshotManifest, error) {
	return verifyMongoBackup(ctx, keys, source, inspect, nil)
}

// OpenMongoBackupGraph opens a regular member of a verified MongoDB backup.
// The graph reader verifies the member against its authenticated BSON reference.
func OpenMongoBackupGraph(ctx context.Context, source string, member storage.SnapshotFile) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validSnapshotGraphMember(member) {
		return nil, errors.New("invalid MongoDB backup graph reference")
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return openSnapshotMember(root, member.Path)
}

// RestoreMongoBundle verifies the whole bundle before allowing the caller to
// open the target database or the target object directory.
func RestoreMongoBundle(ctx context.Context, keys *storage.ContentKeyring, source string,
	inspect mongoSnapshotInspector, restore func(MongoRestoreArchive) error) (storage.SnapshotManifest, error) {
	return verifyMongoBackup(ctx, keys, source, inspect, restore)
}

func verifyMongoBackup(ctx context.Context, keys *storage.ContentKeyring, source string,
	inspect mongoSnapshotInspector, restore func(MongoRestoreArchive) error) (storage.SnapshotManifest, error) {
	var empty storage.SnapshotManifest
	if keys == nil {
		return empty, errors.New("MongoDB backup verification requires a backup keyring")
	}
	root, err := os.OpenRoot(source)
	if err != nil {
		return empty, err
	}
	defer func() { _ = root.Close() }()
	manifest, files, err := readSnapshotManifest(root, "mongodb", mongoSnapshotArchive)
	if err != nil {
		return empty, err
	}
	if err := verifyMongoSnapshotProof(root, keys, manifest); err != nil {
		return empty, err
	}
	stage, err := os.MkdirTemp("", "mantis-mongo-archive-")
	if err != nil {
		return empty, err
	}
	defer os.RemoveAll(stage)
	catalog, err := os.OpenFile(filepath.Join(stage, "catalog"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return empty, err
	}
	defer func() { _ = catalog.Close() }()
	if err := verifyMongoSnapshotMember(ctx, root, files[mongoSnapshotArchive], func(src io.Reader) error {
		return decryptMongoSnapshot(ctx, keys, catalog, src)
	}); err != nil {
		return empty, err
	}
	info, err := catalog.Stat()
	if err != nil {
		return empty, err
	}
	status, graphs, err := inspect(ctx, catalog, info.Size())
	if err != nil {
		return empty, err
	}
	if status.Version != manifest.SchemaVersion || len(graphs)+1 != len(files) {
		return empty, errors.New("MongoDB backup manifest differs from the database archive")
	}
	for _, member := range graphs {
		if !validSnapshotGraphMember(member) || files[member.Path] != member {
			return empty, errors.New("MongoDB backup manifest differs from the published graph references")
		}
		if err := prepareMongoBackupGraph(ctx, root, stage, member, restore != nil); err != nil {
			return empty, err
		}
		delete(files, member.Path)
	}
	if restore != nil {
		objects, err := os.OpenRoot(stage)
		if err != nil {
			return empty, err
		}
		defer func() { _ = objects.Close() }()
		if err := restore(MongoRestoreArchive{Catalog: catalog, CatalogSize: info.Size(), Graphs: graphs, OpenGraph: func(member storage.SnapshotFile) (io.ReadCloser, error) {
			if !validSnapshotGraphMember(member) {
				return nil, errors.New("invalid MongoDB restore graph reference")
			}
			return openSnapshotMember(objects, member.Path)
		}}); err != nil {
			return empty, err
		}
	}
	return manifest, nil
}

func prepareMongoBackupGraph(ctx context.Context, root *os.Root, stage string, member storage.SnapshotFile, persist bool) error {
	if persist {
		file, err := openSnapshotMember(root, member.Path)
		if err != nil {
			return err
		}
		return copySnapshotFile(ctx, stage, member, file)
	}
	return verifyMongoSnapshotMember(ctx, root, member, func(src io.Reader) error {
		_, err := io.Copy(io.Discard, src)
		return err
	})
}

func writeMongoSnapshotProof(directory string, keys *storage.ContentKeyring, manifest storage.SnapshotManifest) error {
	binding, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	proof, err := keys.Seal(mongoManifestScope, mongoBackupSubject, binding, nil)
	if err != nil {
		return err
	}
	out, err := os.OpenFile(filepath.Join(directory, mongoSnapshotProof), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = out.Write(proof)
	return errors.Join(err, out.Sync(), out.Close())
}

func verifyMongoSnapshotProof(root *os.Root, keys *storage.ContentKeyring, manifest storage.SnapshotManifest) error {
	binding, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	file, err := openSnapshotMember(root, mongoSnapshotProof)
	if err != nil {
		return err
	}
	proof, readErr := io.ReadAll(io.LimitReader(file, 257))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return err
	}
	payload, err := keys.Open(mongoManifestScope, mongoBackupSubject, binding, proof)
	if err != nil || len(payload) != 0 || len(proof) > 256 {
		return errors.New("MongoDB backup manifest authentication failed")
	}
	return nil
}

func verifyMongoSnapshotMember(ctx context.Context, root *os.Root, member storage.SnapshotFile, consume func(io.Reader) error) (err error) {
	file, err := openSnapshotMember(root, member.Path)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	digest := sha256.New()
	expected := &io.LimitedReader{R: snapshotReader{ctx, file}, N: member.Size}
	if err := consume(io.TeeReader(expected, digest)); err != nil {
		return err
	}
	var extra [1]byte
	n, tailErr := file.Read(extra[:])
	if expected.N != 0 || n != 0 || !errors.Is(tailErr, io.EOF) || hex.EncodeToString(digest.Sum(nil)) != member.SHA256 {
		return errors.New("MongoDB backup member does not match its authenticated size and SHA-256")
	}
	return nil
}
