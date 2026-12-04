package hub

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const snapshotFormat = "mantis-hub-backup-v1"
const snapshotDatabase = "mantis.db"
const snapshotManifest = "manifest.json"
const graphSnapshotSchema = 17

// SQLite migration 020 introduced the table that holds pending retention batches.
const snapshotCommandReceiptSchema = 20

var _ storage.SnapshotExporter = (*Store)(nil)

type snapshotGraph struct {
	repo string
	file storage.SnapshotFile
}

type sqliteSnapshot struct {
	version int
	graphs  []snapshotGraph
	cutover *storage.SnapshotCutover
}

func (s *Store) Backup(ctx context.Context, destination string) (storage.SnapshotManifest, error) {
	return withGraphMaintenance(ctx, s, func() (storage.SnapshotManifest, error) {
		return s.backupSQLite(ctx, destination)
	})
}

func (s *Store) backupSQLite(ctx context.Context, destination string) (storage.SnapshotManifest, error) {
	return newSnapshotDirectory(destination, func(directory string) (storage.SnapshotManifest, error) {
		if err := sqlite.Export(ctx, s.db, filepath.Join(directory, snapshotDatabase)); err != nil {
			return storage.SnapshotManifest{}, err
		}
		snapshot, err := inspectSnapshot(ctx, directory)
		if err != nil {
			return storage.SnapshotManifest{}, err
		}
		database, err := identifySnapshotDatabase(ctx, directory)
		if err != nil {
			return storage.SnapshotManifest{}, err
		}
		manifest := storage.SnapshotManifest{Format: snapshotFormat, Engine: "sqlite", SchemaVersion: snapshot.version, CreatedAt: s.now().UTC(), Cutover: snapshot.cutover,
			Files: []storage.SnapshotFile{database}}
		for _, graph := range snapshot.graphs {
			file, err := s.graphBlobs.Open(ctx, graph.repo, graph.file.SHA256)
			if err != nil {
				return storage.SnapshotManifest{}, err
			}
			if err := copySnapshotFile(ctx, directory, graph.file, file); err != nil {
				return storage.SnapshotManifest{}, err
			}
			manifest.Files = append(manifest.Files, graph.file)
		}
		if err := writeSnapshotManifest(directory, manifest); err != nil {
			return storage.SnapshotManifest{}, err
		}
		return manifest, nil
	})
}

// RestoreSQLiteBundle verifies every checksum and the references from the
// database before handing a fresh directory to the caller.
func RestoreSQLiteBundle(ctx context.Context, source, destination string) (storage.SnapshotManifest, error) {
	root, err := os.OpenRoot(source)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	defer func() { _ = root.Close() }()
	manifest, files, err := readSnapshotManifest(root, "sqlite", snapshotDatabase)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	return newSnapshotDirectory(destination, func(directory string) (storage.SnapshotManifest, error) {
		if err := copyFromSnapshot(ctx, root, directory, files[snapshotDatabase]); err != nil {
			return storage.SnapshotManifest{}, err
		}
		snapshot, err := inspectSnapshot(ctx, directory)
		if err != nil {
			return storage.SnapshotManifest{}, err
		}
		if snapshot.version != manifest.SchemaVersion || len(files) != len(snapshot.graphs)+1 {
			return storage.SnapshotManifest{}, errors.New("backup manifest does not match the SQLite snapshot or its graph references")
		}
		if !sameSnapshotCutover(manifest.Cutover, snapshot.cutover) {
			return storage.SnapshotManifest{}, errors.New("backup manifest cutover does not match the frozen database epoch")
		}
		for _, graph := range snapshot.graphs {
			if files[graph.file.Path] != graph.file {
				return storage.SnapshotManifest{}, errors.New("backup graph member does not match the database reference")
			}
			if err := copyFromSnapshot(ctx, root, directory, graph.file); err != nil {
				return storage.SnapshotManifest{}, err
			}
		}
		return manifest, nil
	})
}

func sameSnapshotCutover(a, b *storage.SnapshotCutover) bool {
	return a == b || (a != nil && b != nil && *a == *b)
}

func inspectSnapshot(ctx context.Context, directory string) (sqliteSnapshot, error) {
	db, err := sqlite.InspectImage(ctx, filepath.Join(directory, snapshotDatabase))
	if err != nil {
		return sqliteSnapshot{}, err
	}
	defer func() { _ = db.Close() }()
	status, err := sqlite.NewSchema(db, nil).Audit(ctx)
	if err != nil {
		return sqliteSnapshot{}, err
	}
	if status.Version == 0 {
		return sqliteSnapshot{}, errors.New("backup requires an initialized Hub database")
	}
	if status.Version >= snapshotCommandReceiptSchema {
		pending, err := sqlite.HasPendingKnowledgeRetention(ctx, db)
		if err != nil {
			return sqliteSnapshot{}, err
		}
		if pending {
			return sqliteSnapshot{}, errors.New("finish pending knowledge retention before exporting a SQLite backup")
		}
	}
	cutover, err := sqlite.FrozenImageCutover(ctx, db, status.Version)
	if err != nil {
		return sqliteSnapshot{}, err
	}
	out := sqliteSnapshot{version: status.Version, cutover: cutover}
	if status.Version >= graphSnapshotSchema {
		out.graphs, err = snapshotGraphReferences(ctx, db, status.Version)
	}
	return out, err
}

func snapshotGraphReferences(ctx context.Context, db *sql.DB, version int) ([]snapshotGraph, error) {
	rows, err := sqlite.ListBackupGraphObjects(ctx, db, version >= graphProtectionSchema)
	if err != nil {
		return nil, err
	}
	graphs := make([]snapshotGraph, 0, len(rows))
	for _, row := range rows {
		graph := snapshotGraph{repo: row.Repository, file: storage.SnapshotFile{SHA256: row.Digest, Size: row.Bytes}}
		if !validID(graph.repo) || !canonicalSnapshotDigest(graph.file.SHA256) || graph.file.Size <= 0 {
			return nil, errors.New("snapshot contains an invalid graph reference")
		}
		graph.file.Path = snapshotDatabase + ".graphs/" + graph.repo + "/" + graph.file.SHA256 + ".json"
		if len(graphs) != 0 && graphs[len(graphs)-1].file.Path == graph.file.Path {
			return nil, errors.New("snapshot contains inconsistent graph sizes")
		}
		graphs = append(graphs, graph)
	}
	return graphs, nil
}

func newSnapshotDirectory(path string, work func(string) (storage.SnapshotManifest, error)) (storage.SnapshotManifest, error) {
	if path == "" {
		return storage.SnapshotManifest{}, errors.New("supply a new backup or restore directory")
	}
	directory, err := filepath.Abs(path)
	if err != nil {
		return storage.SnapshotManifest{}, err
	}
	if err := os.Mkdir(directory, 0700); err != nil {
		return storage.SnapshotManifest{}, err
	}
	result, err := work(directory)
	if err != nil {
		err = errors.Join(err, os.RemoveAll(directory))
	}
	return result, err
}

func identifySnapshotDatabase(ctx context.Context, directory string) (storage.SnapshotFile, error) {
	return identifySnapshotFile(ctx, directory, snapshotDatabase)
}

func identifySnapshotFile(ctx context.Context, directory, name string) (storage.SnapshotFile, error) {
	file, err := os.Open(filepath.Join(directory, name))
	if err != nil {
		return storage.SnapshotFile{}, err
	}
	digest := sha256.New()
	size, copyErr := io.Copy(digest, snapshotReader{ctx, file})
	return storage.SnapshotFile{Path: name, Size: size, SHA256: hex.EncodeToString(digest.Sum(nil))}, errors.Join(copyErr, file.Close())
}

func writeSnapshotManifest(directory string, manifest storage.SnapshotManifest) error {
	path := filepath.Join(directory, snapshotManifest)
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	encoder := json.NewEncoder(file)
	encoder.SetIndent("", "  ")
	return errors.Join(encoder.Encode(manifest), file.Sync(), file.Close())
}

func readSnapshotManifest(root *os.Root, engine, archive string) (storage.SnapshotManifest, map[string]storage.SnapshotFile, error) {
	var manifest storage.SnapshotManifest
	file, err := openSnapshotMember(root, snapshotManifest)
	if err != nil {
		return manifest, nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, (32<<20)+1))
	if err := errors.Join(readErr, file.Close()); err != nil {
		return manifest, nil, err
	}
	if len(raw) > 32<<20 || json.Unmarshal(raw, &manifest) != nil || manifest.Format != snapshotFormat ||
		manifest.Engine != engine || (engine != "sqlite" && manifest.Cutover != nil) ||
		(engine != "postgres" && (manifest.PostgresReturn != nil || manifest.ReturnSeal != nil)) || manifest.SchemaVersion < 1 || manifest.CreatedAt.IsZero() {
		return manifest, nil, errors.New("invalid Mantis backup manifest for the selected database engine")
	}
	files := make(map[string]storage.SnapshotFile, len(manifest.Files))
	for _, member := range manifest.Files {
		if _, duplicate := files[member.Path]; duplicate || member.Path == "" || member.Size <= 0 || !canonicalSnapshotDigest(member.SHA256) {
			return manifest, nil, errors.New("invalid or duplicate member in backup manifest")
		}
		files[member.Path] = member
	}
	if _, ok := files[archive]; !ok {
		return manifest, nil, errors.New("backup manifest is missing the database image")
	}
	return manifest, files, nil
}

func openSnapshotMember(root *os.Root, path string) (*os.File, error) {
	info, err := root.Lstat(filepath.FromSlash(path))
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("backup members must be regular files")
	}
	return root.Open(filepath.FromSlash(path))
}

func copyFromSnapshot(ctx context.Context, root *os.Root, directory string, ref storage.SnapshotFile) error {
	file, err := openSnapshotMember(root, ref.Path)
	if err != nil {
		return err
	}
	return copySnapshotFile(ctx, directory, ref, file)
}

// The destination name only comes from the known database name or a graph
// reference extracted from the verified database.
func copySnapshotFile(ctx context.Context, directory string, ref storage.SnapshotFile, source io.ReadCloser) error {
	path := filepath.Join(directory, filepath.FromSlash(ref.Path))
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return errors.Join(err, source.Close())
	}
	out, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return errors.Join(err, source.Close())
	}
	digest := sha256.New()
	// Read at most the declared size and one more byte. Protect addition at MaxInt64.
	expected := &io.LimitedReader{R: snapshotReader{ctx, source}, N: ref.Size}
	written, copyErr := io.Copy(io.MultiWriter(out, digest), expected)
	var extra [1]byte
	n, extraErr := source.Read(extra[:])
	if n != 0 || (extraErr != nil && !errors.Is(extraErr, io.EOF)) ||
		written != ref.Size || hex.EncodeToString(digest.Sum(nil)) != ref.SHA256 {
		copyErr = errors.Join(copyErr, errors.New("backup member does not match its size and SHA-256"))
	}
	return errors.Join(copyErr, source.Close(), out.Sync(), out.Close())
}

func canonicalSnapshotDigest(digest string) bool {
	return validFingerprint(digest) && digest == strings.ToLower(digest)
}

type snapshotReader struct {
	ctx context.Context
	io.Reader
}

func (r snapshotReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}
