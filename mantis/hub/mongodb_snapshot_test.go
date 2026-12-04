// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/mongodb"
)

const mongoBackupSecret = "private content must be encrypted in the backup"

type mongoBackupFixture struct {
	archive []byte
	member  storage.SnapshotFile
	graph   []byte
	failure error
}

func (f mongoBackupFixture) DumpCatalogSnapshotWithGraphs(_ context.Context, buf io.Writer, capture func(storage.SnapshotFile, io.Reader) error) (storage.MigrationStatus, error) {
	if _, err := buf.Write(f.archive); err != nil {
		return storage.MigrationStatus{}, err
	}
	if f.member.Path != "" {
		if err := capture(f.member, bytes.NewReader(f.graph)); err != nil {
			return storage.MigrationStatus{}, err
		}
	}
	return storage.MigrationStatus{Version: 1}, f.failure
}

func TestMongoBackupBundleRejectsBrokenFilesAndIncompleteSources(t *testing.T) {
	ctx := t.Context()
	keys := scyllaBackupKeys(t, "backup", map[string]byte{"backup": 7})
	source := mongoBackupFixture{archive: mongoFixtureArchive(t)}
	for _, tc := range []struct {
		name   string
		change func(string) error
	}{
		{name: "missing proof", change: func(path string) error { return os.Remove(filepath.Join(path, mongoSnapshotProof)) }},
		{name: "missing manifest", change: func(path string) error { return os.Remove(filepath.Join(path, snapshotManifest)) }},
		{name: "trailing ciphertext", change: func(path string) error {
			file := filepath.Join(path, mongoSnapshotArchive)
			original, err := os.ReadFile(file)
			if err != nil {
				return err
			}
			return os.WriteFile(file, append(original, 1), 0600)
		}},
		{name: "missing database archive", change: func(path string) error { return os.Remove(filepath.Join(path, mongoSnapshotArchive)) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			destination := filepath.Join(t.TempDir(), "backup")
			if _, err := BackupMongoBundle(ctx, source, keys, destination); err != nil {
				t.Fatal(err)
			}
			if err := tc.change(destination); err != nil {
				t.Fatal(err)
			}
			if _, err := VerifyMongoBackup(ctx, keys, destination, mongodb.InspectCatalogSnapshotWithGraphs); err == nil {
				t.Fatal("a broken backup bundle passed verification")
			}
		})
	}
	t.Run("authenticated bundle with unreadable BSON", func(t *testing.T) {
		destination := filepath.Join(t.TempDir(), "backup")
		bad := mongoBackupFixture{archive: []byte("truncated database")}
		if _, err := BackupMongoBundle(ctx, bad, keys, destination); err != nil {
			t.Fatal(err)
		}
		if _, err := VerifyMongoBackup(ctx, keys, destination, mongodb.InspectCatalogSnapshotWithGraphs); err == nil {
			t.Fatal("cryptographic authentication replaced the database format check")
		}
	})
	t.Run("unavailable keyring or directory", func(t *testing.T) {
		destination := filepath.Join(t.TempDir(), "backup")
		if _, err := BackupMongoBundle(ctx, source, nil, destination); err == nil {
			t.Fatal("an unencrypted backup was allowed")
		}
		if _, err := VerifyMongoBackup(ctx, nil, destination, mongodb.InspectCatalogSnapshotWithGraphs); err == nil {
			t.Fatal("verification proceeded without a backup keyring")
		}
		if _, err := VerifyMongoBackup(ctx, keys, destination, mongodb.InspectCatalogSnapshotWithGraphs); err == nil {
			t.Fatal("verification proceeded without a backup")
		}
	})
	t.Run("invalid graph path", func(t *testing.T) {
		wrong := source
		wrong.member = storage.SnapshotFile{Path: "graphs/../bad.json", Size: 8, SHA256: "invalid"}
		destination := filepath.Join(t.TempDir(), "backup")
		if _, err := BackupMongoBundle(ctx, wrong, keys, destination); err == nil {
			t.Fatal("the bundle accepted an invalid graph location")
		}
		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("failed graph capture left a backup directory")
		}
	})
	t.Run("upstream error", func(t *testing.T) {
		interrupted := source
		interrupted.failure = errors.New("fixture snapshot interrupted")
		destination := filepath.Join(t.TempDir(), "backup")
		if _, err := BackupMongoBundle(ctx, interrupted, keys, destination); !errors.Is(err, interrupted.failure) {
			t.Fatalf("snapshot error was not preserved: %v", err)
		}
		if _, err := os.Stat(destination); !errors.Is(err, os.ErrNotExist) {
			t.Fatal("interrupted export left a backup directory")
		}
	})
}

func TestMongoBackupGraphMembersMustMatchTheDatabaseAndTheirDigest(t *testing.T) {
	ctx := t.Context()
	keys := scyllaBackupKeys(t, "backup", map[string]byte{"backup": 7})
	payload := []byte("sample ciphertext bytes for graph copy verification")
	fingerprint := sha256.Sum256(payload)
	digest := hex.EncodeToString(fingerprint[:])
	member := storage.SnapshotFile{Path: "graphs/repo_" + strings.Repeat("b", 64) + "/" + digest + ".json",
		Size: int64(len(payload)), SHA256: digest}
	fixture := mongoBackupFixture{archive: mongoFixtureArchive(t), member: member, graph: payload}
	destination := filepath.Join(t.TempDir(), "backup")

	if _, err := BackupMongoBundle(ctx, fixture, keys, destination); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyMongoBackup(ctx, keys, destination, mongodb.InspectCatalogSnapshotWithGraphs); err == nil {
		t.Fatal("an unreferenced graph was accepted")
	}
	withGraph := func(ctx context.Context, src io.ReaderAt, size int64) (storage.MigrationStatus, []storage.SnapshotFile, error) {
		status, err := mongodb.InspectCatalogSnapshot(ctx, src, size)
		return status, []storage.SnapshotFile{member}, err
	}
	if _, err := VerifyMongoBackup(ctx, keys, destination, withGraph); err != nil {
		t.Fatal(err)
	}
	changed := bytes.Clone(payload)
	changed[0] ^= 1
	if err := os.WriteFile(filepath.Join(destination, filepath.FromSlash(member.Path)), changed, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyMongoBackup(ctx, keys, destination, withGraph); err == nil {
		t.Fatal("modified graph content was accepted")
	}
	fixture.graph = changed
	if _, err := BackupMongoBundle(ctx, fixture, keys, filepath.Join(t.TempDir(), "new")); err == nil {
		t.Fatal("backup accepted an object that did not match the published digest")
	}
}

type mongoFixtureSink struct {
	failAt int
	writes int
}

func (w *mongoFixtureSink) Write(p []byte) (int, error) {
	w.writes++
	if w.writes == w.failAt {
		return 0, io.ErrClosedPipe
	}
	return len(p), nil
}

func TestMongoBackupChunksAuthenticateOrderAcrossLargeWrites(t *testing.T) {
	keys := scyllaBackupKeys(t, "backup", map[string]byte{"backup": 19})
	input := bytes.Repeat([]byte{2, 7, 11}, mongoSnapshotChunk/3+1)
	var encrypted bytes.Buffer
	writer := &mongoSnapshotSealer{ctx: t.Context(), dst: &encrypted, keys: keys}
	if n, err := writer.Write(input); err != nil || n != len(input) {
		t.Fatalf("failed to encrypt multiple large chunks: %d (%v)", n, err)
	}
	var output bytes.Buffer
	data := encrypted.Bytes()
	if err := decryptMongoSnapshot(t.Context(), keys, &output, bytes.NewReader(data)); err != nil || !bytes.Equal(input, output.Bytes()) {
		t.Fatalf("chunked archive did not round trip: %v", err)
	}
	boundary := 4 + int(binary.BigEndian.Uint32(data[:4]))
	for _, tc := range []struct {
		name string
		data []byte
	}{
		{name: "reordered", data: append(bytes.Clone(data[boundary:]), data[:boundary]...)},
		{name: "truncated frame", data: data[:len(data)-2]},
		{name: "truncated header", data: data[:3]},
		{name: "oversized frame", data: []byte{0xff, 0xff, 0xff, 0xff}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := decryptMongoSnapshot(t.Context(), keys, io.Discard, bytes.NewReader(tc.data)); err == nil {
				t.Fatal("invalid frame sequence was accepted")
			}
		})
	}
	for _, offset := range []int{1, 2} {
		writer := &mongoSnapshotSealer{ctx: t.Context(), dst: &mongoFixtureSink{failAt: offset}, keys: keys}
		if n, err := writer.Write(input); n != 0 || !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("destination failed during frame %d, got %d (%v)", offset, n, err)
		}
	}
	if err := decryptMongoSnapshot(t.Context(), keys, &mongoFixtureSink{failAt: 1}, bytes.NewReader(data)); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("decrypt did not preserve a destination write failure: %v", err)
	}
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	stopped := &mongoSnapshotSealer{ctx: cancelled, dst: io.Discard, keys: keys}
	if _, err := stopped.Write(input); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled writer continued: %v", err)
	}
	if err := decryptMongoSnapshot(cancelled, keys, io.Discard, bytes.NewReader(data)); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled reader continued: %v", err)
	}
}

func TestMongoBackupBundleAuthenticatesManifestAndEncryptedBSON(t *testing.T) {
	ctx := t.Context()
	source := mongoBackupFixture{archive: mongoFixtureArchive(t)}
	key := scyllaBackupKeys(t, "original", map[string]byte{"original": 7})
	rotated := scyllaBackupKeys(t, "rotated", map[string]byte{"original": 7, "rotated": 9})
	destination := filepath.Join(t.TempDir(), "snapshot")

	manifest, err := BackupMongoBundle(ctx, source, key, destination)

	if err != nil {
		t.Fatal(err)
	}
	encrypted, err := os.ReadFile(filepath.Join(destination, mongoSnapshotArchive))
	if err != nil || bytes.Equal(encrypted, source.archive) || bytes.Contains(encrypted, []byte(mongoBackupSecret)) {
		t.Fatalf("database archive was not encrypted: %v", err)
	}
	verified, err := VerifyMongoBackup(ctx, rotated, destination, mongodb.InspectCatalogSnapshotWithGraphs)
	if err != nil || !reflect.DeepEqual(verified, manifest) {
		t.Fatalf("backup was not valid using the retained backup key: %+v (%v)", verified, err)
	}
	wrong := scyllaBackupKeys(t, "original", map[string]byte{"original": 11})
	if _, err := VerifyMongoBackup(ctx, wrong, destination, mongodb.InspectCatalogSnapshotWithGraphs); err == nil {
		t.Fatal("an incorrect backup key was accepted")
	}
	manifest.CreatedAt = manifest.CreatedAt.Add(time.Second)
	modified, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(destination, snapshotManifest), modified, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyMongoBackup(ctx, rotated, destination, mongodb.InspectCatalogSnapshotWithGraphs); err == nil {
		t.Fatal("the manifest metadata was not authenticated")
	}
}

func mongoFixtureArchive(t *testing.T) []byte {
	t.Helper()
	var buf bytes.Buffer
	zipper := zip.NewWriter(&buf)
	ledger := bson.D{{Key: "_id", Value: 1}, {Key: "sha256", Value: "2994c4b0afec484127ac6678b592bb5ebb0a8d4e7fe38c026b719a13ce93db21"},
		{Key: "state", Value: "applied"}, {Key: "prepared_at", Value: time.Unix(1, 0).UTC()}, {Key: "applied_at", Value: time.Unix(2, 0).UTC()}}
	for _, name := range []string{"schema_migrations", "projects", "credentials", "agents", "project_grants", "plans", "tasks",
		"task_dependencies", "project_events", "command_receipts", "task_receipt_items"} {
		entry, err := zipper.CreateHeader(&zip.FileHeader{Name: name + ".bson", Method: zip.Store})
		if err != nil {
			t.Fatal(err)
		}
		var value bson.D
		switch name {
		case "schema_migrations":
			value = ledger
		case "tasks":
			value = bson.D{{Key: "_id", Value: "fixture"}, {Key: "note", Value: mongoBackupSecret}}
		default:
			continue
		}
		body, err := bson.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := entry.Write(body); err != nil {
			t.Fatal(err)
		}
	}
	if err := zipper.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
