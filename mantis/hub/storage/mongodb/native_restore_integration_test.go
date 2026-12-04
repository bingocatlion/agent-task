//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"archive/zip"
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/codeindex"
	"mantis.local/mantis/hub/storage"
)

func TestMongoNativeRestoreResumesUntilPublication(t *testing.T) {
	uri := os.Getenv("MANTIS_MONGODB_TEST_URI")
	if uri == "" {
		t.Fatal("set MANTIS_MONGODB_TEST_URI to an isolated MongoDB replica set")
	}
	ctx := t.Context()
	source := newMongoRestoreFixture(t, uri)
	target := newMongoRestoreFixture(t, uri)
	const owner = "mongo-restore-fixture-test-owner"
	key := storage.ProjectKey{Tenant: "fixture", Project: "restored"}
	if _, err := source.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := source.BootstrapRuntimeOwner(ctx, key.Tenant, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	var projects []projectState
	for i := range 260 {
		projects = append(projects, projectState{ID: projectID{Tenant: key.Tenant, Project: fmt.Sprintf("fixture-%03d", i)}, UnblockOn: "done"})
	}
	if _, err := source.db.Collection(projectCollection).InsertMany(ctx, projects); err != nil {
		t.Fatal(err)
	}
	var data bytes.Buffer
	original, err := source.DumpCatalogSnapshot(ctx, &data)
	if err != nil {
		t.Fatal(err)
	}
	stageFirstMongoRestoreProjectBatch(t, target, data.Bytes())
	interrupted := errors.New("graph volume is temporarily unavailable")
	_, err = target.RestoreCatalogSnapshot(ctx, bytes.NewReader(data.Bytes()), int64(data.Len()),
		func(context.Context, []storage.SnapshotFile) error { return interrupted })
	if !errors.Is(err, interrupted) {
		t.Fatalf("did not report the interrupted restore: %v", err)
	}
	for _, inspect := range []func(context.Context) (storage.MigrationStatus, error){target.Audit, target.Migrate} {
		if _, err := inspect(ctx); err == nil || !strings.Contains(err.Error(), "restore is in progress") {
			t.Fatalf("partial restore did not block Hub startup or migrations: %v", err)
		}
	}
	if _, err := source.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "later"}, owner, "done"); err != nil {
		t.Fatal(err)
	}
	var different bytes.Buffer
	if _, err := source.DumpCatalogSnapshot(ctx, &different); err != nil {
		t.Fatal(err)
	}
	if _, err := target.RestoreCatalogSnapshot(ctx, bytes.NewReader(different.Bytes()), int64(different.Len()), nil); err == nil {
		t.Fatal("a different archive was allowed to supersede the in-progress restore")
	}
	restored, err := target.RestoreCatalogSnapshot(ctx, bytes.NewReader(data.Bytes()), int64(data.Len()), nil)
	if err != nil || restored.Version != original.Version || !slices.Equal(restored.History, original.History) ||
		!slices.Equal(restored.Attempts, original.Attempts) {
		t.Fatalf("same archive could not resume: %+v (%v)", restored, err)
	}
	if err := target.CheckRuntimeProjectRead(ctx, key, owner); err != nil {
		t.Fatalf("restored project is not available with its original credential: %v", err)
	}
	if n, err := target.db.Collection(projectCollection).CountDocuments(ctx, bson.D{}); err != nil || n != 261 {
		t.Fatalf("partial-batch retry did not preserve project counts: %d (%v)", n, err)
	}
	if _, err := target.CreateRuntimeProject(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "new-authoritative-project"}, owner, "done"); err != nil {
		t.Fatal(err)
	}
	if _, err := target.RestoreCatalogSnapshot(ctx, bytes.NewReader(data.Bytes()), int64(data.Len()), nil); err != nil {
		t.Fatalf("completed restore could not be replayed: %v", err)
	}
	if err := target.CheckRuntimeProjectRead(ctx, storage.ProjectKey{Tenant: key.Tenant, Project: "new-authoritative-project"}, owner); err != nil {
		t.Fatalf("replaying an old backup changed the live database: %v", err)
	}
	if _, err := source.RestoreCatalogSnapshot(ctx, bytes.NewReader(data.Bytes()), int64(data.Len()), nil); err == nil {
		t.Fatal("restore accepted an existing application database")
	}
}

func stageFirstMongoRestoreProjectBatch(t *testing.T, target *Store, archive []byte) {
	t.Helper()
	ctx := t.Context()
	data := bytes.NewReader(archive)
	size := int64(len(archive))
	plans, err := readCatalogs()
	if err != nil {
		t.Fatal(err)
	}
	archiveID, err := fingerprintRestoreArchive(ctx, data, size)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := target.reserveCatalogRestore(ctx, plans[0].Ledger, archiveID); err != nil || done {
		t.Fatalf("failed to reserve an empty target: %v", err)
	}
	for _, plan := range plans {
		if err := target.checkCatalog(ctx, plan, true); err != nil {
			t.Fatal(err)
		}
	}
	source, err := zip.NewReader(data, size)
	if err != nil {
		t.Fatal(err)
	}
	done := errors.New("fixture stops before the second batch")
	for _, file := range source.File {
		if file.Name != projectCollection+".bson" {
			continue
		}
		var rows []bson.Raw
		err := walkSnapshotDocuments(ctx, file, func(raw bson.Raw) error {
			rows = append(rows, raw)
			if len(rows) == 128 {
				return done
			}
			return nil
		})
		if !errors.Is(err, done) {
			t.Fatalf("unable to read the first fixture batch: %v", err)
		}
		if err := target.stageRestoreBatch(ctx, archiveID, projectCollection, 0, rows); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Fatal("fixture archive has no project collection")
}

func TestMongoNativeRestoreCLIPreservesGraphAndChecksKeys(t *testing.T) {
	uri := os.Getenv("MANTIS_MONGODB_TEST_URI")
	binary := os.Getenv("MANTIS_MONGODB_TEST_HUB_BINARY")
	if uri == "" || binary == "" {
		t.Fatal("set MANTIS_MONGODB_TEST_URI and MANTIS_MONGODB_TEST_HUB_BINARY for restore CLI verification")
	}
	ctx := t.Context()
	source, target := newMongoRestoreFixture(t, uri), newMongoRestoreFixture(t, uri)
	directory := t.TempDir()
	sourceGraphs, targetGraphs := filepath.Join(directory, "source-graphs"), filepath.Join(directory, "target-graphs")
	content := mongoRestoreFixtureKey(t, directory, "content.json", 11)
	wrong := mongoRestoreFixtureKey(t, directory, "wrong.json", 12)
	backupKey := mongoRestoreFixtureKey(t, directory, "backup.json", 13)
	sourceGraphStore := mongoRestoreFixtureStore(t, uri, source.db.Name(), content, sourceGraphs)
	const owner = "fixture-mongo-restore-original-owner-token"
	key := storage.ProjectKey{Tenant: "fixture", Project: "with-graph"}
	if _, err := source.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := source.BootstrapRuntimeOwner(ctx, key.Tenant, owner); err != nil {
		t.Fatal(err)
	}
	if _, err := source.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
		t.Fatal(err)
	}
	repo := repositoryID{Scope: keyForProject(key), Repo: "source"}
	profile := codeindex.Profile{IndexerVersion: "codegraph-v1", IndexConfigSHA256: strings.Repeat("b", 64)}
	commit := strings.Repeat("a", 40)
	id := graphSnapshotKey(repo, commit, profile)
	raw := []byte("historical graph bytes preserved across CLI backup and restore")
	digest := bytesDigest(raw)
	if err := sourceGraphStore.verifyGraphKey(ctx, repo.Scope, sourceGraphStore.contentKeys.ActiveID(), true); err != nil {
		t.Fatal(err)
	}
	obj, err := sourceGraphStore.putGraphBlob(ctx, id, storage.RuntimeGraphArtifact{Body: raw, Digest: digest})
	if err != nil {
		t.Fatal(err)
	}
	row := graphSnapshotDocument{ID: id, Value: storage.GraphSnapshot{ID: id.Snapshot, Commit: commit, Profile: profile,
		ContentSHA256: digest, ContentBytes: int64(len(raw)), CreatedAt: time.Now().UTC()}, Object: obj}
	if _, err := source.db.Collection(graphSnapshotCollection).InsertOne(ctx, row); err != nil {
		t.Fatal(err)
	}
	bundle := filepath.Join(directory, "bundle")
	run := func(db, keyFile, blobs string, args ...string) (string, error) {
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = append(os.Environ(), "MANTIS_MONGODB_URI="+uri, "MANTIS_MONGODB_DATABASE="+db,
			"MANTIS_CONTENT_KEY_FILE="+keyFile, "MANTIS_GRAPH_BLOB_DIR="+blobs, "MANTIS_MONGODB_BACKUP_KEY_FILE="+backupKey)
		output, err := cmd.CombinedOutput()
		return string(output), err
	}
	if output, err := run(source.db.Name(), content, sourceGraphs, "db-backup", "-driver", "mongodb", "-out", bundle); err != nil {
		t.Fatalf("db-backup failed: %v %s", err, output)
	}
	restore := []string{"db-restore", "-driver", "mongodb", "-backup", bundle}
	if output, err := run(target.db.Name(), content, "", restore...); err == nil || !strings.Contains(output, "MANTIS_GRAPH_BLOB_DIR") {
		t.Fatalf("restore did not require the graph volume before connecting: %v, %s", err, output)
	}
	if output, err := run(target.db.Name(), wrong, targetGraphs, restore...); err == nil || !strings.Contains(output, "content key") {
		t.Fatalf("restore did not reject the wrong content key during preflight: %v, %s", err, output)
	}
	if status, err := target.Audit(ctx); err != nil || status.Version != 0 {
		t.Fatalf("wrong key changed the target database: %+v (%v)", status, err)
	}
	if output, err := run(target.db.Name(), content, targetGraphs, restore...); err != nil {
		t.Fatalf("db-restore failed: %v %s", err, output)
	}
	if err := target.CheckRuntimeProjectRead(ctx, key, owner); err != nil {
		t.Fatalf("restored project rejected the original credential: %v", err)
	}
	targetGraphStore := mongoRestoreFixtureStore(t, uri, target.db.Name(), content, targetGraphs)
	got, err := targetGraphStore.openGraphBlob(ctx, row)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("restored graph did not decrypt to the source graph: %v", err)
	}
	if output, err := run(target.db.Name(), content, targetGraphs, restore...); err != nil {
		t.Fatalf("same target did not accept an idempotent restore retry: %v %s", err, output)
	}
	if output, err := run(target.db.Name(), content, filepath.Join(directory, "wrong-graph-root"), restore...); err == nil {
		t.Fatalf("restore replay reported success with the graph volume missing: %s", output)
	}
	verifyRestoredMongoHub(t, binary, uri, target.db.Name(), content, targetGraphs, key, owner)
}

func verifyRestoredMongoHub(t *testing.T, binary, uri, database, keys, graphs string, project storage.ProjectKey, owner string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "serve", "-driver", "mongodb", "-listen", "127.0.0.1:0", "-print-address", "-parent-stdin")
	cmd.Stderr = os.Stderr
	cmd.Env = append(os.Environ(), "MANTIS_MONGODB_URI="+uri, "MANTIS_MONGODB_DATABASE="+database, "MANTIS_MONGODB_SCHEMA_MODE=audit",
		"MANTIS_TENANT_ID="+project.Tenant, "MANTIS_OWNER_TOKEN="+owner, "MANTIS_CONTENT_KEY_FILE="+keys, "MANTIS_GRAPH_BLOB_DIR="+graphs)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := errors.Join(stdin.Close(), cmd.Wait()); err != nil {
			t.Error(err)
		}
	}()
	lines := bufio.NewScanner(stdout)
	if !lines.Scan() {
		t.Fatalf("restored Hub did not start: %v", lines.Err())
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+lines.Text()+"/api/hub/v1/projects", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+owner)
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(response.Body)
	if err := errors.Join(err, response.Body.Close()); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusOK || !bytes.Contains(raw, []byte(project.Project)) {
		t.Fatalf("restored Hub did not return the original project: %d %s", response.StatusCode, raw)
	}
}

func mongoRestoreFixtureStore(t *testing.T, uri, db, keys, graphs string) *Store {
	t.Helper()
	store, err := OpenWithOptions(t.Context(), uri, db, Options{ContentKeyFile: keys, GraphBlobDir: graphs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := store.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	return store
}

func mongoRestoreFixtureKey(t *testing.T, dir, name string, key byte) string {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"active": "fixture",
		"keys":   map[string]string{"fixture": base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{key}, 32))},
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func newMongoRestoreFixture(t *testing.T, uri string) *Store {
	t.Helper()
	db := "mantis_restore_" + strings.ToLower(rand.Text())
	store, err := Open(t.Context(), uri, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := errors.Join(store.db.Drop(ctx), store.Close(ctx)); err != nil {
			t.Error(err)
		}
	})
	return store
}
