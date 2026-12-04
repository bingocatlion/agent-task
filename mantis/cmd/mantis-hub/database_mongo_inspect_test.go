// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
)

type mongoInspectBackupFixture []byte

func (f mongoInspectBackupFixture) DumpCatalogSnapshotWithGraphs(_ context.Context, destination io.Writer,
	_ func(storage.SnapshotFile, io.Reader) error) (storage.MigrationStatus, error) {
	_, err := destination.Write(f)
	return storage.MigrationStatus{Version: 1}, err
}

func TestMongoInspect_ReportsOnlyCountsFromAnAuthenticatedTenantBackup(t *testing.T) {
	// given
	const tenant = "owned"
	const ownerDigest = "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	directory := t.TempDir()
	keyFile := filepath.Join(directory, "backup-key.json")
	key := []byte(`{"active":"local","keys":{"local":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="}}`)
	if err := os.WriteFile(keyFile, key, 0o600); err != nil {
		t.Fatal(err)
	}
	keys, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	backup := filepath.Join(directory, "backup")
	fixture := mongoInspectBackupFixture(buildMongoInspectCatalog(t, tenant, ownerDigest))
	if _, err := hub.BackupMongoBundle(t.Context(), fixture, keys, backup); err != nil {
		t.Fatal(err)
	}
	args := []string{"-backup", backup, "-backup-key-file", keyFile, "-tenant", tenant}

	// when
	var wire bytes.Buffer
	err = inspectMongoArchive(t.Context(), args, &wire)

	// then
	var report mongoArchiveInspection
	if err != nil || json.Unmarshal(wire.Bytes(), &report) != nil || report.Tenant != tenant || report.Phase != "preflight" ||
		report.SchemaVersion != 1 || report.Projects != 1 || report.Agents != 1 || report.Credentials != 1 ||
		!storage.ValidSHA256(report.ManifestSHA256) || report.BackupCreated.IsZero() || strings.Contains(wire.String(), ownerDigest) {
		t.Fatalf("preflight did not report the authenticated tenant and safe counts: %s %v", &wire, err)
	}
	args[len(args)-1] = "foreign"
	wire.Reset()
	if err := inspectMongoArchive(t.Context(), args, &wire); err == nil || wire.Len() != 0 {
		t.Fatalf("projected an unowned tenant: %v", err)
	}
}

func buildMongoInspectCatalog(t *testing.T, tenant, ownerDigest string) []byte {
	t.Helper()
	manifest, err := os.ReadFile(filepath.Join("..", "..", "hub", "storage", "mongodb", "migrations", "001_task_catalog.json"))
	if err != nil {
		t.Fatal(err)
	}
	var plan struct{ Collections []struct{ Name string } }
	if err := json.Unmarshal(manifest, &plan); err != nil {
		t.Fatal(err)
	}
	stamp := time.Unix(1700000000, 0).UTC()
	digest := sha256.Sum256(manifest)
	ledger := bson.M{"_id": 1, "sha256": hex.EncodeToString(digest[:]), "state": "applied", "prepared_at": stamp, "applied_at": stamp}
	values := map[string]bson.M{
		"schema_migrations": ledger,
		"projects":          {"_id": bson.M{"tenant": tenant, "project": "build"}, "unblock_on": "done", "event_cursor": 0},
		"agents":            {"_id": bson.M{"tenant": tenant, "actor": "owner"}, "name": "Owner", "owner": true, "active": true, "bootstrap_digest": ownerDigest},
		"credentials":       {"_id": bson.M{"tenant": tenant, "digest": ownerDigest}, "actor": "owner", "owner_key": true, "active": true, "channel": "both"},
	}
	var buffer bytes.Buffer
	archive := zip.NewWriter(&buffer)
	names := []string{"schema_migrations"}
	for _, collection := range plan.Collections {
		names = append(names, collection.Name)
	}
	for _, name := range names {
		member, err := archive.CreateHeader(&zip.FileHeader{Name: name + ".bson", Method: zip.Store})
		if err != nil {
			t.Fatal(err)
		}
		if row := values[name]; row != nil {
			raw, err := bson.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := member.Write(raw); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := archive.Close(); err != nil {
		t.Fatal(err)
	}
	return buffer.Bytes()
}
