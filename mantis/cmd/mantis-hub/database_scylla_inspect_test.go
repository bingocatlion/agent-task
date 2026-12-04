// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mantis.local/mantis/hub"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

type inspectArchiveFixture struct{ archive scylladb.TenantArchive }

func (f inspectArchiveFixture) BeginTenantWriteFreeze(context.Context, string, string) (scylladb.TenantPin, error) {
	return scylladb.TenantPin{}, nil
}

func (f inspectArchiveFixture) ExportFrozenTenantArchive(context.Context, scylladb.TenantPin) (scylladb.TenantArchive, error) {
	return f.archive, nil
}

func TestScyllaArchiveInspectionAuthenticatesBundleWithoutDatabaseConnection(t *testing.T) {
	// given
	ctx := t.Context()
	t.Setenv("MANTIS_SCYLLADB_PORT", "invalid")
	t.Setenv("MANTIS_SCYLLADB_HOSTS", "")
	base := t.TempDir()
	keyFile := filepath.Join(base, "key.json")
	keyMaterial := base64.StdEncoding.EncodeToString(make([]byte, 32))
	keyConfig, err := json.Marshal(map[string]any{"active": "fixture", "keys": map[string]string{"fixture": keyMaterial}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyConfig, 0600); err != nil {
		t.Fatal(err)
	}
	keys, err := storage.LoadContentKeys(keyFile)
	if err != nil {
		t.Fatal(err)
	}
	archive := scylladb.TenantArchive{Tenant: "team-a", FormatVersion: 1, CatalogVersion: 3, Revision: 1, StorageEpoch: 1, CommittedAt: time.Now().UTC()}
	metadata, err := json.Marshal(archive)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(metadata)
	archive.ManifestSHA256 = hex.EncodeToString(digest[:])
	bundle := filepath.Join(base, "bundle")
	if _, err := hub.BackupScyllaBundle(ctx, inspectArchiveFixture{archive}, keys, "team-a", "backup-a", bundle); err != nil {
		t.Fatal(err)
	}

	// when
	var out bytes.Buffer
	err = inspectScyllaArchive(ctx, []string{"-tenant", "team-a", "-backup", bundle, "-backup-key-file", keyFile}, &out)

	// then
	var report map[string]json.RawMessage
	decodeErr := json.Unmarshal(out.Bytes(), &report)
	if err != nil || decodeErr != nil || string(report["tenant"]) != "\"team-a\"" || string(report["revision"]) != "1" ||
		string(report["projects"]) != "0" || string(report["credentials"]) != "0" || string(report["revoked_credentials"]) != "0" || string(report["leases"]) != "0" || string(report["claim_receipts"]) != "0" || string(report["command_receipts"]) != "0" ||
		string(report["checkpoint_versions"]) != "0" || string(report["presence_records"]) != "0" ||
		string(report["rework_preferences"]) != "0" || string(report["eligible_preferences"]) != "0" ||
		!bytes.Contains(report["indexes"], []byte(`"task-directory":{"matching":0,"missing":0,"stale":0}`)) || bytes.Contains(out.Bytes(), []byte(keyMaterial)) {
		t.Fatalf("expected offline value-free inventory: %q %v %v", out.String(), err, decodeErr)
	}
}
