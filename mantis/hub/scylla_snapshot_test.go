// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

type scyllaArchiveFixture struct {
	archive     scylladb.TenantArchive
	exportErr   error
	freezeErr   error
	afterExport func()
	freeze      scylladb.TenantPin
}

func (s *scyllaArchiveFixture) BeginTenantWriteFreeze(_ context.Context, tenant, operation string) (scylladb.TenantPin, error) {
	if s.freezeErr != nil {
		return scylladb.TenantPin{}, s.freezeErr
	}
	s.freeze = scylladb.TenantPin{Tenant: tenant, ID: operation, Generation: 8}
	return s.freeze, nil
}

func (s *scyllaArchiveFixture) ExportFrozenTenantArchive(_ context.Context, freeze scylladb.TenantPin) (scylladb.TenantArchive, error) {
	if freeze != s.freeze || freeze.Tenant != s.archive.Tenant {
		return scylladb.TenantArchive{}, errors.New("archive used the wrong freeze")
	}
	if s.afterExport != nil {
		s.afterExport()
	}
	return s.archive, s.exportErr
}

func scyllaBackupKeys(t *testing.T, active string, materials map[string]byte) *storage.ContentKeyring {
	t.Helper()
	keys := make(map[string]string, len(materials))
	for id, b := range materials {
		keys[id] = base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{b}, 32))
	}
	body, err := json.Marshal(map[string]any{"active": active, "keys": keys})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "backup-keys.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	ring, err := storage.LoadContentKeys(path)
	if err != nil {
		t.Fatal(err)
	}
	return ring
}

func TestScyllaEncryptedBackupRoundTripsWithRetainedKeyAfterRotation(t *testing.T) {
	// given
	ctx := t.Context()
	source := &scyllaArchiveFixture{archive: scylladb.TenantArchive{FormatVersion: 1, CatalogVersion: 3, Tenant: "team-a",
		Revision: 5, StorageEpoch: 2, CommittedAt: time.Now().UTC(), Nodes: []scylladb.TenantArchiveNode{
			{Ref: "fixture", Body: []byte("private task note")},
		}}}
	initial := scyllaBackupKeys(t, "old", map[string]byte{"old": 13})
	rotated := scyllaBackupKeys(t, "new", map[string]byte{"old": 13, "new": 19})
	bundle := filepath.Join(t.TempDir(), "snapshot")

	// when
	manifest, err := BackupScyllaBundle(ctx, source, initial, "team-a", "backup-a", bundle)

	// then
	if err != nil {
		t.Fatal(err)
	}
	ciphertext, err := os.ReadFile(filepath.Join(bundle, scyllaSnapshotArchive))
	if err != nil {
		t.Fatal(err)
	}
	plaintext, err := json.Marshal(source.archive)
	if err != nil {
		t.Fatal(err)
	}
	keyID, err := storage.ContentEnvelopeKeyID(ciphertext)
	if err != nil || keyID != "old" || bytes.Contains(ciphertext, plaintext) || bytes.Contains(ciphertext, []byte("private task note")) {
		t.Fatalf("archive was not sealed under the expected key: %q %v", keyID, err)
	}
	loaded, archive, err := LoadScyllaBackup(ctx, rotated, "team-a", bundle)
	if err != nil || !reflect.DeepEqual(archive, source.archive) || !reflect.DeepEqual(manifest, loaded) ||
		source.freeze.ID != "backup-a" || source.freeze.Generation != 8 {
		t.Fatalf("encrypted backup did not round trip with the retained key: %+v %+v %v", loaded, archive, err)
	}
}

func TestScyllaEncryptedBackupRejectsWrongScopeAndRewrittenChecksums(t *testing.T) {
	for _, scenario := range []string{"wrong tenant", "wrong key", "rewritten ciphertext hash", "forged envelope header", "rewritten timestamp", "oversized envelope"} {
		t.Run(scenario, func(t *testing.T) {
			// given
			ctx := t.Context()
			keys := scyllaBackupKeys(t, "backup-key", map[string]byte{"backup-key": 13})
			source := &scyllaArchiveFixture{archive: scylladb.TenantArchive{FormatVersion: 1, CatalogVersion: 3, Tenant: "team-a",
				Revision: 5, StorageEpoch: 2, CommittedAt: time.Now().UTC()}}
			bundle := filepath.Join(t.TempDir(), "snapshot")
			manifest, err := BackupScyllaBundle(ctx, source, keys, "team-a", "backup-a", bundle)
			if err != nil {
				t.Fatal(err)
			}
			tenant := "team-a"
			switch scenario {
			case "wrong tenant":
				tenant = "team-b"
			case "wrong key":
				keys = scyllaBackupKeys(t, "backup-key", map[string]byte{"backup-key": 47})
			case "rewritten ciphertext hash", "forged envelope header":
				path := filepath.Join(bundle, scyllaSnapshotArchive)
				body, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if scenario == "forged envelope header" {
					body[0] ^= 1
				} else {
					body[len(body)-1] ^= 1
				}
				if err := os.WriteFile(path, body, 0600); err != nil {
					t.Fatal(err)
				}
				digest := sha256.Sum256(body)
				manifest.Files[0].SHA256 = hex.EncodeToString(digest[:])
			case "rewritten timestamp":
				manifest.CreatedAt = manifest.CreatedAt.Add(time.Hour)
			case "oversized envelope":
				manifest.Files[0].Size = maxScyllaArchiveBytes + 1
			}
			body, err := json.Marshal(manifest)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(bundle, snapshotManifest), body, 0600); err != nil {
				t.Fatal(err)
			}

			// when
			_, archive, err := LoadScyllaBackup(ctx, keys, tenant, bundle)

			// then
			if !errors.Is(err, ErrScyllaBackupIntegrity) || len(archive.Nodes) != 0 || archive.Tenant != "" {
				t.Fatalf("unverified bundle produced a restorable archive: %+v %v", archive, err)
			}
		})
	}
}

func TestScyllaBackupDestinationCannotOverwriteExistingBundle(t *testing.T) {
	// given
	bundle := t.TempDir()
	path := filepath.Join(bundle, snapshotManifest)
	if err := os.WriteFile(path, []byte("known backup"), 0600); err != nil {
		t.Fatal(err)
	}
	keys := scyllaBackupKeys(t, "key", map[string]byte{"key": 13})
	fixture := &scyllaArchiveFixture{}

	// when
	_, err := BackupScyllaBundle(t.Context(), fixture, keys, "team-a", "backup-a", bundle)

	// then
	body, readErr := os.ReadFile(path)
	if !errors.Is(err, os.ErrExist) || readErr != nil || string(body) != "known backup" || fixture.freeze.ID != "" {
		t.Fatalf("existing bundle or source freeze had an unexpected change: %v %v", err, readErr)
	}
}

func TestScyllaBackupCleansFailedExportAndKeepsOriginalFreeze(t *testing.T) {
	// given
	ctx := t.Context()
	fault := errors.New("simulated frozen root read failure")
	source := &scyllaArchiveFixture{
		archive:   scylladb.TenantArchive{Tenant: "team-a", CatalogVersion: 3},
		exportErr: fault,
	}
	keys := scyllaBackupKeys(t, "key", map[string]byte{"key": 17})
	bundle := filepath.Join(t.TempDir(), "snapshot")

	// when
	_, err := BackupScyllaBundle(ctx, source, keys, "team-a", "backup-a", bundle)

	// then
	if _, statErr := os.Lstat(bundle); !errors.Is(err, fault) || !errors.Is(statErr, os.ErrNotExist) ||
		source.freeze.ID != "backup-a" || source.freeze.Generation != 8 {
		t.Fatalf("failed export left a partial package or dropped the freeze: %v %v %+v", err, statErr, source.freeze)
	}
	source.exportErr = nil
	if _, err := BackupScyllaBundle(ctx, source, keys, "team-a", "backup-a", bundle); err != nil {
		t.Fatalf("backup could not retry the original operation: %v", err)
	}
}

func TestScyllaBackupRejectsTruncatedOrMissingPayload(t *testing.T) {
	// given
	ctx := t.Context()
	keys := scyllaBackupKeys(t, "key", map[string]byte{"key": 13})
	source := &scyllaArchiveFixture{archive: scylladb.TenantArchive{Tenant: "team-a", CatalogVersion: 3}}
	bundle := filepath.Join(t.TempDir(), "snapshot")
	if _, err := BackupScyllaBundle(ctx, source, keys, "team-a", "backup-a", bundle); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bundle, scyllaSnapshotArchive)
	if err := os.Truncate(path, 1); err != nil {
		t.Fatal(err)
	}

	// when
	_, _, truncated := LoadScyllaBackup(ctx, keys, "team-a", bundle)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	_, _, missing := LoadScyllaBackup(ctx, keys, "team-a", bundle)

	// then
	if !errors.Is(truncated, ErrScyllaBackupIntegrity) || !errors.Is(missing, os.ErrNotExist) {
		t.Fatalf("incomplete backup was not rejected: truncated %v, missing %v", truncated, missing)
	}
}

func TestScyllaBackupDoesNotPublishAfterFreezeOrFilePreparationFails(t *testing.T) {
	for _, scenario := range []string{"missing keyring", "in-flight write", "invalid archive version", "unencodable clock", "cancelled export"} {
		t.Run(scenario, func(t *testing.T) {
			// given
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			keys := scyllaBackupKeys(t, "key", map[string]byte{"key": 13})
			source := &scyllaArchiveFixture{archive: scylladb.TenantArchive{
				Tenant: "team-a", CatalogVersion: 3, CommittedAt: time.Now().UTC(),
			}}
			var expected error
			switch scenario {
			case "missing keyring":
				keys = nil
			case "in-flight write":
				source.freezeErr = scylladb.ErrTenantWritesInFlight
				expected = source.freezeErr
			case "invalid archive version":
				source.archive.CatalogVersion = 0
				expected = ErrScyllaBackupIntegrity
			case "unencodable clock":
				source.archive.CommittedAt = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
			case "cancelled export":
				source.afterExport = cancel
				expected = context.Canceled
			}
			destination := filepath.Join(t.TempDir(), "backup")

			// when
			manifest, err := BackupScyllaBundle(ctx, source, keys, "team-a", "backup-a", destination)

			// then
			_, statErr := os.Lstat(destination)
			if err == nil || (expected != nil && !errors.Is(err, expected)) ||
				!errors.Is(statErr, os.ErrNotExist) || len(manifest.Files) != 0 {
				t.Fatalf("backup preparation failure returned a usable package: %+v %v %v", manifest, err, statErr)
			}
		})
	}
}

func TestScyllaRestoreRejectsUnreadableOrInconsistentBundle(t *testing.T) {
	// given
	ctx := t.Context()
	keys := scyllaBackupKeys(t, "key", map[string]byte{"key": 13})
	source := &scyllaArchiveFixture{archive: scylladb.TenantArchive{Tenant: "team-a", CatalogVersion: 3}}
	bundle := filepath.Join(t.TempDir(), "backup")
	manifest, err := BackupScyllaBundle(ctx, source, keys, "team-a", "backup-a", bundle)
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	// when
	_, _, noKeys := LoadScyllaBackup(ctx, nil, "team-a", bundle)
	_, _, absent := LoadScyllaBackup(ctx, keys, "team-a", filepath.Join(bundle, "missing"))
	_, _, interrupted := LoadScyllaBackup(cancelled, keys, "team-a", bundle)
	if noKeys == nil || !errors.Is(absent, os.ErrNotExist) || !errors.Is(interrupted, context.Canceled) {
		t.Fatalf("unreadable bundle was accepted: %v %v %v", noKeys, absent, interrupted)
	}
	binding, err := scyllaSnapshotBinding(manifest)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := keys.Seal(scyllaSnapshotScope, "team-a", binding, []byte(`{"tenant":"team-b","catalog_version":3}`))
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(sealed)
	manifest.Files[0].Size, manifest.Files[0].SHA256 = int64(len(sealed)), hex.EncodeToString(digest[:])
	if err := os.WriteFile(filepath.Join(bundle, scyllaSnapshotArchive), sealed, 0600); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(bundle, snapshotManifest)
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	_, archive, mismatch := LoadScyllaBackup(ctx, keys, "team-a", bundle)
	if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	_, _, corrupt := LoadScyllaBackup(ctx, keys, "team-a", bundle)

	// then
	if !errors.Is(mismatch, ErrScyllaBackupIntegrity) || archive.Tenant != "" || corrupt == nil {
		t.Fatalf("inconsistent bundle produced an archive: %+v %v %v", archive, mismatch, corrupt)
	}
}
