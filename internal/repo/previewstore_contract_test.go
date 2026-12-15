// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/previewstore"
)

func TestSQLitePreviewStoreContract(t *testing.T) {
	testPreviewStoreContract(t, openSQLiteContractFixture(t))
}

func TestPostgresPreviewStoreContract(t *testing.T) {
	testPreviewStoreContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_PREVIEWSTORE_DSN"))
}

func TestMySQLPreviewStoreContract(t *testing.T) {
	testPreviewStoreContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_PREVIEWSTORE_DSN"))
}

func testPreviewStoreContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	peer, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	var primary previewstore.Store = first.PreviewsRepo
	var secondary previewstore.Store = peer.PreviewsRepo
	now := time.Now().UTC().Truncate(time.Second)

	t.Run("concurrent local claims and expired owner", func(t *testing.T) {
		pending := domain.RunPreview{ID: "preview-contract-local", RunID: "run-contract-local",
			Status: domain.PreviewPending, CreatedAt: now}
		if _, found := primary.Preview(pending.ID); found {
			t.Fatal("expected a fresh preview fixture")
		}
		if err := primary.PutPreview(pending); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		var claims [8]domain.RunPreview
		var failures [8]error
		stores := [2]previewstore.Store{primary, secondary}
		start := make(chan struct{})
		for i := range claims {
			wg.Go(func() {
				<-start
				preview, claimed, err := stores[i%len(stores)].ClaimPreviewArchive(pending.ID, now, now.Add(time.Minute))
				failures[i] = err
				if claimed {
					claims[i] = preview
				}
			})
		}
		close(start)
		wg.Wait()
		var original domain.RunPreview
		for i := range claims {
			if failures[i] != nil {
				t.Fatalf("claim %d: %v", i, failures[i])
			}
			if claims[i].ID != "" {
				if original.ID != "" {
					t.Fatal("multiple owners acquired a local preview")
				}
				original = claims[i]
			}
		}
		if original.ID == "" || !original.ArchiveLeaseUntil.Equal(now.Add(time.Minute)) {
			t.Fatalf("expected one persisted lease: %+v", original)
		}
		if published, err := primary.PublishPreviewArchive(original, original.ArchiveLeaseUntil); err != nil || published {
			t.Fatalf("expired owner published without a successor: %t %v", published, err)
		}
		takeover := original.ArchiveLeaseUntil
		current, claimed, err := secondary.ClaimPreviewArchive(pending.ID, takeover, takeover.Add(time.Minute))
		if err != nil || !claimed || current.ArchiveLeaseUntil.Equal(original.ArchiveLeaseUntil) {
			t.Fatalf("reclaim: %+v %t %v", current, claimed, err)
		}
		if published, err := primary.PublishPreviewArchive(original, takeover); err != nil || published {
			t.Fatalf("old owner published over the successor: %t %v", published, err)
		}
		for _, status := range []string{domain.PreviewFailed, domain.PreviewSkipped} {
			if closed, err := primary.ClosePreviewArchive(original, status, "stale", takeover); err != nil || closed {
				t.Fatalf("old owner ended successor as %s: %t %v", status, closed, err)
			}
		}
		if err := primary.UpdatePreviewBackendURL(pending.ID, "https://example.test/current"); err != nil {
			t.Fatal(err)
		}
		content := []byte("preview archive fixture")
		sum := fmt.Sprintf("%x", sha256.Sum256(content))
		if err := primary.PutPreviewBlob(sum, content); err != nil {
			t.Fatal(err)
		}
		current.StorageKey, current.ContentSHA256 = sum, sum
		current.CompressedSize, current.FileCount = int64(len(content)), 1
		if published, err := secondary.PublishPreviewArchive(current, takeover.Add(time.Second)); err != nil || !published {
			t.Fatalf("current owner publish: %t %v", published, err)
		}
		got, exists := primary.PreviewByRun(pending.RunID)
		if !exists || got.Status != domain.PreviewReady || got.StorageKey != sum || !got.ArchiveLeaseUntil.IsZero() ||
			got.BackendURL != "https://example.test/current" {
			t.Fatalf("published metadata: %+v", got)
		}
		if blob, size, exists := secondary.PreviewBlob(sum); !exists || !bytes.Equal(blob, content) || size != int64(len(content)) {
			t.Fatalf("unexpected blob: %d bytes (%t)", size, exists)
		}
	})

	t.Run("runner token rotation and session deletion", func(t *testing.T) {
		old := domain.RunPreview{ID: "preview-contract-runner", RunID: "run-contract-runner",
			Status: domain.PreviewArchiving, UploadTokenHash: strings.Repeat("a", 64), UploadExpiresAt: now.Add(time.Hour)}
		if err := primary.PutPreview(old); err != nil {
			t.Fatal(err)
		}
		current := old
		current.UploadTokenHash = strings.Repeat("b", 64)
		if err := secondary.PutPreview(current); err != nil {
			t.Fatal(err)
		}
		if _, claimed, err := primary.ClaimPreviewArchive(old.ID, now, now.Add(time.Minute)); err != nil || claimed {
			t.Fatalf("local worker reclaimed runner upload: %t %v", claimed, err)
		}
		if published, err := primary.PublishPreviewArchive(old, now); err != nil || published {
			t.Fatalf("obsolete upload token published preview: %t %v", published, err)
		}
		if closed, err := primary.ClosePreviewArchive(old, domain.PreviewFailed, "old upload", now); err != nil || closed {
			t.Fatalf("obsolete upload token closed preview: %t %v", closed, err)
		}
		if published, err := secondary.PublishPreviewArchive(current, now); err != nil || !published {
			t.Fatalf("current token publish: %t %v", published, err)
		}
		if ready, exists := primary.Preview(old.ID); !exists || ready.Status != domain.PreviewReady || ready.UploadTokenHash != "" {
			t.Fatalf("upload token was not consumed: %+v", ready)
		}
		session := domain.PreviewSession{ID: "preview-contract-session", PreviewID: old.ID, TokenHash: strings.Repeat("c", 64)}
		if err := primary.PutPreviewSession(session); err != nil {
			t.Fatal(err)
		}
		if err := secondary.RevokePreviewSessionForPreview("different-preview", session.ID, now); err != nil {
			t.Fatal(err)
		}
		if stored, exists := primary.PreviewSessionByTokenHash(session.TokenHash); !exists || !stored.RevokedAt.IsZero() {
			t.Fatal("a different preview revoked the session")
		}
		if err := secondary.RevokePreviewSessionForPreview(old.ID, session.ID, now); err != nil {
			t.Fatal(err)
		}
		if stored, exists := primary.PreviewSessionByTokenHash(session.TokenHash); !exists || !stored.RevokedAt.Equal(now) {
			t.Fatal("the selected preview revocation was not visible to a peer")
		}
		if _, err := secondary.DeletePreview(old.ID); err != nil {
			t.Fatal(err)
		}
		if _, exists := primary.PreviewSessionByTokenHash(session.TokenHash); exists {
			t.Fatal("preview deletion kept session")
		}
		if err := primary.PutPreviewSession(session); err == nil {
			t.Fatal("a late request created a session for a deleted preview")
		}
		if published, err := primary.PublishPreviewArchive(current, now); err != nil || published {
			t.Fatalf("late upload restored deleted preview: %t %v", published, err)
		}
	})
	testPreviewBlobReclamation(t, first, peer, now)
}
