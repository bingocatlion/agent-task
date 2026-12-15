// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/previewstore"

	"gorm.io/gorm"
)

func prepareSharedPreview(t *testing.T, store previewstore.Store, id string, content []byte, now time.Time) domain.RunPreview {
	t.Helper()
	pending := domain.RunPreview{ID: id, RunID: id, Status: domain.PreviewPending}
	if err := store.PutPreview(pending); err != nil {
		t.Fatal(err)
	}
	claimed, ok, err := store.ClaimPreviewArchive(id, now, now.Add(time.Minute))
	if err != nil || !ok {
		t.Fatalf("claim preview: %t %v", ok, err)
	}
	claimed.ContentSHA256 = fmt.Sprintf("%x", sha256.Sum256(content))
	claimed.StorageKey = claimed.ContentSHA256
	claimed.CompressedSize = int64(len(content))
	claimed.ExpiresAt = now.Add(time.Hour)
	return claimed
}

func testPreviewBlobReclamation(t *testing.T, first, peer *Store, now time.Time) {
	var primary previewstore.Store = first.PreviewsRepo
	var secondary previewstore.Store = peer.PreviewsRepo
	t.Run("delete and expire preserve a shared archive", func(t *testing.T) {
		content := []byte("shared archived page")
		a := prepareSharedPreview(t, primary, "shared-archive-a", content, now)
		a.ExpiresAt = now.Add(time.Minute)
		b := prepareSharedPreview(t, secondary, "shared-archive-b", content, now)
		for _, p := range []domain.RunPreview{a, b} {
			if published, err := primary.PublishPreviewArchiveWithBlob(t.Context(), p, content, now); err != nil || !published {
				t.Fatalf("publish %s: %t %v", p.ID, published, err)
			}
		}
		// Older rows can address the object by digest alone.
		if err := first.DB.Model(&runPreviewRow{}).Where("id = ?", b.ID).
			Updates(map[string]any{"storage_key": "", "content_sha256": strings.ToUpper(b.ContentSHA256)}).Error; err != nil {
			t.Fatal(err)
		}
		if p, err := primary.ExpirePreview(a.ID, now); err != nil || p.ID != "" {
			t.Fatalf("unexpired preview was detached: %+v %v", p, err)
		}
		detached, err := secondary.ExpirePreview(a.ID, a.ExpiresAt)
		if err != nil || detached.ID != a.ID || detached.StorageKey != a.StorageKey {
			t.Fatalf("wrong expired preview or bundle: %+v %v", detached, err)
		}
		if err := primary.DeletePreviewBlob(detached.StorageKey); err != nil {
			t.Fatal(err)
		}
		if data, _, found := secondary.PreviewBlob(b.StorageKey); !found || !bytes.Equal(data, content) {
			t.Fatal("expired preview deleted the other preview's archive")
		}
		detached, err = primary.DeletePreview(b.ID)
		if err != nil || detached.ID != b.ID || !strings.EqualFold(detached.ContentSHA256, b.StorageKey) {
			t.Fatalf("delete did not return the legacy digest: %+v %v", detached, err)
		}
		if err := secondary.DeletePreviewBlob(detached.ContentSHA256); err != nil {
			t.Fatal(err)
		}
		if _, _, found := primary.PreviewBlob(b.StorageKey); found {
			t.Fatal("last reference was removed but its archive survived")
		}
	})

	t.Run("collection races publication of the same digest", func(t *testing.T) {
		for round := range 12 {
			id := fmt.Sprintf("preview-reclaim-race-%02d", round)
			content := []byte("same digest per race: " + id)
			claim := prepareSharedPreview(t, primary, id, content, now)
			if err := secondary.PutPreviewBlob(claim.StorageKey, content); err != nil {
				t.Fatal(err)
			}
			start := make(chan struct{})
			var wg sync.WaitGroup
			var published bool
			var publishErr, cleanupErr error
			wg.Go(func() {
				<-start
				published, publishErr = primary.PublishPreviewArchiveWithBlob(t.Context(), claim, content, now)
			})
			wg.Go(func() {
				<-start
				cleanupErr = secondary.DeletePreviewBlob(claim.StorageKey)
			})
			close(start)
			wg.Wait()
			if !published || publishErr != nil || cleanupErr != nil {
				t.Fatalf("round %d publish=%t %v collect=%v", round, published, publishErr, cleanupErr)
			}
			if p, found := secondary.Preview(claim.ID); !found || p.Status != domain.PreviewReady {
				t.Fatalf("round %d lost ready reference: %+v", round, p)
			}
			if data, size, found := secondary.PreviewBlob(claim.StorageKey); !found || size != int64(len(content)) || !bytes.Equal(data, content) {
				t.Fatalf("round %d lost referenced archive", round)
			}
		}
	})

	t.Run("stale lease and failed blob write leave no partial publish", func(t *testing.T) {
		content := []byte("rejected preview archive")
		stale := prepareSharedPreview(t, primary, "atomic-preview-stale", content, now)
		reclaimAt := stale.ArchiveLeaseUntil
		if _, claimed, err := secondary.ClaimPreviewArchive(stale.ID, reclaimAt, reclaimAt.Add(time.Minute)); err != nil || !claimed {
			t.Fatalf("claim newer attempt: %t %v", claimed, err)
		}
		if published, err := primary.PublishPreviewArchiveWithBlob(t.Context(), stale, content, reclaimAt); err != nil || published {
			t.Fatalf("stale attempt published: %t %v", published, err)
		}
		if _, _, found := secondary.PreviewBlob(stale.StorageKey); found {
			t.Fatal("stale attempt left an unreferenced blob")
		}

		claim := prepareSharedPreview(t, primary, "atomic-preview-failed", content, now)
		const callback = "test:reject-preview-blob-insert"
		failure := errors.New("injected preview blob write failure")
		if err := first.DB.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
			if tx.Statement.Table == "preview_blobs" {
				tx.AddError(failure)
			}
		}); err != nil {
			t.Fatal(err)
		}
		defer first.DB.Callback().Create().Remove(callback)
		if published, err := primary.PublishPreviewArchiveWithBlob(t.Context(), claim, content, now); !errors.Is(err, failure) || published {
			t.Fatalf("partial write: %t %v", published, err)
		}
		if p, found := secondary.Preview(claim.ID); !found || p.Status != domain.PreviewArchiving || p.StorageKey != "" {
			t.Fatalf("failed blob write changed preview metadata: %+v", p)
		}
		if _, _, found := secondary.PreviewBlob(claim.StorageKey); found {
			t.Fatal("failed publish retained a blob")
		}
	})
}
