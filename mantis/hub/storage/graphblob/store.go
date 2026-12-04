// SPDX-License-Identifier: GPL-3.0-only
package graphblob

import (
	"context"
	"io"
	"time"
)

// Store keeps immutable graph objects by repository namespace and the digest
// of their stored bytes. Put must complete a durable write before it succeeds.
// Callers coordinate publication, backup and garbage collection against the
// authoritative metadata. The adapter checks a candidate's identity again at
// removal so a replacement observed after List is preserved.
type Store interface {
	Put(ctx context.Context, repository, digest string, body []byte) error
	Open(ctx context.Context, repository, digest string) (io.ReadCloser, error)
	Remove(ctx context.Context, repository, digest string) error
	List(ctx context.Context, repository string) ([]Candidate, error)
	RemoveCandidate(ctx context.Context, repository string, candidate Candidate) (bool, error)
}

// LockingStore serializes artifact users and maintenance across Hub processes on the shared volume.
type LockingStore interface {
	Store
	TryLock(ctx context.Context, namespace string, exclusive bool) (io.Closer, error)
}

// Candidate identifies an object version observed during a retention scan.
// ContentDigest is empty for incomplete staging objects. Callers pass the
// candidate back to the adapter that listed it to check the observed version.
type Candidate interface {
	ContentDigest() string
	ModifiedAt() time.Time
}

// JournalCandidate has an adapter-stable locator for resuming a reserved batch.
// The locator is only compared to a freshly listed candidate, never used as a path.
type JournalCandidate interface {
	Candidate
	RetentionName() string
	RetentionSize() int64
}

// IdentifiedJournalCandidate carries the physical object's identity across maintenance transactions.
type IdentifiedJournalCandidate interface {
	JournalCandidate
	RetentionIdentity() string
}

// JournalStore can make a previously retired object's absence durable before acknowledging replay.
type JournalStore interface {
	LockingStore
	SyncRepository(ctx context.Context, repository string) error
}
