// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runtime"
	"github.com/gocql/gocql"
	"golang.org/x/sync/errgroup"
)

type checkpointPatternReader struct {
	left, offset int64
	lastError    error
}

func (r *checkpointPatternReader) Read(p []byte) (int, error) {
	n := int(min(r.left, int64(len(p))))
	for i := range n {
		p[i] = byte((r.offset + int64(i)) % 251)
	}
	r.left -= int64(n)
	r.offset += int64(n)
	if r.left == 0 {
		if r.lastError != nil {
			return n, r.lastError
		}
		return n, io.EOF
	}
	return n, nil
}

type checkpointMustNotRead struct{ t *testing.T }

func (r checkpointMustNotRead) Read([]byte) (int, error) {
	r.t.Error("invalid coordinate or completed replay consumed its input")
	return 0, errors.New("unexpected checkpoint source read")
}

func newCheckpointArchiveFixture(t *testing.T, size int64) NativeWorkspaceCheckpointArchive {
	t.Helper()
	id, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.New()
	if n, err := io.Copy(digest, &checkpointPatternReader{left: size}); err != nil || n != size {
		t.Fatalf("prepare archive digest: read=%d err=%v", n, err)
	}
	return NativeWorkspaceCheckpointArchive{ID: id, Size: size, SHA256: hex.EncodeToString(digest.Sum(nil))}
}

func checkpointsInTwoSessions(t *testing.T) (context.Context, *CheckpointArchivesRepo, *CheckpointArchivesRepo, string, string) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	first, err := OpenCheckpointArchivesRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	peer, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	second, err := OpenCheckpointArchivesRepo(ctx, peer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	_, source := createScyllaRun(t, ctx, first.runs, "archive-run", "running")
	_, other := createScyllaRun(t, ctx, second.runs, "archive-other-run", "running")
	return ctx, first, second, source.ID, other.ID
}

func TestScyllaExecutionCheckpointArchiveStreamsAcrossBucketsAndChecksIdentity(t *testing.T) {
	ctx, first, peer, runID, otherID := checkpointsInTwoSessions(t)
	archive := newCheckpointArchiveFixture(t, int64(domain.MaxSOPArtifactBytes)+137)
	if archive.Size <= 2*checkpointArchiveChunksPerBucket*checkpointArchiveChunkBytes {
		t.Fatal("fixture must cross multiple physical bucket boundaries")
	}
	if err := first.StageCheckpointArchive(ctx, runID, archive, &checkpointPatternReader{left: archive.Size}); err != nil {
		t.Fatal(err)
	}
	if err := peer.runs.verifyNativeCheckpointArchive(ctx, runID, archive); err != nil {
		t.Fatalf("complete manifest not usable by run CAS: %v", err)
	}
	if err := peer.StageCheckpointArchive(ctx, runID, archive, checkpointMustNotRead{t}); err != nil {
		t.Fatalf("exact completed archive reupload consumed or changed the record: %v", err)
	}
	if _, err := peer.OpenCheckpointArchive(ctx, otherID, archive); !errors.Is(err, ErrCheckpointArchiveConflict) {
		t.Fatalf("cross-run archive read: %v", err)
	}
	changed := archive
	changed.Size--
	if err := peer.StageCheckpointArchive(ctx, runID, changed, checkpointMustNotRead{t}); !errors.Is(err, ErrCheckpointArchiveConflict) {
		t.Fatalf("immutable archive coordinate changed: %v", err)
	}
	if removed, err := peer.DiscardUnfinishedCheckpointArchive(ctx, runID, archive); removed || err != nil {
		t.Fatalf("discard reached a completed archive: %t %v", removed, err)
	}
	body, err := peer.OpenCheckpointArchive(ctx, runID, archive)
	if err != nil {
		t.Fatal(err)
	}
	received := sha256.New()
	count, err := io.Copy(received, body)
	_ = body.Close()
	if err != nil || count != archive.Size || hex.EncodeToString(received.Sum(nil)) != archive.SHA256 {
		t.Fatalf("wrong workspace bytes after chunked read: length=%d err=%v", count, err)
	}
	// Corrupt the tail and its per-chunk hash. The complete archive hash still
	// prevents the consumer from accepting a modified checkpoint.
	last := int((archive.Size - 1) / checkpointArchiveChunkBytes)
	wrongTail := make([]byte, archive.Size-int64(last)*checkpointArchiveChunkBytes)
	query := `UPDATE ` + first.table + ` SET data=?,sha256=? WHERE archive_id=? AND bucket=? AND chunk_index=?`
	if err := first.runs.query(ctx, query, wrongTail, artifactDigest(wrongTail), archive.ID,
		last/checkpointArchiveChunksPerBucket, last).Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec(); err != nil {
		t.Fatal(err)
	}
	broken, err := peer.OpenCheckpointArchive(ctx, runID, archive)
	if err != nil {
		t.Fatal(err)
	}
	defer broken.Close()
	count, err = io.Copy(io.Discard, broken)
	if !errors.Is(err, ErrCheckpointArchiveInvalid) || count != int64(last)*checkpointArchiveChunkBytes {
		t.Fatalf("corrupt tail escaped aggregate validation: emitted=%d err=%v", count, err)
	}
}

func TestScyllaExecutionCheckpointArchiveExactFailureReplayAndDiscard(t *testing.T) {
	ctx, first, peer, runID, _ := checkpointsInTwoSessions(t)
	archive := newCheckpointArchiveFixture(t, 2*checkpointArchiveChunkBytes)
	lateFailure := errors.New("fixture failed at exact input boundary")
	broken := &checkpointPatternReader{left: archive.Size, lastError: lateFailure}
	if err := first.StageCheckpointArchive(ctx, runID, archive, broken); !errors.Is(err, lateFailure) {
		t.Fatalf("late source error was suppressed: %v", err)
	}
	if err := peer.runs.verifyNativeCheckpointArchive(ctx, runID, archive); !errors.Is(err, ErrCheckpointArchiveMissing) {
		t.Fatalf("partial upload could be published: %v", err)
	}
	if _, found, err := peer.row(ctx, archive.ID, 0, 0, gocql.LocalQuorum); err != nil || !found {
		t.Fatalf("fixture failed before staging the first chunk: %t %v", found, err)
	}
	group, work := errgroup.WithContext(ctx)
	for _, store := range []*CheckpointArchivesRepo{first, peer} {
		group.Go(func() error {
			return store.StageCheckpointArchive(work, runID, archive, &checkpointPatternReader{left: archive.Size})
		})
	}
	if err := group.Wait(); err != nil {
		t.Fatalf("concurrent exact upload did not reconcile: %v", err)
	}
	if err := first.runs.verifyNativeCheckpointArchive(ctx, runID, archive); err != nil {
		t.Fatal(err)
	}

	abandoned := newCheckpointArchiveFixture(t, archive.Size+7)
	if err := peer.StageCheckpointArchive(ctx, runID, abandoned, &checkpointPatternReader{left: archive.Size}); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("short archive accepted: %v", err)
	}
	for range 2 {
		if removed, err := first.DiscardUnfinishedCheckpointArchive(ctx, runID, abandoned); err != nil || !removed {
			t.Fatalf("unfinished cleanup did not reconcile: removed=%t err=%v", removed, err)
		}
	}
	if _, found, err := peer.row(ctx, abandoned.ID, 0, 0, gocql.LocalQuorum); err != nil || found {
		t.Fatalf("aborted upload left a reachable chunk: found=%t err=%v", found, err)
	}
	if err := peer.StageCheckpointArchive(ctx, runID, abandoned, checkpointMustNotRead{t}); !errors.Is(err, ErrCheckpointArchiveConflict) {
		t.Fatalf("retired writer resurrected a discarded archive: %v", err)
	}
	tooLarge := abandoned
	tooLarge.Size = int64(runtime.WorkspaceCheckpointArchiveMaxBytes) + 1
	if err := first.StageCheckpointArchive(ctx, runID, tooLarge, checkpointMustNotRead{t}); !errors.Is(err, ErrCheckpointArchiveInvalid) {
		t.Fatalf("archive size limit was not checked before streaming: %v", err)
	}
	trailing := newCheckpointArchiveFixture(t, 1)
	if err := first.StageCheckpointArchive(ctx, runID, trailing, &checkpointPatternReader{left: 2}); !errors.Is(err, ErrCheckpointArchiveInvalid) {
		t.Fatalf("declared archive accepted trailing data: %v", err)
	}
	invalidDigest := newCheckpointArchiveFixture(t, 1)
	invalidDigest.SHA256 = strings.Repeat("f", 64)
	if err := first.StageCheckpointArchive(ctx, runID, invalidDigest, &checkpointPatternReader{left: 1}); !errors.Is(err, ErrCheckpointArchiveConflict) {
		t.Fatalf("wrong archive hash accepted: %v", err)
	}
}
