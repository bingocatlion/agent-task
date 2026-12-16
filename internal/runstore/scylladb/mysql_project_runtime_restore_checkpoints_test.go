// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

func TestMySQLScyllaRuntimeRestoreCheckpointTypedAuditRows(t *testing.T) {
	const projectID, runID = "fixture-project", "run-original-published"
	instant := time.Date(2026, 12, 16, 1, 2, 3, 456000000, time.UTC)
	archive := []byte("ordinary checkpoint from audited SQL")
	archiveID := strings.Repeat("ab", 24)
	columns := strings.Fields("run_id archive_id archive_bytes archive_chunks save_failures save_retry_at archive sha256 last_used_at saved_at follow_up error lease_handoff_id lease_token lease_until lease_renewed_at restore_status restore_started restore_error released_at")
	rows := map[string]executionstorage.MySQLReverseStageRow{
		scyllaRuntimeRestoreCheckpointHead: {Table: scyllaRuntimeRestoreCheckpointHead, Columns: columns,
			Values: []any{runID, archiveID, int64(len(archive)), int64(1), int64(0), nil, nil, artifactDigest(archive), instant, instant, false, "", "", "", nil, instant, "", nil, "", nil}},
		scyllaRuntimeRestoreCheckpointChunk: {Table: scyllaRuntimeRestoreCheckpointChunk, Columns: strings.Fields("run_id archive_id sequence data created_at"),
			Values: []any{runID, archiveID, int64(0), archive, instant}},
	}
	read := func(_ context.Context, table string, visit func(executionstorage.MySQLReverseStageRow) error) error {
		return visit(rows[table])
	}
	delta := scyllaRuntimeRestoreDelta{previous: map[string]map[string]string{}, added: map[string][]scyllaRuntimeRestoreRow{}}
	proof := executionstorage.ScyllaMySQLReverseSourceProof{ProjectID: projectID, Format: executionstorage.ScyllaMySQLReverseNativeIssueFormat}
	if err := delta.compare(t.Context(), proof, nil, map[string]int{scyllaRuntimeRestoreCheckpointHead: 1, scyllaRuntimeRestoreCheckpointChunk: 1}, read); err != nil {
		t.Fatal(err)
	}
	digest := strings.Repeat("a", 64)
	migration := MySQLScyllaProjectMigration{BatchID: "sql065_fixture", ProjectID: projectID,
		SourceIdentitySHA256: digest, SourceSHA256: digest, TargetIdentitySHA256: digest}
	native, err := newScyllaRuntimeRestoreNativeInventory(proof.Format, nil)
	if err != nil {
		t.Fatal(err)
	}
	projected, err := delta.checkpoints.project(t.Context(), migration, []MySQLScyllaRuntimeRestoreRun{{RunID: runID}}, nil, native)
	if err != nil || len(projected) != 1 || projected[0].RunID != runID || projected[0].NativeChunks != 1 ||
		projected[0].ArchiveSHA256 != artifactDigest(archive) || !validMySQLHistorySHA256(projected[0].OriginalManifestSHA256) {
		t.Fatalf("audited SQL checkpoint did not reach the native plan: %+v %v", projected, err)
	}
	if digest, counts, err := native.digest(); err != nil || counts[checkpointArchiveChunkTable] != 2 || !validMySQLHistorySHA256(digest) {
		t.Fatalf("workspace archive bytes and marker are missing from the native write inventory: %+v %v", counts, err)
	}
	if digest, counts, err := native.addHistorical(migration, delta.historical); err != nil || counts[scyllaRuntimeRestoreCheckpointHead] != 1 ||
		counts[scyllaRuntimeRestoreCheckpointChunk] != 1 || !validMySQLHistorySHA256(digest) {
		t.Fatalf("exact ordinary workspace SQL metadata is missing from the historical archive: %+v %v", counts, err)
	}
	if _, counts, err := native.digest(); err != nil || counts[mySQLStageRowsTable] != 2 {
		t.Fatalf("ordinary workspace metadata had no immutable archive coordinates: %+v %v", counts, err)
	}
}

func TestMySQLScyllaRuntimeRestoreCheckpointProjection(t *testing.T) {
	const runID = "run-original-applied"
	savedAt := time.Date(2026, 12, 16, 1, 2, 3, 456789000, time.UTC)
	digest := strings.Repeat("a", 64)
	migration := MySQLScyllaProjectMigration{BatchID: "sql065_fixture", ProjectID: "fixture-project",
		SourceIdentitySHA256: digest, SourceSHA256: digest, TargetIdentitySHA256: digest}
	runs := []MySQLScyllaRuntimeRestoreRun{{RunID: runID}}
	archiveID := strings.Repeat("ab", 24)
	first := bytes.Repeat([]byte{0xff}, mySQLRuntimeRestoreCheckpointChunkBytes)
	last := []byte{0x00, 0x8e, 0xff}
	streamSHA := artifactDigest(append(bytes.Clone(first), last...))
	evidence := scyllaRuntimeRestoreRow{runID: runID, digest: digest}
	makeStore := func() *scyllaRuntimeRestoreCheckpoints {
		return &scyllaRuntimeRestoreCheckpoints{byRun: map[string]*scyllaRuntimeRestoreCheckpoint{}, remaining: scyllaReverseMaxNativeBytes}
	}
	head := func(id string, data any, size, count int64, sha string) executionstorage.MySQLReverseStageRow {
		return executionstorage.MySQLReverseStageRow{Table: scyllaRuntimeRestoreCheckpointHead,
			Columns: []string{"run_id", "archive_id", "archive_bytes", "archive_chunks", "archive", "sha256", "saved_at", "lease_renewed_at"},
			Values:  []any{runID, id, size, count, data, sha, savedAt, savedAt.Add(-time.Second)}}
	}
	chunk := func(sequence int64, data []byte, id string) executionstorage.MySQLReverseStageRow {
		return executionstorage.MySQLReverseStageRow{Table: scyllaRuntimeRestoreCheckpointChunk,
			Columns: []string{"run_id", "archive_id", "sequence", "data", "created_at"},
			Values:  []any{runID, id, sequence, data, savedAt}}
	}
	t.Run("inline preserves source digest and exact microseconds", func(t *testing.T) {
		store := makeStore()
		if err := store.capture(head("", last, 0, 0, artifactDigest(last)), evidence); err != nil {
			t.Fatal(err)
		}
		report, err := store.project(t.Context(), migration, runs, nil, nil)
		if err != nil || len(report) != 1 {
			t.Fatalf("inline projection: %+v %v", report, err)
		}
		item := report[0]
		if item.RunID != runID || item.OriginalArchiveID != "" || item.ArchiveBytes != int64(len(last)) || item.ArchiveSHA256 != artifactDigest(last) ||
			item.OriginalChunks != 0 || item.NativeChunks != 1 || !item.SavedAt.Equal(savedAt) || !validMySQLHistorySHA256(item.NativeRowsSHA256) {
			t.Fatalf("invalid inline archive projection: %+v", item)
		}
		if _, err := store.project(t.Context(), migration, nil, nil, nil); err == nil {
			t.Fatal("projected a checkpoint outside the added Run cohort")
		}
	})
	t.Run("stream verifies every byte and exact native partition", func(t *testing.T) {
		store := makeStore()
		if err := store.capture(head(archiveID, nil, int64(len(first)+len(last)), 2, streamSHA), evidence); err != nil {
			t.Fatal(err)
		}
		if _, err := store.project(t.Context(), migration, runs, nil, nil); err == nil {
			t.Fatal("projected a stream missing its original chunks")
		}
		for _, item := range []executionstorage.MySQLReverseStageRow{chunk(1, last, archiveID), chunk(0, first, archiveID)} {
			if err := store.capture(item, evidence); err != nil {
				t.Fatal(err)
			}
		}
		report, err := store.project(t.Context(), migration, runs, nil, nil)
		if err != nil || len(report) != 1 || report[0].OriginalArchiveID != archiveID || report[0].ArchiveSHA256 != streamSHA ||
			report[0].OriginalChunks != 2 || report[0].NativeChunks != 5 || report[0].OriginalManifestSHA256 != digest {
			t.Fatalf("stream projection: %+v %v", report, err)
		}
		replayed, err := store.project(t.Context(), migration, runs, nil, nil)
		if err != nil || len(replayed) != 1 || replayed[0] != report[0] {
			t.Fatalf("stream replay changed exact coordinates: %+v %v", replayed, err)
		}
		id, err := gocql.ParseUUID(report[0].NativeArchiveID)
		if err != nil {
			t.Fatal(err)
		}
		collision := []executionstorage.ScyllaMySQLNativeRow{{Table: checkpointArchiveChunkTable,
			Columns: []string{`"archive_id"`}, Cells: [][]byte{id[:]}}}
		if _, err := store.project(t.Context(), migration, runs, collision, nil); err == nil {
			t.Fatal("projected a stream into a sealed chunk partition")
		}
		store.byRun[runID].chunks[0][0] = 42
		if _, err := store.project(t.Context(), migration, runs, nil, nil); err == nil {
			t.Fatal("accepted modified checkpoint bytes")
		}
	})
	t.Run("refuses ambiguous row ownership and active or unrecoverable checkpoints", func(t *testing.T) {
		store := makeStore()
		leased := head("", last, int64(len(last)), 0, artifactDigest(last))
		leased.Columns, leased.Values = append(leased.Columns, "lease_until"), append(leased.Values, savedAt.Add(-time.Minute))
		if err := store.capture(leased, evidence); err == nil {
			t.Fatal("accepted a persisted lease, even though its deadline is in the past")
		}
		restoring := head("", last, int64(len(last)), 0, artifactDigest(last))
		restoring.Columns, restoring.Values = append(restoring.Columns, "restore_status"), append(restoring.Values, "restoring")
		if err := store.capture(restoring, evidence); err == nil {
			t.Fatal("accepted an unfinished checkpoint restore")
		}
		if err := store.capture(head(archiveID, []byte{}, int64(len(last)), 1, artifactDigest(last)), evidence); err == nil {
			t.Fatal("treated a stored empty inline blob as the streamed SQL NULL marker")
		}
		if err := store.capture(chunk(0, last, archiveID), evidence); err == nil {
			t.Fatal("accepted checkpoint chunks without their manifest")
		}
		if err := store.capture(head(archiveID, nil, int64(len(last)), 1, artifactDigest(last)), evidence); err != nil {
			t.Fatal(err)
		}
		if err := store.capture(chunk(0, last, strings.Repeat("cd", 24)), evidence); err == nil {
			t.Fatal("attached a chunk from another original archive ID")
		}
	})
}
