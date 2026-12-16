// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"maps"
	"slices"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runtime"

	"github.com/gocql/gocql"
)

const (
	scyllaRuntimeRestoreCheckpointHead  = "run_workspace_checkpoints"
	scyllaRuntimeRestoreCheckpointChunk = "run_workspace_checkpoint_chunks"
	// The ordinary MySQL reader splits a streamed archive at 4 MiB. The
	// historical ScyllaDB representation rebuckets that same stream at 1 MiB.
	mySQLRuntimeRestoreCheckpointChunkBytes = 4 << 20
)

var errScyllaRuntimeRestoreCheckpoint = errors.New("SQL 065 restore requires a complete, lease-free ordinary MySQL workspace archive for the exact added Run")

type MySQLScyllaRuntimeRestoreCheckpoint struct {
	RunID                  string    `json:"runId"`
	OriginalArchiveID      string    `json:"originalArchiveId,omitempty"`
	SavedAt                time.Time `json:"savedAt"`
	ArchiveBytes           int64     `json:"archiveBytes"`
	ArchiveSHA256          string    `json:"archiveSha256"`
	OriginalChunks         int       `json:"originalChunks"`
	NativeArchiveID        string    `json:"nativeArchiveId"`
	NativeChunks           int       `json:"nativeChunks"`
	NativeRowsSHA256       string    `json:"nativeRowsSha256"`
	OriginalManifestSHA256 string    `json:"originalManifestSha256"`
}

type scyllaRuntimeRestoreCheckpoints struct {
	byRun     map[string]*scyllaRuntimeRestoreCheckpoint
	remaining int64
}

type scyllaRuntimeRestoreCheckpoint struct {
	plan   MySQLScyllaRuntimeRestoreCheckpoint
	chunks [][]byte
}

func (c *scyllaRuntimeRestoreCheckpoints) capture(row executionstorage.MySQLReverseStageRow, evidence scyllaRuntimeRestoreRow) error {
	if row.Table == scyllaRuntimeRestoreCheckpointChunk {
		return c.captureChunk(row, evidence.runID)
	}
	archive, _ := scyllaRuntimeRestoreCell(row, "archive").([]byte)
	archiveID := scyllaRuntimeRestoreText(row, "archive_id")
	size, _ := scyllaRuntimeRestoreCell(row, "archive_bytes").(int64)
	count, _ := scyllaRuntimeRestoreCell(row, "archive_chunks").(int64)
	savedAt, _ := scyllaRuntimeRestoreCell(row, "saved_at").(time.Time)
	restoreStatus := scyllaRuntimeRestoreText(row, "restore_status")
	digest := scyllaRuntimeRestoreText(row, "sha256")
	if c.byRun[evidence.runID] != nil || !validMySQLHistorySHA256(digest) || savedAt.IsZero() ||
		scyllaRuntimeRestoreText(row, "lease_token") != "" || scyllaRuntimeRestoreText(row, "lease_handoff_id") != "" ||
		scyllaRuntimeRestoreCell(row, "lease_until") != nil || scyllaRuntimeRestoreCell(row, "save_retry_at") != nil ||
		scyllaRuntimeRestoreText(row, "error") != "" || scyllaRuntimeRestoreText(row, "restore_error") != "" ||
		restoreStatus != "" && restoreStatus != "ready" {
		return errScyllaRuntimeRestoreCheckpoint
	}
	if failures, _ := scyllaRuntimeRestoreCell(row, "save_failures").(int64); failures != 0 {
		return errScyllaRuntimeRestoreCheckpoint
	}
	if archiveID == "" {
		// Legacy inline snapshots can omit the redundant byte count. The
		// original typed row digest still preserves that distinction.
		if n := int64(len(archive)); n == 0 || count != 0 || size != 0 && size != n || artifactDigest(archive) != digest {
			return errScyllaRuntimeRestoreCheckpoint
		} else {
			size = n
		}
	} else {
		id, err := hex.DecodeString(archiveID)
		if err != nil || len(id) != 24 || hex.EncodeToString(id) != archiveID || archive != nil || size <= 0 ||
			size > runtime.WorkspaceCheckpointArchiveMaxBytes || count != (size+mySQLRuntimeRestoreCheckpointChunkBytes-1)/mySQLRuntimeRestoreCheckpointChunkBytes {
			return errScyllaRuntimeRestoreCheckpoint
		}
	}
	c.remaining -= size
	if c.remaining < 0 {
		return errors.New("SQL 065 restore exceeds its bounded ordinary workspace checkpoint projection")
	}
	checkpoint := &scyllaRuntimeRestoreCheckpoint{
		plan: MySQLScyllaRuntimeRestoreCheckpoint{RunID: evidence.runID, OriginalArchiveID: archiveID, SavedAt: savedAt.UTC(),
			ArchiveBytes: size, ArchiveSHA256: digest, OriginalChunks: int(count), OriginalManifestSHA256: evidence.digest,
			NativeChunks: int((size + checkpointArchiveChunkBytes - 1) / checkpointArchiveChunkBytes)},
	}
	checkpoint.chunks = make([][]byte, checkpoint.plan.NativeChunks)
	if archiveID == "" {
		checkpoint.captureBody(0, archive)
	}
	c.byRun[evidence.runID] = checkpoint
	return nil
}

func (c *scyllaRuntimeRestoreCheckpoints) captureChunk(row executionstorage.MySQLReverseStageRow, runID string) error {
	checkpoint := c.byRun[runID]
	archiveID := scyllaRuntimeRestoreText(row, "archive_id")
	sequence, sequenced := scyllaRuntimeRestoreCell(row, "sequence").(int64)
	created, _ := scyllaRuntimeRestoreCell(row, "created_at").(time.Time)
	body, _ := scyllaRuntimeRestoreCell(row, "data").([]byte)
	if checkpoint == nil || archiveID == "" || archiveID != checkpoint.plan.OriginalArchiveID ||
		!sequenced || sequence < 0 || sequence >= int64(checkpoint.plan.OriginalChunks) || created.IsZero() ||
		int64(len(body)) != min(int64(mySQLRuntimeRestoreCheckpointChunkBytes), checkpoint.plan.ArchiveBytes-sequence*mySQLRuntimeRestoreCheckpointChunkBytes) {
		return errScyllaRuntimeRestoreCheckpoint
	}
	start := int(sequence) * (mySQLRuntimeRestoreCheckpointChunkBytes / checkpointArchiveChunkBytes)
	if checkpoint.chunks[start] != nil {
		return errScyllaRuntimeRestoreCheckpoint
	}
	checkpoint.captureBody(start, body)
	return nil
}

func (c *scyllaRuntimeRestoreCheckpoint) captureBody(index int, data []byte) {
	for len(data) != 0 {
		count := min(len(data), checkpointArchiveChunkBytes)
		c.chunks[index] = slices.Clone(data[:count])
		data = data[count:]
		index++
	}
}

func (c *scyllaRuntimeRestoreCheckpoints) project(ctx context.Context, intent MySQLScyllaProjectMigration, runs []MySQLScyllaRuntimeRestoreRun,
	baseline []executionstorage.ScyllaMySQLNativeRow, inventory *scyllaRuntimeRestoreNativeInventory,
) ([]MySQLScyllaRuntimeRestoreCheckpoint, error) {
	if c == nil {
		return nil, nil
	}
	cohort := make(map[string]bool, len(runs))
	for _, run := range runs {
		cohort[run.RunID] = true
	}
	usedArchives := make(map[string]bool)
	for _, raw := range baseline {
		row := ScyllaMySQLReverseNativeRow(raw)
		if row.Table == checkpointArchiveChunkTable {
			usedArchives[string(row.cell("archive_id"))] = true
		}
	}
	reports := make([]MySQLScyllaRuntimeRestoreCheckpoint, 0, len(c.byRun))
	for _, runID := range slices.Sorted(maps.Keys(c.byRun)) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		checkpoint := c.byRun[runID]
		if !cohort[runID] {
			return nil, errScyllaRuntimeRestoreCheckpoint
		}
		id := mySQLStageUUID(intent.batchUUID().String(), intent.SourceSHA256, "ordinary-workspace-checkpoint", runID, checkpoint.plan.OriginalArchiveID, checkpoint.plan.OriginalManifestSHA256)
		if usedArchives[string(id[:])] {
			return nil, errors.New("SQL 065 restore would reuse a sealed ScyllaDB workspace checkpoint archive coordinate")
		}
		usedArchives[string(id[:])] = true
		rows, err := checkpoint.nativeRows(id)
		if err != nil {
			return nil, err
		}
		if inventory != nil {
			for _, row := range rows {
				if err := inventory.addWireRow(row); err != nil {
					return nil, err
				}
			}
		}
		report := checkpoint.plan
		report.NativeArchiveID = id.String()
		report.NativeRowsSHA256, err = executionstorage.HashScyllaMySQLNativeRows(scyllaReverseNativeInput(rows))
		if err != nil {
			return nil, err
		}
		reports = append(reports, report)
	}
	return reports, nil
}

// Native chunks can be owned by an immutable historical SQL 065 receipt. A
// MySQL archive does not confer a live native ScyllaDB checkpoint capability.
func (c *scyllaRuntimeRestoreCheckpoint) nativeRows(id gocql.UUID) ([]ScyllaMySQLReverseNativeRow, error) {
	archive := NativeWorkspaceCheckpointArchive{ID: id, Size: c.plan.ArchiveBytes, SHA256: c.plan.ArchiveSHA256}
	rows := make([]ScyllaMySQLReverseNativeRow, 0, len(c.chunks)+1)
	row := func(bucket, index int, digest string, data []byte) ScyllaMySQLReverseNativeRow {
		return ScyllaMySQLReverseNativeRow{Table: checkpointArchiveChunkTable,
			Columns: []string{`"archive_id"`, `"bucket"`, `"chunk_index"`, `"data"`, `"run_id"`, `"sha256"`},
			Cells: [][]byte{id[:], binary.BigEndian.AppendUint32(nil, uint32(int32(bucket))), binary.BigEndian.AppendUint32(nil, uint32(index)),
				data, []byte(c.plan.RunID), []byte(digest)},
		}
	}
	rows = append(rows, row(checkpointMarkerBucket, 0, archive.SHA256, checkpointArchiveMarker(archive, checkpointComplete)))
	for index, chunk := range c.chunks {
		rows = append(rows, row(index/checkpointArchiveChunksPerBucket, index, artifactDigest(chunk), chunk))
	}
	body := &reverseCheckpointBody{runID: c.plan.RunID, archive: archive, chunks: make([][]byte, len(c.chunks))}
	if err := verifyReverseCheckpointBodies(map[gocql.UUID]*reverseCheckpointBody{id: body}, rows); err != nil {
		return nil, errors.Join(errScyllaRuntimeRestoreCheckpoint, err)
	}
	return rows, nil
}
