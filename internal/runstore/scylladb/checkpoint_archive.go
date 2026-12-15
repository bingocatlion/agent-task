// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"strings"
	"time"

	"agentflow/internal/runtime"
	"github.com/gocql/gocql"
)

const (
	checkpointArchiveChunkTable           = "mantis_execution_workspace_checkpoint_chunks"
	checkpointArchiveChunkBytes           = 1 << 20
	checkpointArchiveChunksPerBucket      = 8
	checkpointMarkerBucket                = -1
	checkpointMarkerSize                  = 9 // State byte and big-endian archive length.
	checkpointStaging                byte = 1
	checkpointComplete               byte = 2
	checkpointAborted                byte = 3
)

var (
	ErrCheckpointArchiveInvalid  = errors.New("invalid ScyllaDB workspace checkpoint archive")
	ErrCheckpointArchiveConflict = errors.New("ScyllaDB workspace checkpoint archive does not match its original upload")
	ErrCheckpointArchiveMissing  = errors.New("ScyllaDB workspace checkpoint archive is unavailable")
	ErrCheckpointArchiveUnknown  = errors.New("ScyllaDB workspace checkpoint archive write could not be confirmed")
)

// CheckpointArchivesRepo stores immutable bodies, independently of the run
// transaction that exposes an archive to workspace readers.
type CheckpointArchivesRepo struct {
	runs  *RunsRepo
	table string
}

func OpenCheckpointArchivesRepo(ctx context.Context, session *gocql.Session, keyspace string) (*CheckpointArchivesRepo, error) {
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	if !runs.NativeWorkspaceCheckpointsEnabled() {
		return nil, errors.New("ScyllaDB workspace checkpoint archives require schema v16")
	}
	return &CheckpointArchivesRepo{runs: runs, table: qualifiedTable(keyspace, checkpointArchiveChunkTable)}, nil
}

// verifyNativeCheckpointArchive is called by the authoritative run CAS before
// exposing a capture. It reads only the immutable completion marker.
func (r *RunsRepo) verifyNativeCheckpointArchive(ctx context.Context, runID string, archive NativeWorkspaceCheckpointArchive) error {
	if !r.NativeWorkspaceCheckpointsEnabled() {
		return ErrCheckpointArchiveMissing
	}
	if err := checkpointArchiveCoordinate(runID, archive); err != nil {
		return err
	}
	table := strings.TrimSuffix(r.table, runCommandTable) + checkpointArchiveChunkTable
	storage := CheckpointArchivesRepo{runs: r, table: table}
	return storage.verifyComplete(ctx, runID, archive)
}

type checkpointArchiveRow struct {
	runID, digest string
	data          []byte
}

func checkpointArchiveCoordinate(runID string, archive NativeWorkspaceCheckpointArchive) error {
	_, err := commandAddress(runID)
	if err != nil || archive.ID == (gocql.UUID{}) || archive.Size <= 0 || archive.Size > runtime.WorkspaceCheckpointArchiveMaxBytes ||
		archive.SHA256 == "" || canonicalSHA256(archive.SHA256) != archive.SHA256 {
		return ErrCheckpointArchiveInvalid
	}
	return nil
}

func checkpointArchiveMarker(archive NativeWorkspaceCheckpointArchive, phase byte) []byte {
	return binary.BigEndian.AppendUint64([]byte{phase}, uint64(archive.Size))
}

func checkpointArchivePhase(row checkpointArchiveRow, runID string, archive NativeWorkspaceCheckpointArchive) (byte, error) {
	if row.runID != runID || row.digest != archive.SHA256 || len(row.data) != checkpointMarkerSize ||
		binary.BigEndian.Uint64(row.data[1:]) != uint64(archive.Size) {
		return 0, ErrCheckpointArchiveConflict
	}
	switch row.data[0] {
	case checkpointStaging, checkpointComplete, checkpointAborted:
		return row.data[0], nil
	default:
		return 0, ErrCheckpointArchiveInvalid
	}
}

func (r *CheckpointArchivesRepo) row(ctx context.Context, id gocql.UUID, bucket, index int, consistency gocql.Consistency) (checkpointArchiveRow, bool, error) {
	var row checkpointArchiveRow
	query := `SELECT run_id,sha256,data FROM ` + r.table + ` WHERE archive_id=? AND bucket=? AND chunk_index=?`
	err := r.runs.query(ctx, query, id, bucket, index).Consistency(consistency).Scan(&row.runID, &row.digest, &row.data)
	if errors.Is(err, gocql.ErrNotFound) {
		return row, false, nil
	}
	if err != nil {
		return row, false, fmt.Errorf("read ScyllaDB workspace checkpoint archive: %w", err)
	}
	return row, true, nil
}

func (r *CheckpointArchivesRepo) insert(ctx context.Context, id gocql.UUID, bucket, index int, claim checkpointArchiveRow) (checkpointArchiveRow, error) {
	query := `INSERT INTO ` + r.table + ` (archive_id,bucket,chunk_index,run_id,sha256,data) VALUES (?,?,?,?,?,?) IF NOT EXISTS`
	applied, err := r.runs.cas(ctx, query, id, bucket, index, claim.runID, claim.digest, claim.data)
	if err == nil && applied {
		return claim, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	row, found, readErr := r.row(proof, id, bucket, index, gocql.LocalSerial)
	if readErr != nil || !found {
		return checkpointArchiveRow{}, errors.Join(ErrCheckpointArchiveUnknown, err, readErr)
	}
	return row, nil
}

func (r *CheckpointArchivesRepo) markerPhase(ctx context.Context, runID string, archive NativeWorkspaceCheckpointArchive) (byte, error) {
	row, found, err := r.row(ctx, archive.ID, checkpointMarkerBucket, 0, gocql.LocalSerial)
	if err != nil {
		return 0, err
	}
	if !found {
		return 0, ErrCheckpointArchiveMissing
	}
	return checkpointArchivePhase(row, runID, archive)
}

func (r *CheckpointArchivesRepo) changePhase(ctx context.Context, runID string, archive NativeWorkspaceCheckpointArchive, phase byte) (byte, error) {
	query := `UPDATE ` + r.table + ` SET data=? WHERE archive_id=? AND bucket=? AND chunk_index=0 IF run_id=? AND sha256=? AND data=?`
	applied, err := r.runs.cas(ctx, query, checkpointArchiveMarker(archive, phase), archive.ID, checkpointMarkerBucket,
		runID, archive.SHA256, checkpointArchiveMarker(archive, checkpointStaging))
	if err == nil && applied {
		return phase, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	current, readErr := r.markerPhase(proof, runID, archive)
	if readErr != nil || current == checkpointStaging {
		return 0, errors.Join(ErrCheckpointArchiveUnknown, err, readErr)
	}
	return current, nil
}

func (r *CheckpointArchivesRepo) requireRun(ctx context.Context, runID string) error {
	_, found, err := r.runs.ReadRunStatus(ctx, runID)
	if err != nil {
		return err
	}
	if !found {
		return ErrCheckpointArchiveMissing
	}
	return nil
}

// StageCheckpointArchive streams a known manifest through immutable chunk
// writes. The marker becomes complete only after an exact EOF and checksum.
// An exact replay of a complete archive does not consume the source again.
func (r *CheckpointArchivesRepo) StageCheckpointArchive(ctx context.Context, runID string, archive NativeWorkspaceCheckpointArchive, source io.Reader) error {
	if err := checkpointArchiveCoordinate(runID, archive); err != nil || source == nil {
		return ErrCheckpointArchiveInvalid
	}
	if err := r.requireRun(ctx, runID); err != nil {
		return err
	}
	row, err := r.insert(ctx, archive.ID, checkpointMarkerBucket, 0, checkpointArchiveRow{
		runID: runID, digest: archive.SHA256, data: checkpointArchiveMarker(archive, checkpointStaging),
	})
	if err != nil {
		return err
	}
	phase, err := checkpointArchivePhase(row, runID, archive)
	if err != nil || phase == checkpointComplete {
		return err
	}
	if phase != checkpointStaging {
		return ErrCheckpointArchiveConflict
	}

	reader := &scyllaArtifactSource{ctx: ctx, source: source}
	digest := sha256.New()
	buffer := make([]byte, min(int64(checkpointArchiveChunkBytes), archive.Size))
	var eof bool
	for offset, index := int64(0), 0; offset < archive.Size; index++ {
		block := buffer[:min(archive.Size-offset, int64(len(buffer)))]
		if eof, err = readCheckpointChunk(reader, block); err != nil {
			return err
		}
		offset += int64(len(block))
		if eof && offset != archive.Size {
			return io.ErrUnexpectedEOF
		}
		_, _ = digest.Write(block)
		if offset == archive.Size {
			// Check final bytes and source error before materializing the last
			// chunk, so a failed final read can be safely retried.
			if !eof {
				var extra [1]byte
				eof, err = readCheckpointChunk(reader, extra[:])
				if err != nil && !eof {
					return err
				}
				if !eof || err != io.ErrUnexpectedEOF {
					return ErrCheckpointArchiveInvalid
				}
			}
			if hex.EncodeToString(digest.Sum(nil)) != archive.SHA256 {
				return ErrCheckpointArchiveConflict
			}
		}
		chunk := checkpointArchiveRow{runID: runID, digest: artifactDigest(block), data: block}
		prior, err := r.insert(ctx, archive.ID, index/checkpointArchiveChunksPerBucket, index, chunk)
		if err != nil {
			return err
		}
		if prior.runID != runID || prior.digest != chunk.digest || !bytes.Equal(prior.data, block) {
			return ErrCheckpointArchiveConflict
		}
	}
	phase, err = r.changePhase(ctx, runID, archive, checkpointComplete)
	if err != nil {
		return err
	}
	if phase != checkpointComplete {
		return ErrCheckpointArchiveConflict
	}
	return nil
}

// readCheckpointChunk reports EOF separately because io.ReadFull can discard
// an error returned together with the last bytes of a full chunk.
func readCheckpointChunk(source io.Reader, target []byte) (bool, error) {
	for len(target) > 0 {
		n, err := source.Read(target)
		if n < 0 || n > len(target) {
			return false, ErrCheckpointArchiveInvalid
		}
		target = target[n:]
		if err != nil {
			if err == io.EOF {
				if len(target) == 0 {
					return true, nil
				}
				return true, io.ErrUnexpectedEOF
			}
			return false, err
		}
	}
	return false, nil
}

// OpenCheckpointArchive returns a bounded-memory reader for this exact
// complete archive. The caller must read through EOF before applying it.
func (r *CheckpointArchivesRepo) OpenCheckpointArchive(ctx context.Context, runID string, archive NativeWorkspaceCheckpointArchive) (io.ReadCloser, error) {
	if err := checkpointArchiveCoordinate(runID, archive); err != nil {
		return nil, err
	}
	if err := r.requireRun(ctx, runID); err != nil {
		return nil, err
	}
	if err := r.verifyComplete(ctx, runID, archive); err != nil {
		return nil, err
	}
	return &checkpointArchiveReader{repo: r, ctx: ctx, runID: runID, archive: archive, digest: sha256.New()}, nil
}

func (r *CheckpointArchivesRepo) verifyComplete(ctx context.Context, runID string, archive NativeWorkspaceCheckpointArchive) error {
	phase, err := r.markerPhase(ctx, runID, archive)
	if err != nil {
		return err
	}
	if phase != checkpointComplete {
		return ErrCheckpointArchiveMissing
	}
	return nil
}

type checkpointArchiveReader struct {
	repo     *CheckpointArchivesRepo
	ctx      context.Context
	runID    string
	archive  NativeWorkspaceCheckpointArchive
	digest   hash.Hash
	index    int
	verified int64
	buffer   []byte
	err      error
}

func (r *checkpointArchiveReader) Read(out []byte) (int, error) {
	if len(out) == 0 {
		return 0, nil
	}
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	if r.err != nil {
		return 0, r.err
	}
	if len(r.buffer) == 0 {
		if r.verified == r.archive.Size {
			return 0, io.EOF
		}
		row, found, err := r.repo.row(r.ctx, r.archive.ID, r.index/checkpointArchiveChunksPerBucket, r.index, gocql.LocalQuorum)
		want := min(int64(checkpointArchiveChunkBytes), r.archive.Size-r.verified)
		if err != nil || !found || row.runID != r.runID || int64(len(row.data)) != want || artifactDigest(row.data) != row.digest {
			r.err = errors.Join(ErrCheckpointArchiveInvalid, err)
			return 0, r.err
		}
		_, _ = r.digest.Write(row.data)
		r.verified += want
		r.index++
		if r.verified == r.archive.Size && hex.EncodeToString(r.digest.Sum(nil)) != r.archive.SHA256 {
			r.err = ErrCheckpointArchiveInvalid
			return 0, r.err
		}
		r.buffer = row.data
	}
	n := copy(out, r.buffer)
	r.buffer = r.buffer[n:]
	return n, nil
}

func (r *checkpointArchiveReader) Close() error {
	r.buffer, r.err = nil, io.ErrClosedPipe
	return nil
}

// DiscardUnfinishedCheckpointArchive is a repeatable cleanup for a retired
// capture lease. The caller must stop its producer before invoking this. A
// complete marker cannot be aborted, including after a lost commit response.
// The abort marker remains so that an old lease cannot reuse the archive ID.
func (r *CheckpointArchivesRepo) DiscardUnfinishedCheckpointArchive(ctx context.Context, runID string, archive NativeWorkspaceCheckpointArchive) (bool, error) {
	if err := checkpointArchiveCoordinate(runID, archive); err != nil {
		return false, err
	}
	phase, err := r.markerPhase(ctx, runID, archive)
	if err != nil || phase == checkpointComplete {
		return false, err
	}
	if phase == checkpointStaging {
		phase, err = r.changePhase(ctx, runID, archive, checkpointAborted)
		if err != nil || phase != checkpointAborted {
			return false, err
		}
	}
	bucketBytes := int64(checkpointArchiveChunkBytes * checkpointArchiveChunksPerBucket)
	buckets := int((archive.Size + bucketBytes - 1) / bucketBytes)
	query := `DELETE FROM ` + r.table + ` WHERE archive_id=? AND bucket=?`
	for bucket := range buckets {
		if err := r.runs.query(ctx, query, archive.ID, bucket).Consistency(gocql.LocalQuorum).DefaultTimestamp(false).Exec(); err != nil {
			return false, fmt.Errorf("clean aborted ScyllaDB checkpoint chunks: %w", err)
		}
	}
	return true, nil
}
