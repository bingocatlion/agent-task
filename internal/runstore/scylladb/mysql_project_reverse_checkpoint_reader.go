// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"hash"
	"io"
	"strings"
	"time"

	"agentflow/internal/domain"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

// ScyllaMySQLCheckpointScope pins the caller's expected business coordinates.
// There is deliberately no archive ID selector. An earlier decision can never
// be used to open an archive, even by the independent migration reader.
type ScyllaMySQLCheckpointScope struct {
	ProjectID, RunID, RunnerID       string
	ResponsibleUserID, RunnerOwnerID int64
	NodeAttempt                      int
}

type checkpointSelection struct {
	head   *domain.RunnerRecoveryHead
	scope  ScyllaMySQLCheckpointScope
	digest string
	use    func(runstore.WorkspaceCheckpointReader) error
}

// WithScyllaMySQLCurrentCheckpoint is restricted to the independently fenced
// MySQL reader. Both externally verified receipts are required. The reader
// expires when use returns. Consumption is provisional until this call succeeds.
// No Runner operation, runtime handoff or local directory is authorized here.
func WithScyllaMySQLCurrentCheckpoint(ctx context.Context, db *sql.DB, intent executionstorage.ScyllaMySQLReverseCandidateIntent,
	verifiedStage, verifiedHistory string, scope ScyllaMySQLCheckpointScope, use func(runstore.WorkspaceCheckpointReader) error,
) error {
	if _, err := commandAddress(scope.RunID); err != nil || scope.ProjectID != intent.Source.ProjectID || scope.ResponsibleUserID <= 0 || scope.RunnerOwnerID <= 0 ||
		!validRunnerID(scope.RunnerID) || scope.NodeAttempt <= 0 || !validMySQLHistorySHA256(verifiedHistory) || use == nil {
		return ErrFixedNativeApprovalScope
	}
	_, err := reconcileRunnerHistory(ctx, db, intent, verifiedStage, false, nil, &checkpointSelection{scope: scope, digest: verifiedHistory, use: use})
	return err
}

// The ordinary reconciliation verifier exercises this same selection path
// for every approved pointer, after reprojection from the sealed 053 evidence.
func (e scyllaReconciliationEvidence) readCurrentCheckpoints(ctx context.Context, tx *sql.Tx, digest string, selection *checkpointSelection) error {
	if selection != nil && selection.digest != digest {
		return ErrFixedNativeApprovalScope
	}
	var count int
	for _, b := range e.checkpoints.bodies {
		if !b.current {
			continue
		}
		item := e.runs[b.runID]
		owner := e.runners[item.script.RunnerID].OwnerUserID
		scope := ScyllaMySQLCheckpointScope{ProjectID: item.run.ExecutionContext.ProjectID, RunID: b.runID, RunnerID: item.script.RunnerID,
			ResponsibleUserID: item.run.ExecutionContext.ResponsibleUserID, RunnerOwnerID: owner, NodeAttempt: b.attempt}
		if selection != nil && scope != selection.scope {
			continue
		}
		if selection != nil && selection.head != nil {
			cleanup := item.cleanup
			if cleanup.Receipt == nil || cleanup.WorkspaceIdentity != b.evidence.WorkspaceIdentity {
				return ErrCheckpointArchiveConflict
			}
			h := selection.head
			h.ProjectID, h.RunID, h.RunnerID = scope.ProjectID, scope.RunID, scope.RunnerID
			h.ResponsibleUserID, h.RunnerOwnerID, h.NodeAttempt = scope.ResponsibleUserID, scope.RunnerOwnerID, scope.NodeAttempt
			h.ArchiveID, h.Size, h.SHA256 = strings.ReplaceAll(b.archive.ID.String(), "-", ""), b.archive.Size, b.archive.SHA256
			h.CleanupTask, h.CleanupGeneration, h.CleanupWitness, h.OriginalIdentity = cleanup.TaskID, cleanup.RecoveryGeneration, cleanup.Receipt.WorkspaceCleanupWitness, cleanup.WorkspaceIdentity
			if !h.Valid() {
				return ErrCheckpointArchiveConflict
			}
		}
		if err := withCurrentCheckpoint(ctx, tx, scope, b, selection); err != nil {
			return err
		}
		count++
	}
	if selection != nil && count != 1 || selection == nil && count != e.checkpoints.current {
		return ErrCheckpointArchiveMissing
	}
	return nil
}

func withCurrentCheckpoint(ctx context.Context, tx *sql.Tx, scope ScyllaMySQLCheckpointScope, b *reverseCheckpointBody, selection *checkpointSelection) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	c := b.evidence
	var meta runstore.WorkspaceCheckpoint
	var saved int64
	err := tx.QueryRowContext(ctx, `SELECT h.run_id,h.checkpoint_id,h.archive_bytes,h.archive_chunks,h.sha256,h.saved_ms
 FROM execution_scylladb_checkpoint_current p
 JOIN execution_scylladb_checkpoint_history h ON p.run_id=h.run_id AND p.node_attempt=h.node_attempt AND p.checkpoint_id=h.checkpoint_id AND p.generation=h.generation
 WHERE p.run_id=? AND p.node_attempt=? AND p.generation=? AND h.project_id=? AND h.responsible_user_id=?
 AND h.runner_id=? AND h.runner_owner_id=? AND h.task_id=? AND h.runner_attempt=? AND h.task_version=?
 AND h.task_operation=? AND h.worker_generation=? AND h.workspace_identity=? AND h.disposition='approved'
 AND h.decision_user_id=? AND h.decided_ms=?`, scope.RunID, scope.NodeAttempt, c.Generation, scope.ProjectID, scope.ResponsibleUserID,
		scope.RunnerID, scope.RunnerOwnerID, c.TaskID, c.Source.RunnerAttempt, c.Source.TaskVersion, c.Source.TaskOperation.String(),
		c.Source.Generation, c.WorkspaceIdentity, b.actor, b.decided).Scan(&meta.RunID, &meta.ArchiveID, &meta.ArchiveBytes, &meta.ArchiveChunks, &meta.SHA256, &saved)
	if err != nil {
		return err
	}
	if !b.current || meta.RunID != scope.RunID || meta.ArchiveID != b.archive.ID.String() || meta.ArchiveBytes != b.archive.Size ||
		meta.ArchiveChunks != len(b.chunks) || meta.SHA256 != b.archive.SHA256 || saved != c.SavedMS {
		return ErrCheckpointArchiveConflict
	}
	instant := time.UnixMilli(saved).UTC()
	meta.SavedAt = &instant
	reader := &currentCheckpointReader{ctx: ctx, tx: tx, meta: meta}
	if selection != nil {
		return selection.use(reader)
	}
	return runstore.ReadWorkspaceCheckpoint(ctx, reader, scope.RunID, func(source io.Reader) error {
		n, err := io.Copy(io.Discard, source)
		if err != nil {
			return err
		}
		if n != meta.ArchiveBytes {
			return ErrCheckpointArchiveMissing
		}
		return nil
	})
}

type currentCheckpointReader struct {
	ctx  context.Context
	tx   *sql.Tx
	meta runstore.WorkspaceCheckpoint
}

func (r *currentCheckpointReader) WorkspaceCheckpoint(runID string) (runstore.WorkspaceCheckpoint, bool) {
	if r.ctx.Err() != nil || runID != r.meta.RunID {
		return runstore.WorkspaceCheckpoint{}, false
	}
	meta := r.meta
	saved := *meta.SavedAt
	meta.SavedAt = &saved
	return meta, true
}

func (r *currentCheckpointReader) OpenWorkspaceCheckpointArchive(runID string) (io.ReadCloser, error) {
	if _, ok := r.WorkspaceCheckpoint(runID); !ok {
		return nil, ErrCheckpointArchiveMissing
	}
	return &currentCheckpointStream{reader: r, digest: sha256.New()}, nil
}

type currentCheckpointStream struct {
	reader *currentCheckpointReader
	digest hash.Hash
	index  int
	data   []byte
	err    error
}

func (s *currentCheckpointStream) Close() error {
	s.err = io.ErrClosedPipe
	s.data = nil
	return nil
}

func (s *currentCheckpointStream) Read(p []byte) (int, error) {
	if s.err != nil {
		return 0, s.err
	}
	if err := s.reader.ctx.Err(); err != nil {
		return 0, err
	}
	if len(p) == 0 {
		return 0, nil
	}
	if len(s.data) == 0 {
		if s.index == s.reader.meta.ArchiveChunks {
			return 0, io.EOF
		}
		if s.err = s.fetch(); s.err != nil {
			return 0, s.err
		}
	}
	n := copy(p, s.data)
	s.data = s.data[n:]
	return n, nil
}

// Check each complete chunk before publishing it, including the final digest
// before the last bytes can satisfy an exact-length Runner read.
func (s *currentCheckpointStream) fetch() error {
	r := s.reader
	var data []byte
	var sum string
	if err := r.tx.QueryRowContext(r.ctx, `SELECT c.chunk_data,c.sha256 FROM execution_scylladb_checkpoint_current p
 JOIN execution_scylladb_checkpoint_chunks c ON p.checkpoint_id=c.checkpoint_id
 WHERE p.run_id=? AND p.checkpoint_id=? AND c.chunk_index=? AND c.bucket=?`, r.meta.RunID, r.meta.ArchiveID, s.index, s.index/checkpointArchiveChunksPerBucket).Scan(&data, &sum); err != nil {
		return err
	}
	return s.acceptChunk(data, sum)
}

func (s *currentCheckpointStream) acceptChunk(data []byte, sum string) error {
	r := s.reader
	if len(data) == 0 || int64(len(data)) != min(int64(checkpointArchiveChunkBytes), r.meta.ArchiveBytes-int64(s.index)*checkpointArchiveChunkBytes) || artifactDigest(data) != sum {
		return ErrCheckpointArchiveConflict
	}
	s.digest.Write(data)
	if s.index+1 == r.meta.ArchiveChunks && hex.EncodeToString(s.digest.Sum(nil)) != r.meta.SHA256 {
		return ErrCheckpointArchiveConflict
	}
	s.index++
	s.data = data
	return nil
}

// VerifyScyllaMySQLRecoveryHead releases only the exact approved coordinates
// after the independent transaction and full archive verification succeed.
// Legacy cleanups without a physical witness are intentionally ineligible.
func VerifyScyllaMySQLRecoveryHead(ctx context.Context, db *sql.DB, intent executionstorage.ScyllaMySQLReverseCandidateIntent,
	verifiedStage, verifiedHistory string, scope ScyllaMySQLCheckpointScope) (domain.RunnerRecoveryHead, error) {
	head := domain.RunnerRecoveryHead{StageSHA256: verifiedStage, HistorySHA256: verifiedHistory}
	selection := &checkpointSelection{scope: scope, digest: verifiedHistory, head: &head, use: func(r runstore.WorkspaceCheckpointReader) error {
		return runstore.ReadWorkspaceCheckpoint(ctx, r, scope.RunID, func(src io.Reader) error {
			n, err := io.Copy(io.Discard, src)
			if err == nil && n != head.Size {
				return ErrCheckpointArchiveMissing
			}
			return err
		})
	}}
	_, err := reconcileRunnerHistory(ctx, db, intent, verifiedStage, false, nil, selection)
	if err != nil {
		return domain.RunnerRecoveryHead{}, err
	}
	if !head.Valid() || scope.ProjectID != intent.Source.ProjectID {
		return domain.RunnerRecoveryHead{}, ErrFixedNativeApprovalScope
	}
	return head, nil
}
