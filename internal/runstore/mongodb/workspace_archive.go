// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Retired chunks outlive a bounded read of the immutable generation a reader
// already opened. They are invisible to new readers as soon as the pointer
// is replaced.
const workspaceArchiveReadGrace = time.Hour

func (r *RunsRepo) SweepWorkspaceArchives(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	files := AssetsRepo{db: r.db}
	return files.sweepAssetFiles(ctx, time.Now().UTC())
}

func (r *RunsRepo) SaveWorkspaceCheckpointStream(runID, token string, usedAt time.Time, source io.Reader) error {
	return r.saveWorkspaceCheckpoint(runID, token, usedAt, source, false)
}

func (r *RunsRepo) saveWorkspaceCheckpoint(runID, token string, usedAt time.Time, source io.Reader, release bool) error {
	if runID == "" || token == "" || source == nil {
		return runstore.ErrWorkspaceInUse
	}
	ctx, cancel := context.WithTimeout(context.Background(), workspaceUseTerm)
	defer cancel()
	if err := r.requireWorkspaceUploadLease(ctx, runID, token); err != nil {
		return err
	}
	files := AssetsRepo{db: r.db}
	ref := assetFileRef{ID: bson.NewObjectID(), Path: "workspace", UpdatedAtNS: usedAt.UnixNano()}
	defer files.cleanUpAssetWrite([]assetFileRef{ref})
	staged := assetFileManifest{ID: ref.ID, State: assetFileStaging, CleanupAt: time.Now().Add(workspaceUseTerm)}
	if _, err := r.db.Collection(assetFileManifests).InsertOne(ctx, staged); err != nil {
		return err
	}
	if err := r.stageWorkspaceContents(ctx, runID, token, &ref, source); err != nil {
		return err
	}
	return r.changeWorkspace(ctx, runID, func(ctx context.Context, run domain.Run, item *workspaceCheckpointDoc, now time.Time) error {
		if !item.holds(token, run.Generation, now) || item.DeletionClaimed {
			return runstore.ErrWorkspaceInUse
		}
		if err := files.publishAssetFiles(ctx, []assetFileRef{ref}); err != nil {
			return err
		}
		if err := r.retireWorkspaceArchive(ctx, item.Archive, now); err != nil {
			return err
		}
		savedAt := usedAt.UTC()
		item.Archive, item.SavedAt, item.Error = &ref, &savedAt, ""
		item.SaveFailures, item.SaveRetryAt = 0, nil
		if release {
			item.clearLease()
			if savedAt.After(item.LastUsedAt) {
				item.LastUsedAt = savedAt
			}
		}
		return nil
	})
}

func (r *RunsRepo) requireWorkspaceUploadLease(ctx context.Context, runID, token string) error {
	generation, err := r.workspaceRunGeneration(ctx, runID)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrWorkspaceInUse
	}
	if err != nil {
		return err
	}
	filter := append(idFilter(runID),
		bson.E{Key: "lease_token", Value: token},
		bson.E{Key: "lease_generation", Value: generation},
		bson.E{Key: "deletion_claimed", Value: bson.D{{Key: "$ne", Value: true}}},
		bson.E{Key: "$expr", Value: bson.D{{Key: "$gt", Value: bson.A{"$lease_until", "$$NOW"}}}})
	opts := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	err = r.db.Collection(workspaceCheckpoints).FindOne(ctx, filter, opts).Err()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return runstore.ErrWorkspaceInUse
	}
	return err
}

// The source can be an HTTP body or a file. Each bounded immutable chunk is
// committed separately. A failed/stale upload never changes the last archive.
func (r *RunsRepo) stageWorkspaceContents(ctx context.Context, runID, token string, ref *assetFileRef, source io.Reader) error {
	sum := sha256.New()
	buffer := make([]byte, assetFileChunkBytes)
	source = workspaceBoundedReader{source: source}
	for part := 0; ; part++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := io.ReadFull(source, buffer)
		if readErr != nil && readErr != io.EOF && readErr != io.ErrUnexpectedEOF {
			return readErr
		}
		if n == 0 {
			break
		}
		ref.Size += int64(n)
		if ref.Size > workspaceArchiveSizeLimit {
			return errors.New("workspace checkpoint exceeds archive size limit")
		}
		if err := r.requireWorkspaceUploadLease(ctx, runID, token); err != nil {
			return err
		}
		_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
			filter := append(assetFileState(ref.ID, assetFileStaging), bson.E{Key: "written", Value: part})
			update := bson.D{{Key: "$inc", Value: bson.D{{Key: "written", Value: 1}}}}
			result, err := r.db.Collection(assetFileManifests).UpdateOne(ctx, filter, update)
			if err != nil {
				return struct{}{}, err
			}
			if result.MatchedCount != 1 {
				return struct{}{}, errors.New("workspace checkpoint staging expired")
			}
			chunk := assetFileChunk{ID: assetFileChunkKey{FileID: ref.ID, Part: part}, Data: buffer[:n]}
			_, err = r.db.Collection(assetFileChunks).InsertOne(ctx, chunk)
			return struct{}{}, err
		})
		if err != nil {
			return err
		}
		_, _ = sum.Write(buffer[:n])
		if readErr == io.ErrUnexpectedEOF {
			break
		}
	}
	if ref.Size == 0 {
		return errors.New("empty workspace checkpoint")
	}
	ref.SHA256 = hex.EncodeToString(sum.Sum(nil))
	return nil
}

type workspaceBoundedReader struct{ source io.Reader }

func (r workspaceBoundedReader) Read(buffer []byte) (int, error) {
	for range maxArtifactEmptyReads {
		n, err := r.source.Read(buffer)
		if n > 0 || err != nil {
			return n, err
		}
	}
	return 0, io.ErrNoProgress
}

func (r *RunsRepo) retireWorkspaceArchive(ctx context.Context, ref *assetFileRef, now time.Time) error {
	if ref == nil {
		return nil
	}
	update := setFields(bson.D{{Key: "state", Value: assetFileGarbage}, {Key: "cleanup_at", Value: now.Add(workspaceArchiveReadGrace)}})
	_, err := r.db.Collection(assetFileManifests).UpdateOne(ctx, assetFileState(ref.ID, assetFilePublished), update)
	return err
}

func (r *RunsRepo) OpenWorkspaceCheckpointArchive(runID string) (io.ReadCloser, error) {
	ref, err := transaction(context.Background(), r.db.Client(), func(ctx context.Context) (assetFileRef, error) {
		item, err := r.readWorkspaceCheckpoint(ctx, runID)
		if err != nil {
			return assetFileRef{}, err
		}
		if item.Archive == nil || item.SavedAt == nil {
			return assetFileRef{}, errors.New("该任务尚无可恢复的工作区快照；未保存的历史文件无法恢复")
		}
		ref := *item.Archive
		if ref.ID.IsZero() || ref.Size <= 0 || ref.Size > workspaceArchiveSizeLimit || len(ref.SHA256) != 64 {
			return assetFileRef{}, errors.New("工作区快照校验失败：invalid manifest")
		}
		var manifest assetFileManifest
		if err := r.db.Collection(assetFileManifests).FindOne(ctx, assetFileState(ref.ID, assetFilePublished)).Decode(&manifest); err != nil {
			return assetFileRef{}, err
		}
		if manifest.Written != ref.parts() {
			return assetFileRef{}, errors.New("工作区快照校验失败：invalid chunk count")
		}
		return ref, nil
	})
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	opts := options.Find().SetSort(bson.D{{Key: "_id.part", Value: 1}}).SetBatchSize(1)
	rows, err := r.db.Collection(assetFileChunks).Find(ctx, assetFileParts(ref.ID), opts)
	if err != nil {
		return nil, err
	}
	return &workspaceArchiveReader{rows: rows, ref: ref, sum: sha256.New()}, nil
}

type workspaceArchiveReader struct {
	rows  *mongo.Cursor
	ref   assetFileRef
	sum   hash.Hash
	part  int
	size  int64
	block []byte
	err   error
}

func (r *workspaceArchiveReader) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if r.err != nil {
		return 0, r.err
	}
	if len(r.block) == 0 {
		if r.size == r.ref.Size {
			return 0, io.EOF
		}
		if err := r.next(); err != nil {
			r.err = err
			return 0, err
		}
	}
	n := copy(dst, r.block)
	r.block = r.block[n:]
	return n, nil
}

func (r *workspaceArchiveReader) next() error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	if !r.rows.Next(ctx) {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return fmt.Errorf("workspace archive missing chunk %d", r.part)
	}
	var chunk assetFileChunk
	if err := r.rows.Decode(&chunk); err != nil {
		return err
	}
	if chunk.ID.Part != r.part || int64(len(chunk.Data)) != min(assetFileChunkBytes, r.ref.Size-r.size) {
		return fmt.Errorf("workspace archive invalid chunk %d", r.part)
	}
	r.part++
	r.size += int64(len(chunk.Data))
	_, _ = r.sum.Write(chunk.Data)
	if r.size == r.ref.Size {
		if r.rows.Next(ctx) || r.part != r.ref.parts() || hex.EncodeToString(r.sum.Sum(nil)) != r.ref.SHA256 {
			return errors.New("工作区快照校验失败")
		}
		if err := r.rows.Err(); err != nil {
			return err
		}
	}
	r.block = chunk.Data
	return nil
}

func (r *workspaceArchiveReader) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	r.err = io.ErrClosedPipe
	r.block = nil
	return r.rows.Close(ctx)
}
