// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	artifactBlobTable  = "mantis_execution_artifact_blobs"
	artifactChunkTable = "mantis_execution_artifact_chunks"
)

var _ runstore.Artifacts = (*ArtifactsRepo)(nil)

type ArtifactsRepo struct {
	runs   *RunsRepo
	blobs  string
	chunks string
}

func OpenArtifactsRepo(ctx context.Context, session *gocql.Session, keyspace string) (*ArtifactsRepo, error) {
	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil {
		return nil, err
	}
	return &ArtifactsRepo{runs: runs, blobs: qualifiedTable(keyspace, artifactBlobTable), chunks: qualifiedTable(keyspace, artifactChunkTable)}, nil
}

type artifactManifest struct {
	runID, blobID, digest string
	upload                gocql.UUID
	size                  int64
	chunks                int
}

func (m artifactManifest) blob() domain.ArtifactBlob {
	return domain.ArtifactBlob{ID: m.blobID, Size: m.size, SHA256: m.digest}
}

func (m artifactManifest) validFor(runID, blobID string) bool {
	return m.size >= 0 && m.size <= domain.MaxSOPArtifactBytes && m.runID == runID && m.blobID == blobID &&
		m.upload != (gocql.UUID{}) && m.chunks == int((m.size+runstore.ArtifactChunkBytes-1)/runstore.ArtifactChunkBytes) &&
		m.digest != "" && canonicalSHA256(m.digest) == m.digest
}

func artifactAddress(runID, blobID string) string {
	frame := binary.BigEndian.AppendUint32(nil, uint32(len(runID)))
	frame = append(frame, runID...)
	frame = append(frame, blobID...)
	return artifactDigest(frame)
}

func artifactDigest(data []byte) string {
	value := sha256.Sum256(data)
	return hex.EncodeToString(value[:])
}

func (r *ArtifactsRepo) manifest(ctx context.Context, runID, blobID string, consistency gocql.Consistency) (artifactManifest, error) {
	return r.manifestAt(ctx, artifactAddress(runID, blobID), runID, blobID, consistency)
}

func (r *ArtifactsRepo) manifestAt(ctx context.Context, key, runID, blobID string, consistency gocql.Consistency) (artifactManifest, error) {
	var value artifactManifest
	query := `SELECT run_id, blob_id, upload_id, size, chunks, digest FROM ` + r.blobs + ` WHERE artifact_key = ?`
	err := r.runs.query(ctx, query, key).Consistency(consistency).
		Scan(&value.runID, &value.blobID, &value.upload, &value.size, &value.chunks, &value.digest)
	if errors.Is(err, gocql.ErrNotFound) {
		return value, runstore.ErrArtifactNotFound
	}
	if err != nil {
		return value, errors.New("could not read ScyllaDB artifact manifest")
	}
	if !value.validFor(runID, blobID) {
		return artifactManifest{}, errors.New("invalid ScyllaDB artifact manifest")
	}
	return value, nil
}

func (r *ArtifactsRepo) requireRun(ctx context.Context, runID string) error {
	_, found, err := r.runs.ReadRunStatus(ctx, runID)
	if err != nil {
		return err
	}
	if !found {
		return runstore.ErrArtifactNotFound
	}
	return nil
}

func (r *ArtifactsRepo) SaveArtifactBlob(ctx context.Context, runID, blobID string, source io.Reader) (domain.ArtifactBlob, error) {
	if runID == "" || blobID == "" || len(blobID) > 191 || source == nil {
		return domain.ArtifactBlob{}, errors.New("ScyllaDB artifact requires a valid run, blob ID, and source")
	}
	if _, err := commandAddress(runID); err != nil {
		return domain.ArtifactBlob{}, runstore.ErrArtifactNotFound
	}
	return r.saveArtifactBlob(ctx, runID, blobID, source, func() error { return r.requireRun(ctx, runID) })
}

// saveFamilyTaskArtifact stages content under the original child and attempt.
// Only a verified terminal report and a family CAS can expose the staged blob.
func (r *ArtifactsRepo) saveFamilyTaskArtifact(ctx context.Context, access runFamilyTaskAccess, path string, source io.Reader) (domain.ArtifactBlob, error) {
	if source == nil || !domain.SafeWorkspaceRelPath(path) {
		return domain.ArtifactBlob{}, runnertaskstore.ErrTaskConflict
	}
	authority := r.runs.families
	authorize := func() error {
		task, err := authority.mutateClaimedFamilyTask(ctx, access, false, func(_ runFamilyHead, _ domain.RunnerTask, receipt runFamilyTaskReceipt) (runFamilyTaskReceipt, error) {
			if receipt.Status != domain.RunnerTaskRunning {
				return runFamilyTaskReceipt{}, runnertaskstore.ErrLeaseLost
			}
			return receipt, nil
		})
		if err != nil {
			return err
		}
		if task.Invocation == nil || !slices.Contains(task.Invocation.OutputFiles, path) {
			return runnertaskstore.ErrTaskConflict
		}
		return nil
	}
	id := domain.RunnerOutputBlobID(access.Candidate.TaskID, path, fixedNativeScriptAttempt)
	return r.saveArtifactBlob(ctx, access.Candidate.Node.RunID, id, source, authorize)
}

func (r *ArtifactsRepo) saveArtifactBlob(ctx context.Context, runID, blobID string, source io.Reader, authorize func() error) (domain.ArtifactBlob, error) {
	if err := authorize(); err != nil {
		return domain.ArtifactBlob{}, err
	}
	prior, err := r.manifest(ctx, runID, blobID, gocql.LocalQuorum)
	if err == nil {
		return prior.blob(), nil
	}
	if !errors.Is(err, runstore.ErrArtifactNotFound) {
		return domain.ArtifactBlob{}, err
	}
	upload, err := gocql.RandomUUID()
	if err != nil {
		return domain.ArtifactBlob{}, err
	}
	keepChunks := false
	defer func() {
		if !keepChunks {
			cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer stop()
			_ = r.runs.query(cleanup, `DELETE FROM `+r.chunks+` WHERE upload_id = ?`, upload).DefaultTimestamp(false).Exec()
		}
	}()
	manifest, err := r.stage(ctx, artifactManifest{runID: runID, blobID: blobID, upload: upload}, source)
	if err != nil {
		return domain.ArtifactBlob{}, err
	}
	if err := authorize(); err != nil {
		return domain.ArtifactBlob{}, err
	}
	query := `INSERT INTO ` + r.blobs + ` (artifact_key, run_id, blob_id, upload_id, size, chunks, digest)
		VALUES (?, ?, ?, ?, ?, ?, ?) IF NOT EXISTS`
	applied, writeErr := r.runs.cas(ctx, query, artifactAddress(runID, blobID), runID, blobID, upload, manifest.size, manifest.chunks, manifest.digest)
	if applied && writeErr == nil {
		keepChunks = true
		return manifest.blob(), nil
	}
	// A missing confirmation is not evidence that the manifest was never
	// published. Never delete a potentially winning upload version.
	keepChunks = writeErr != nil
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer stop()
	winner, err := r.manifest(proof, runID, blobID, gocql.LocalSerial)
	if err != nil {
		return domain.ArtifactBlob{}, errors.New("ScyllaDB artifact publication could not be confirmed")
	}
	keepChunks = winner.upload == upload
	return winner.blob(), nil
}

func (r *ArtifactsRepo) stage(ctx context.Context, manifest artifactManifest, input io.Reader) (artifactManifest, error) {
	source := &io.LimitedReader{R: &scyllaArtifactSource{ctx: ctx, source: input}, N: domain.MaxSOPArtifactBytes + 1}
	buffer := bytes.NewBuffer(make([]byte, 0, runstore.ArtifactChunkBytes+512))
	digest := sha256.New()
	query := `INSERT INTO ` + r.chunks + ` (upload_id, sequence, data, digest) VALUES (?, ?, ?, ?)`
	for {
		n, err := io.Copy(buffer, io.LimitReader(source, runstore.ArtifactChunkBytes))
		if err != nil {
			return manifest, err
		}
		if manifest.size+n > domain.MaxSOPArtifactBytes {
			return manifest, domain.ErrArtifactTooLarge
		}
		if n > 0 {
			data := buffer.Bytes()
			if err := r.runs.query(ctx, query, manifest.upload, manifest.chunks, data, artifactDigest(data)).DefaultTimestamp(false).Exec(); err != nil {
				return manifest, errors.New("could not stage a ScyllaDB artifact chunk")
			}
			_, _ = digest.Write(data)
			manifest.chunks++
			manifest.size += n
			buffer.Reset()
		}
		if n < runstore.ArtifactChunkBytes {
			break
		}
	}
	manifest.digest = hex.EncodeToString(digest.Sum(nil))
	return manifest, nil
}

type scyllaArtifactSource struct {
	ctx        context.Context
	source     io.Reader
	emptyReads int
}

func (source *scyllaArtifactSource) Read(p []byte) (int, error) {
	if err := source.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := source.source.Read(p)
	if n == 0 && err == nil && len(p) != 0 {
		source.emptyReads++
		if source.emptyReads >= 100 {
			return 0, io.ErrNoProgress
		}
	} else {
		source.emptyReads = 0
	}
	return n, err
}

func (r *ArtifactsRepo) ArtifactBlob(ctx context.Context, runID, blobID string) (domain.ArtifactBlob, error) {
	if err := r.requireRun(ctx, runID); err != nil {
		return domain.ArtifactBlob{}, err
	}
	return r.artifactBlobManifest(ctx, runID, blobID)
}

func (r *ArtifactsRepo) artifactBlobManifest(ctx context.Context, runID, blobID string) (domain.ArtifactBlob, error) {
	manifest, err := r.manifest(ctx, runID, blobID, gocql.LocalQuorum)
	return manifest.blob(), err
}

func (r *ArtifactsRepo) OpenArtifactBlob(ctx context.Context, runID, blobID string) (domain.ArtifactBlob, io.ReadCloser, error) {
	if r.runs.familyHandoff && validFamilyChildID(runID) {
		run, err := r.runs.loadFamilyChild(ctx, runID)
		if err != nil && !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			return domain.ArtifactBlob{}, nil, err
		}
		if err == nil && (blobID == "" || !slices.ContainsFunc(run.Artifacts, func(artifact domain.Artifact) bool { return artifact.BlobID == blobID })) {
			return domain.ArtifactBlob{}, nil, runstore.ErrArtifactNotFound
		}
	}
	return r.openBlob(ctx, runID, blobID)
}

func (r *ArtifactsRepo) openBlob(ctx context.Context, runID, blobID string) (domain.ArtifactBlob, io.ReadSeekCloser, error) {
	if err := r.requireRun(ctx, runID); err != nil {
		return domain.ArtifactBlob{}, nil, err
	}
	manifest, err := r.manifest(ctx, runID, blobID, gocql.LocalQuorum)
	if err != nil {
		return domain.ArtifactBlob{}, nil, err
	}
	return manifest.blob(), r.openManifest(ctx, manifest), nil
}

func (r *ArtifactsRepo) openManifest(ctx context.Context, manifest artifactManifest) io.ReadSeekCloser {
	query := `SELECT data, digest FROM ` + r.chunks + ` WHERE upload_id = ? AND sequence = ?`
	return runstore.NewArtifactChunkReader(manifest.size, func(sequence int64) ([]byte, error) {
		var data []byte
		var digest string
		if err := r.runs.query(ctx, query, manifest.upload, int(sequence)).Scan(&data, &digest); err != nil {
			return nil, errors.New("could not read a ScyllaDB artifact chunk")
		}
		if artifactDigest(data) != digest {
			return nil, errors.New("ScyllaDB artifact chunk digest does not match")
		}
		return data, nil
	})
}

func (r *ArtifactsRepo) OpenArtifactContent(ctx context.Context, runID, artifactID string) (domain.Artifact, io.ReadSeekCloser, error) {
	run, err := r.runs.loadRun(ctx, runID)
	if errors.Is(err, runstore.ErrRunDispatchNotFound) || errors.Is(err, runstore.ErrRunDispatchDeleted) {
		return domain.Artifact{}, nil, runstore.ErrArtifactNotFound
	}
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	for _, artifact := range run.Artifacts {
		if artifact.ID != artifactID {
			continue
		}
		if artifact.BlobID == "" {
			if validMySQLRunID(runID) {
				key := mySQLInlineArtifactAddress(runID, artifact.ID)
				manifest, err := r.manifestAt(ctx, key, runID, "", gocql.LocalQuorum)
				if err != nil || manifest.size != artifact.Size || manifest.digest != artifact.SHA256 {
					return domain.Artifact{}, nil, runstore.ErrArtifactNotFound
				}
				return artifact, r.openManifest(ctx, manifest), nil
			}
			if int64(len(artifact.Content)) != artifact.Size || artifactDigest([]byte(artifact.Content)) != artifact.SHA256 {
				return domain.Artifact{}, nil, runstore.ErrArtifactNotFound
			}
			return artifact, inlineScyllaArtifact{Reader: bytes.NewReader([]byte(artifact.Content))}, nil
		}
		blob, body, err := r.openBlob(ctx, runID, artifact.BlobID)
		if err != nil {
			return domain.Artifact{}, nil, err
		}
		if blob.Size != artifact.Size || blob.SHA256 != artifact.SHA256 {
			_ = body.Close()
			return domain.Artifact{}, nil, errors.New("ScyllaDB artifact reference does not match its manifest")
		}
		return artifact, body, nil
	}
	return domain.Artifact{}, nil, runstore.ErrArtifactNotFound
}

func (r *ArtifactsRepo) Artifact(runID, artifactID string) (domain.Artifact, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	artifact, body, err := r.OpenArtifactContent(ctx, runID, artifactID)
	if err != nil {
		return domain.Artifact{}, false
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, domain.MaxSOPArtifactBytes+1))
	if err != nil || int64(len(data)) != artifact.Size || artifactDigest(data) != artifact.SHA256 {
		return domain.Artifact{}, false
	}
	artifact.Content = string(data)
	return artifact, true
}

type inlineScyllaArtifact struct{ *bytes.Reader }

func (inlineScyllaArtifact) Close() error { return nil }
