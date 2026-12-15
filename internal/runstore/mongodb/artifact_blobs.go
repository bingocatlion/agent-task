// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runstore.Artifacts = (*RunsRepo)(nil)

const (
	artifactStagingLifetime = 24 * time.Hour
	maxArtifactEmptyReads   = 100
)

type artifactBlobID struct {
	RunID  string `bson:"run_id"`
	BlobID string `bson:"blob_id"`
}

type artifactManifest struct {
	ID     artifactBlobID `bson:"_id"`
	Upload bson.ObjectID  `bson:"upload_id"`
	Chunks int64          `bson:"chunks"`
	Size   int64          `bson:"size"`
	Digest string         `bson:"digest"`
}

type artifactChunkID struct {
	Upload   bson.ObjectID `bson:"upload_id"`
	Sequence int64         `bson:"sequence"`
}

type artifactChunk struct {
	ID        artifactChunkID `bson:"_id"`
	RunID     string          `bson:"run_id"`
	Data      []byte          `bson:"data"`
	Digest    string          `bson:"digest"`
	ExpiresAt time.Time       `bson:"expires_at,omitempty"`
}

func (r *RunsRepo) SaveArtifactBlob(ctx context.Context, runID, id string, source io.Reader) (domain.ArtifactBlob, error) {
	if runID == "" || id == "" || source == nil {
		return domain.ArtifactBlob{}, errors.New("MongoDB artifact requires a run ID, blob ID and source")
	}
	key := artifactBlobID{RunID: runID, BlobID: id}
	before, err := r.artifactManifest(ctx, key)
	if err == nil {
		return before.blob(), nil
	}
	if !errors.Is(err, runstore.ErrArtifactNotFound) {
		return domain.ArtifactBlob{}, err
	}
	projection := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(runID), projection).Err(); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.ArtifactBlob{}, errRunNotFound
		}
		return domain.ArtifactBlob{}, err
	}
	upload := bson.NewObjectID()
	staged := stagedArtifactFilter(runID, upload)
	// Cleanup only removes staging records. An uncertain commit may have
	// published this upload and removed its staging marker already.
	published := false
	defer func() {
		if !published {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
			_, _ = r.db.Collection(artifactChunks).DeleteMany(cleanup, staged)
		}
	}()
	manifest, err := r.writeArtifactChunks(ctx, key, upload, time.Now().UTC().Add(artifactStagingLifetime), source)
	if err != nil {
		return domain.ArtifactBlob{}, err
	}
	winner, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (artifactManifest, error) {
		existing, err := r.artifactManifest(ctx, key)
		if err == nil {
			return existing, nil
		}
		if !errors.Is(err, runstore.ErrArtifactNotFound) {
			return artifactManifest{}, err
		}
		var owner struct {
			ID string `bson:"_id"`
		}
		if err := r.lockRun(ctx, runID, bson.D{{Key: "_id", Value: 1}}, &owner); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return artifactManifest{}, errRunNotFound
			}
			return artifactManifest{}, err
		}
		if manifest.Chunks > 0 {
			unset := bson.D{{Key: "$unset", Value: bson.D{{Key: "expires_at", Value: ""}}}}
			result, err := r.db.Collection(artifactChunks).UpdateMany(ctx, staged, unset)
			if err != nil {
				return artifactManifest{}, err
			}
			if result.ModifiedCount != manifest.Chunks {
				return artifactManifest{}, errors.New("incomplete staged artifact")
			}
		}
		if _, err := r.db.Collection(artifactBlobs).InsertOne(ctx, manifest); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				return artifactManifest{}, errWriteRace
			}
			return artifactManifest{}, err
		}
		return manifest, nil
	})
	if err != nil {
		return domain.ArtifactBlob{}, err
	}
	published = winner.Upload == upload
	return winner.blob(), nil
}

// storeArtifactBytes saves material from a replayable run snapshot in the
// caller's current transaction. A decision rollback leaves neither manifest
// nor chunks visible.
func (r *RunsRepo) storeArtifactBytes(ctx context.Context, key artifactBlobID, body []byte) (artifactManifest, error) {
	existing, err := r.artifactManifest(ctx, key)
	if err == nil {
		return existing, nil
	}
	if !errors.Is(err, runstore.ErrArtifactNotFound) {
		return artifactManifest{}, err
	}
	if len(body) > domain.MaxSOPArtifactBytes {
		return artifactManifest{}, domain.ErrArtifactTooLarge
	}
	manifest, err := r.writeArtifactChunks(ctx, key, bson.NewObjectID(), time.Time{}, bytes.NewReader(body))
	if err != nil {
		return artifactManifest{}, err
	}
	_, err = r.db.Collection(artifactBlobs).InsertOne(ctx, manifest)
	return manifest, err
}

func (r *RunsRepo) writeArtifactChunks(ctx context.Context, key artifactBlobID, upload bson.ObjectID,
	expiresAt time.Time, source io.Reader,
) (artifactManifest, error) {
	manifest := artifactManifest{ID: key, Upload: upload}
	hash := sha256.New()
	buffer := bytes.NewBuffer(make([]byte, 0, runstore.ArtifactChunkBytes+512))
	body := io.LimitReader(&artifactSource{ctx: ctx, source: source}, domain.MaxSOPArtifactBytes+1)
	for {
		if err := ctx.Err(); err != nil {
			return artifactManifest{}, err
		}
		read, err := io.Copy(buffer, io.LimitReader(body, runstore.ArtifactChunkBytes))
		if err != nil {
			return artifactManifest{}, err
		}
		if manifest.Size+read > domain.MaxSOPArtifactBytes {
			return artifactManifest{}, domain.ErrArtifactTooLarge
		}
		if read == 0 {
			break
		}
		data := buffer.Bytes()
		chunk := artifactChunk{
			ID: artifactChunkID{Upload: upload, Sequence: manifest.Chunks}, RunID: key.RunID,
			Data: data, Digest: digestBytes(data), ExpiresAt: expiresAt,
		}
		if _, err := r.db.Collection(artifactChunks).InsertOne(ctx, chunk); err != nil {
			return artifactManifest{}, err
		}
		manifest.Size += read
		manifest.Chunks++
		_, _ = hash.Write(data)
		buffer.Reset()
		if read < runstore.ArtifactChunkBytes {
			break
		}
	}
	manifest.Digest = hex.EncodeToString(hash.Sum(nil))
	return manifest, nil
}

// artifactSource checks for cancellation between source reads and bounds
// consecutive empty reads, which io.Copy otherwise retries indefinitely.
type artifactSource struct {
	ctx        context.Context
	source     io.Reader
	emptyReads int
}

func (r *artifactSource) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.source.Read(p)
	if n == 0 && err == nil && len(p) != 0 {
		r.emptyReads++
		if r.emptyReads >= maxArtifactEmptyReads {
			return 0, io.ErrNoProgress
		}
	} else {
		r.emptyReads = 0
	}
	return n, err
}

func stagedArtifactFilter(runID string, upload bson.ObjectID) bson.D {
	return bson.D{
		{Key: "run_id", Value: runID}, {Key: "_id.upload_id", Value: upload},
		{Key: "expires_at", Value: bson.D{{Key: "$exists", Value: true}}},
	}
}

func digestBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (r *RunsRepo) artifactManifest(ctx context.Context, key artifactBlobID) (artifactManifest, error) {
	var row artifactManifest
	err := r.db.Collection(artifactBlobs).FindOne(ctx, idFilter(key)).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return artifactManifest{}, runstore.ErrArtifactNotFound
	}
	if err != nil {
		return artifactManifest{}, err
	}
	if row.Size < 0 || row.Size > domain.MaxSOPArtifactBytes || row.Upload.IsZero() ||
		row.Chunks != (row.Size+runstore.ArtifactChunkBytes-1)/runstore.ArtifactChunkBytes || len(row.Digest) != sha256.Size*2 {
		return artifactManifest{}, fmt.Errorf("invalid artifact manifest for run %q", key.RunID)
	}
	return row, nil
}

func (manifest artifactManifest) blob() domain.ArtifactBlob {
	return domain.ArtifactBlob{ID: manifest.ID.BlobID, Size: manifest.Size, SHA256: manifest.Digest}
}

func (r *RunsRepo) ArtifactBlob(ctx context.Context, runID, id string) (domain.ArtifactBlob, error) {
	manifest, err := r.artifactManifest(ctx, artifactBlobID{RunID: runID, BlobID: id})
	if err != nil {
		return domain.ArtifactBlob{}, err
	}
	return manifest.blob(), nil
}

func (r *RunsRepo) OpenArtifactBlob(ctx context.Context, runID, id string) (domain.ArtifactBlob, io.ReadCloser, error) {
	return r.openArtifactBlob(ctx, runID, id)
}

func (r *RunsRepo) openArtifactBlob(ctx context.Context, runID, id string) (domain.ArtifactBlob, io.ReadSeekCloser, error) {
	manifest, err := r.artifactManifest(ctx, artifactBlobID{RunID: runID, BlobID: id})
	if err != nil {
		return domain.ArtifactBlob{}, nil, err
	}
	body := runstore.NewArtifactChunkReader(manifest.Size, func(sequence int64) ([]byte, error) {
		ctx, cancel := context.WithTimeout(ctx, operationTimeout)
		defer cancel()
		filter := append(idFilter(artifactChunkID{Upload: manifest.Upload, Sequence: sequence}),
			bson.E{Key: "run_id", Value: runID},
			bson.E{Key: "expires_at", Value: bson.D{{Key: "$exists", Value: false}}})
		var row artifactChunk
		err := r.db.Collection(artifactChunks).FindOne(ctx, filter).Decode(&row)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return nil, io.ErrUnexpectedEOF
		}
		if err != nil {
			return nil, err
		}
		if digestBytes(row.Data) != row.Digest {
			return nil, errors.New("artifact chunk checksum does not match")
		}
		return row.Data, nil
	})
	return manifest.blob(), body, nil
}
