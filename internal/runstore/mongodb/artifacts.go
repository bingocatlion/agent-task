// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

func decodeArtifact(row runEntry) (domain.Artifact, error) {
	var artifact domain.Artifact
	if err := json.Unmarshal(row.Payload, &artifact); err != nil {
		return domain.Artifact{}, err
	}
	if artifact.ID != row.Key || artifact.RunID != row.RunID {
		return domain.Artifact{}, errors.New("inconsistent MongoDB artifact projection")
	}
	artifact.Content, artifact.BlobID = string(row.Body), row.BlobID
	return artifact, nil
}

func (r *RunsRepo) findArtifact(ctx context.Context, id, artifactID string) (domain.Artifact, error) {
	filter := append(runKindFilter(id, artifactEntry), bson.E{Key: "key", Value: artifactID})
	var row runEntry
	err := r.db.Collection(runEntries).FindOne(ctx, filter).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Artifact{}, runstore.ErrArtifactNotFound
	}
	if err != nil {
		return domain.Artifact{}, err
	}
	return decodeArtifact(row)
}

func (r *RunsRepo) Artifact(runID, artifactID string) (domain.Artifact, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), operationTimeout)
	defer cancel()
	artifact, err := r.findArtifact(ctx, runID, artifactID)
	if err != nil {
		return domain.Artifact{}, false
	}
	if err := r.hydrateArtifact(ctx, &artifact); err != nil {
		return domain.Artifact{}, false
	}
	return artifact, true
}

func (r *RunsRepo) hydrateArtifact(ctx context.Context, artifact *domain.Artifact) error {
	if artifact.BlobID == "" {
		return nil
	}
	_, body, err := r.openArtifactBlob(ctx, artifact.RunID, artifact.BlobID)
	if err != nil {
		return err
	}
	defer body.Close()
	data, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	artifact.Content, artifact.BlobID = string(data), ""
	return nil
}

type inlineArtifactReader struct{ *bytes.Reader }

func (r inlineArtifactReader) Close() error { return nil }

func (r *RunsRepo) OpenArtifactContent(ctx context.Context, runID, artifactID string) (domain.Artifact, io.ReadSeekCloser, error) {
	artifact, err := r.findArtifact(ctx, runID, artifactID)
	if err != nil {
		return domain.Artifact{}, nil, err
	}
	content := artifact.Content
	artifact.Content = ""
	if artifact.BlobID == "" {
		artifact.Size = int64(len(content))
		return artifact, inlineArtifactReader{bytes.NewReader([]byte(content))}, nil
	}
	blob, reader, err := r.openArtifactBlob(ctx, runID, artifact.BlobID)
	if err != nil {
		return artifact, nil, err
	}
	artifact.Size, artifact.SHA256 = blob.Size, blob.SHA256
	return artifact, reader, nil
}
