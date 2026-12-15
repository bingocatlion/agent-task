// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"
	"errors"
	"io"

	"agentflow/internal/domain"
)

var ErrArtifactNotFound = errors.New("artifact not found")

// ArtifactReader reads a single artifact, including its contents for callers
// that render inline text or copy an artifact into a different run.
type ArtifactReader interface {
	Artifact(runID, artifactID string) (domain.Artifact, bool)
}

// Artifacts stores immutable output blobs scoped to a run. Replaying a
// completed upload returns the original manifest. An interrupted upload
// cannot publish a manifest or prevent a retry with the same blob ID.
type Artifacts interface {
	ArtifactReader
	SaveArtifactBlob(ctx context.Context, runID, id string, source io.Reader) (domain.ArtifactBlob, error)
	ArtifactBlob(ctx context.Context, runID, id string) (domain.ArtifactBlob, error)
	OpenArtifactBlob(ctx context.Context, runID, id string) (domain.ArtifactBlob, io.ReadCloser, error)
	// OpenArtifactContent supports both legacy inline rows and range reads
	// from streamed blobs. It returns ErrArtifactNotFound for a missing row.
	OpenArtifactContent(ctx context.Context, runID, artifactID string) (domain.Artifact, io.ReadSeekCloser, error)
}
