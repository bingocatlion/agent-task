// SPDX-License-Identifier: GPL-3.0-only

package runstore

import (
	"context"
	"io"
)

// ReadWorkspaceCheckpoint streams the selected store's current archive.
// The caller supplies any directory or transport authority separately.
func ReadWorkspaceCheckpoint(ctx context.Context, store WorkspaceCheckpointReader, runID string, consume func(io.Reader) error) error {
	source, err := store.OpenWorkspaceCheckpointArchive(runID)
	if err != nil {
		return err
	}
	defer source.Close()
	return consume(checkpointContextReader{ctx, source})
}

type checkpointContextReader struct {
	ctx    context.Context
	source io.Reader
}

func (r checkpointContextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.source.Read(p)
}
