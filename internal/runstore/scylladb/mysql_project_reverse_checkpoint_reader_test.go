// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"testing"
	"time"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaMySQLCurrentCheckpointRequiresApprovedPointer(t *testing.T) {
	for _, e := range []scyllaReconciliationEvidence{
		{},
		{checkpoints: reverseCheckpointInventory{rejected: 1, bodies: map[gocql.UUID]*reverseCheckpointBody{gocql.TimeUUID(): {runID: "prior"}}}},
	} {
		selection := checkpointSelection{scope: ScyllaMySQLCheckpointScope{RunID: "prior", NodeAttempt: 1}, digest: "receipt", use: func(runstore.WorkspaceCheckpointReader) error {
			t.Fatal("legacy or rejected-only history supplied a readable checkpoint")
			return nil
		}}
		if err := e.readCurrentCheckpoints(t.Context(), nil, "other", &selection); !errors.Is(err, ErrFixedNativeApprovalScope) {
			t.Fatalf("wrong receipt: %v", err)
		}
		if err := e.readCurrentCheckpoints(t.Context(), nil, "receipt", &selection); !errors.Is(err, ErrCheckpointArchiveMissing) {
			t.Fatalf("no current pointer: %v", err)
		}
		if err := e.readCurrentCheckpoints(t.Context(), nil, "receipt", nil); err != nil {
			t.Fatal(err)
		}
	}
}

func TestScyllaMySQLCurrentCheckpointStream(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	saved := time.UnixMilli(1000).UTC()
	data := []byte("workspace")
	reader := &currentCheckpointReader{ctx: ctx, meta: runstore.WorkspaceCheckpoint{RunID: "run", SavedAt: &saved, ArchiveChunks: 1, ArchiveBytes: int64(len(data)), SHA256: artifactDigest(data)}}
	manifest, ok := reader.WorkspaceCheckpoint("run")
	if !ok || manifest.SavedAt == nil {
		t.Fatal("missing verified manifest")
	}
	*manifest.SavedAt = time.Time{}
	if saved.IsZero() {
		t.Fatal("consumer mutated the verified manifest")
	}
	for _, bad := range []struct {
		data []byte
		sum  string
	}{
		{data, "incorrect"}, {data[:1], artifactDigest(data[:1])}, {[]byte("Workspace"), artifactDigest([]byte("Workspace"))},
	} {
		stream := &currentCheckpointStream{reader: reader, digest: sha256.New()}
		if err := stream.acceptChunk(bad.data, bad.sum); !errors.Is(err, ErrCheckpointArchiveConflict) || len(stream.data) != 0 {
			t.Fatal("published bytes before final verification")
		}
	}
	stream := &currentCheckpointStream{reader: reader, digest: sha256.New()}
	if err := stream.acceptChunk(data, reader.meta.SHA256); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(data))
	if _, err := io.ReadFull(stream, got); err != nil || !bytes.Equal(got, data) {
		t.Fatalf("exact read: %v", err)
	}
	if _, err := stream.Read(got); err != io.EOF {
		t.Fatalf("missing EOF: %v", err)
	}
	stream.Close()
	if _, err := stream.Read(got); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatal("closed stream readable")
	}
	cancel()
	if _, found := reader.WorkspaceCheckpoint("run"); found {
		t.Fatal("manifest outlived snapshot")
	}
	if _, err := reader.OpenWorkspaceCheckpointArchive("run"); !errors.Is(err, ErrCheckpointArchiveMissing) {
		t.Fatal("archive outlived snapshot")
	}
}
