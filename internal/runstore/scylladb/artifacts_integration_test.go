// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"errors"
	"io"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionArtifactChunksRecoverAndSeek(t *testing.T) {
	ctx, session, keyspace := testScyllaCatalog(t)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	artifacts, err := OpenArtifactsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	_, run := createScyllaRun(t, ctx, artifacts.runs, "artifact-chunks", "running")
	const blobID, entryID = "fixture-output-blob", "fixture-output-entry"
	body := bytes.Repeat([]byte{0x00, 0x13, 0xee, 0xff}, runstore.ArtifactChunkBytes/4+12)
	cut := io.ErrUnexpectedEOF
	partial := io.MultiReader(bytes.NewReader(body[:runstore.ArtifactChunkBytes]), scyllaBrokenArtifact{cut})
	if _, err := artifacts.SaveArtifactBlob(ctx, run.ID, blobID, partial); !errors.Is(err, cut) {
		t.Fatalf("interrupted upload returned %v", err)
	}
	if _, err := artifacts.ArtifactBlob(ctx, run.ID, blobID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("interrupted upload published a visible manifest: %v", err)
	}
	blob, err := artifacts.SaveArtifactBlob(ctx, run.ID, blobID, bytes.NewReader(body))
	if err != nil || blob.Size != int64(len(body)) || blob.SHA256 != artifactDigest(body) {
		t.Fatalf("ScyllaDB upload did not return the complete file receipt: %+v (%v)", blob, err)
	}
	if replay, err := artifacts.SaveArtifactBlob(ctx, run.ID, blobID, scyllaBrokenArtifact{cut}); err != nil || replay != blob {
		t.Fatal("replaying the upload did not return the committed receipt")
	}
	if err := artifacts.runs.TryAcquireRunLease(run.ID, "artifact-fixture-worker", 0, time.Minute); err != nil {
		t.Fatal(err)
	}
	current, found := artifacts.runs.RunState(run.ID)
	if !found {
		t.Fatal("run lost during artifact attachment")
	}
	current.Artifacts = append(current.Artifacts, domain.Artifact{ID: entryID, RunID: run.ID, NodeID: "gate", Attempt: 1,
		Name: "binary-result", BlobID: blob.ID, MediaType: "application/octet-stream", Size: blob.Size, SHA256: blob.SHA256})
	if err := artifacts.runs.PutRun(current); err != nil {
		t.Fatal(err)
	}
	entry, reader, err := artifacts.OpenArtifactContent(ctx, run.ID, entryID)
	if err != nil || entry.BlobID != blob.ID || entry.SHA256 != blob.SHA256 {
		t.Fatalf("run graph did not retain the private artifact reference: %v", err)
	}
	defer reader.Close()
	offset := int64(runstore.ArtifactChunkBytes - 8)
	buf := make([]byte, 32)
	if _, err := reader.Seek(offset, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(reader, buf); err != nil || !bytes.Equal(buf, body[offset:offset+int64(len(buf))]) {
		t.Fatal("ScyllaDB artifact range across chunk boundary returned different bytes")
	}
	if whole, ok := artifacts.Artifact(run.ID, entryID); !ok || !bytes.Equal([]byte(whole.Content), body) {
		t.Fatal("the entire artifact did not match its stored digest and bytes")
	}
	_, unrelated := createScyllaRun(t, ctx, artifacts.runs, "unrelated-artifact-scope", "running")
	if _, err := artifacts.ArtifactBlob(ctx, unrelated.ID, blobID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("the same artifact ID crossed an unrelated run: %v", err)
	}
	manifest, err := artifacts.manifest(ctx, run.ID, blobID, gocql.LocalQuorum)
	if err != nil {
		t.Fatal(err)
	}
	if err := artifacts.runs.query(ctx, `UPDATE `+artifacts.chunks+` SET digest = ? WHERE upload_id = ? AND sequence = ?`,
		artifactDigest([]byte("wrong digest")), manifest.upload, 0).Exec(); err != nil {
		t.Fatal(err)
	}
	if _, ok := artifacts.Artifact(run.ID, entryID); ok {
		t.Fatal("corrupted chunk metadata was returned as a valid artifact")
	}
}

type scyllaBrokenArtifact struct{ err error }

func (source scyllaBrokenArtifact) Read([]byte) (int, error) { return 0, source.err }
