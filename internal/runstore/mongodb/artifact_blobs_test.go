// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"sync"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoExecutionArtifactChunkedTransfer(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	run := createTransferRun(t, ctx, repo, "provisioning", "transfer")
	other := createTransferRun(t, ctx, repo, "unrelated", "other")
	const blobID = "same-blob-id"
	const artifactID = "chunked-output"
	body := transferBytes((16 << 20) + 37)
	sum := sha256.Sum256(body)
	want := domain.ArtifactBlob{ID: blobID, Size: int64(len(body)), SHA256: hex.EncodeToString(sum[:])}
	got, err := repo.SaveArtifactBlob(ctx, run.ID, blobID, bytes.NewReader(body))
	if err != nil || got != want {
		t.Fatalf("publish large blob: got %+v, want %+v, error %v", got, want, err)
	}

	unread := &unreadArtifactSource{}
	replay, err := repo.SaveArtifactBlob(ctx, run.ID, blobID, unread)
	if err != nil || replay != want || unread.read {
		t.Fatalf("replay changed published blob or consumed request body: %+v %v read=%v", replay, err, unread.read)
	}
	if _, err := repo.ArtifactBlob(ctx, other.ID, blobID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("other run could look up blob: %v", err)
	}
	if _, reader, err := repo.OpenArtifactBlob(ctx, other.ID, blobID); !errors.Is(err, runstore.ErrArtifactNotFound) || reader != nil {
		t.Fatalf("other run could open blob: %v", err)
	}
	otherBlob, err := repo.SaveArtifactBlob(ctx, other.ID, blobID, bytes.NewBufferString("unrelated file"))
	if err != nil || otherBlob.Size != int64(len("unrelated file")) || otherBlob.SHA256 == want.SHA256 {
		t.Fatalf("same key in another run did not publish independently: %+v %v", otherBlob, err)
	}

	run.Artifacts = []domain.Artifact{
		{ID: artifactID, RunID: run.ID, NodeID: "build", Name: "chunked.bin", MediaType: "application/octet-stream", BlobID: blobID},
		{ID: "inline", RunID: run.ID, NodeID: "check", Name: "checker.txt", MediaType: "text/plain", Content: "checked"},
	}
	if err := repo.PutRun(run); err != nil {
		t.Fatal(err)
	}
	progress, ok := repo.RunProgress(run.ID)
	if !ok || len(progress.Artifacts) != 2 || progress.Artifacts[0].BlobID != blobID ||
		progress.Artifacts[0].Size != want.Size || progress.Artifacts[0].SHA256 != want.SHA256 ||
		progress.Artifacts[0].Content != "" || progress.Artifacts[1].Content != "" {
		t.Fatalf("progress did not return artifact metadata only: found=%v artifacts=%d", ok, len(progress.Artifacts))
	}
	if _, _, err := repo.OpenArtifactContent(ctx, other.ID, artifactID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("other run could open artifact:	%v", err)
	}
	checkArtifactChunkBoundary(t, ctx, repo, run.ID, artifactID, body, want)
	inline, ok := repo.Artifact(run.ID, "inline")
	if !ok || inline.Content != "checked" || inline.BlobID != "" {
		t.Fatalf("inline artifact not readable: found=%v content=%q blob=%q", ok, inline.Content, inline.BlobID)
	}

	manifest, reader, err := repo.OpenArtifactBlob(ctx, run.ID, blobID)
	if err != nil {
		t.Fatal(err)
	}
	hash := sha256.New()
	n, readErr := io.Copy(hash, reader)
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil || n != want.Size || manifest != want || hex.EncodeToString(hash.Sum(nil)) != want.SHA256 {
		t.Fatalf("full stream did not match its manifest: %d %v %v", n, readErr, closeErr)
	}

	chunks := repo.db.Collection(artifactChunks)
	runChunks := bson.D{{Key: "run_id", Value: run.ID}}
	runBlobs := bson.D{{Key: "_id.run_id", Value: run.ID}}
	requireCount(t, ctx, chunks, runChunks, 5)
	requireCount(t, ctx, chunks, stagedArtifactRows(run.ID), 0)
	requireCount(t, ctx, repo.db.Collection(artifactBlobs), runBlobs, 1)
	progress.Status = "succeeded"
	if err := repo.PutRun(progress); err != nil {
		t.Fatal(err)
	}
	if err := repo.DeleteRun(run.ID); err != nil {
		t.Fatal(err)
	}
	requireCount(t, ctx, chunks, runChunks, 0)
	requireCount(t, ctx, repo.db.Collection(artifactBlobs), runBlobs, 0)
	if stillPresent, err := repo.ArtifactBlob(ctx, other.ID, blobID); err != nil || stillPresent != otherBlob {
		t.Fatalf("deleting a run changed the other run's blob: %+v %v", stillPresent, err)
	}
}

func TestMongoExecutionArtifactFailedUploadCanRetry(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	run := createTransferRun(t, ctx, repo, "provisioning", "upload-retry")
	const blobID = "retryable"
	failed := errors.New("fixture failed at the end of a full chunk")
	fullChunks := bytes.NewReader(transferBytes(2 * runstore.ArtifactChunkBytes))
	source := &artifactBoundaryFailure{data: fullChunks, failure: failed}
	if _, err := repo.SaveArtifactBlob(ctx, run.ID, blobID, source); !errors.Is(err, failed) {
		t.Fatalf("full-chunk-boundary failure was swallowed: %v", err)
	}
	if _, err := repo.ArtifactBlob(ctx, run.ID, blobID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("interrupted upload was published: %v", err)
	}
	requireCount(t, ctx, repo.db.Collection(artifactChunks), bson.D{{Key: "run_id", Value: run.ID}}, 0)
	requireCount(t, ctx, repo.db.Collection(artifactBlobs), bson.D{{Key: "_id.run_id", Value: run.ID}}, 0)

	retry, err := repo.SaveArtifactBlob(ctx, run.ID, blobID, bytes.NewBufferString("recovered"))
	if err != nil || retry.Size != int64(len("recovered")) {
		t.Fatalf("new source could not publish under the same key: %+v %v", retry, err)
	}
	requireCount(t, ctx, repo.db.Collection(artifactChunks), stagedArtifactRows(run.ID), 0)
}

func TestMongoExecutionArtifactConcurrentPublication(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	run := createTransferRun(t, ctx, repo, "provisioning", "concurrent-transfer")
	const blobID = "shared-key"
	payloads := []string{"first candidate", "second candidate has different bytes"}
	type result struct {
		blob domain.ArtifactBlob
		err  error
	}
	gate := make(chan struct{})
	var release sync.Once
	defer release.Do(func() { close(gate) })
	entered := make(chan struct{}, len(payloads))
	results := make(chan result, len(payloads))
	for _, payload := range payloads {
		go func() {
			source := &artifactPublicationBarrier{
				data: bytes.NewBufferString(payload), entered: entered, gate: gate, ctx: ctx,
			}
			blob, err := repo.SaveArtifactBlob(ctx, run.ID, blobID, source)
			results <- result{blob, err}
		}()
	}
	for range payloads {
		select {
		case <-entered:
		case premature := <-results:
			t.Fatalf("upload completed before both attempts started: %+v %v", premature.blob, premature.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	release.Do(func() { close(gate) })
	var winner domain.ArtifactBlob
	for i := range payloads {
		select {
		case current := <-results:
			if current.err != nil {
				t.Fatal(current.err)
			}
			if i == 0 {
				winner = current.blob
			} else if current.blob != winner {
				t.Fatalf("concurrent writers observed different manifests: %+v vs %+v", winner, current.blob)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}

	blob, read, err := repo.OpenArtifactBlob(ctx, run.ID, blobID)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	data, err := io.ReadAll(read)
	sum := sha256.Sum256(data)
	if err != nil || blob != winner || (string(data) != payloads[0] && string(data) != payloads[1]) ||
		hex.EncodeToString(sum[:]) != winner.SHA256 {
		t.Fatalf("published bytes did not belong to a single contender: %q %+v %v", data, blob, err)
	}
	requireCount(t, ctx, repo.db.Collection(artifactBlobs), bson.D{{Key: "_id.run_id", Value: run.ID}}, 1)
	requireCount(t, ctx, repo.db.Collection(artifactChunks), bson.D{{Key: "run_id", Value: run.ID}}, 1)
	requireCount(t, ctx, repo.db.Collection(artifactChunks), stagedArtifactRows(run.ID), 0)
}

func TestMongoExecutionArtifactReaderMakesNoProgress(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	run := createTransferRun(t, ctx, repo, "provisioning", "no-progress")
	const blobID = "no-progress-key"
	source := io.MultiReader(bytes.NewReader(transferBytes(runstore.ArtifactChunkBytes)), &emptyArtifactReads{})
	if _, err := repo.SaveArtifactBlob(ctx, run.ID, blobID, source); !errors.Is(err, io.ErrNoProgress) {
		t.Fatalf("source that repeatedly returns zero bytes: %v", err)
	}
	if _, err := repo.ArtifactBlob(ctx, run.ID, blobID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("no-progress source published a partial manifest: %v", err)
	}
	requireCount(t, ctx, repo.db.Collection(artifactChunks), bson.D{{Key: "run_id", Value: run.ID}}, 0)
}

func TestMongoExecutionDeletedRunRejectsStagedArtifactAndIDReuse(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	const originalProject = "original"
	const originalRun = "run-with-staged-artifact"
	const blobID = "outstanding-upload"
	run := createTransferRun(t, ctx, repo, originalProject, originalRun)

	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	var release sync.Once
	defer release.Do(func() { close(gate) })
	tail := &artifactPublicationBarrier{
		data: bytes.NewBufferString("tail"), entered: entered, gate: gate, ctx: ctx,
	}
	source := io.MultiReader(bytes.NewReader(transferBytes(runstore.ArtifactChunkBytes)), tail)
	result := make(chan error, 1)
	go func() {
		_, err := repo.SaveArtifactBlob(ctx, run.ID, blobID, source)
		result <- err
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("upload returned before staging a chunk: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	requireCount(t, ctx, repo.db.Collection(artifactChunks), stagedArtifactRows(run.ID), 1)
	if _, err := repo.ArtifactBlob(ctx, run.ID, blobID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("staged upload already has a manifest: %v", err)
	}
	run.Status = "succeeded"
	if err := repo.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if err := repo.DeleteRun(run.ID); err != nil {
		t.Fatal(err)
	}
	different := fixtureDispatch("unrelated", "different-dispatch")
	if _, created, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(different.ProjectID, run.ID), different, fixturePolicy("platform", 0)); created || !errors.Is(err, runstore.ErrRunIDAlreadyDispatched) {
		t.Fatalf("different dispatch reused a retired run ID: created=%v error=%v", created, err)
	}
	release.Do(func() { close(gate) })
	select {
	case err := <-result:
		if !errors.Is(err, errRunNotFound) {
			t.Fatalf("staged upload finalization after run deletion: %v", err)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := repo.RunForDispatch(originalProject, originalRun, ""); !errors.Is(err, runstore.ErrRunDispatchDeleted) {
		t.Fatalf("old dispatch no longer reports its deleted run: %v", err)
	}
	if _, err := repo.RunForDispatch(different.ProjectID, different.DispatchKey, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("rejected dispatch left a receipt: %v", err)
	}
	requireCount(t, ctx, repo.db.Collection(artifactChunks), bson.D{{Key: "run_id", Value: run.ID}}, 0)
	requireCount(t, ctx, repo.db.Collection(artifactBlobs), bson.D{{Key: "_id.run_id", Value: run.ID}}, 0)
}

func createTransferRun(t *testing.T, ctx context.Context, repo *RunsRepo, project, id string) domain.Run {
	t.Helper()
	run, fresh, err := repo.createDispatchedRunWithPolicy(ctx, fixtureRun(project, id), fixtureDispatch(project, id), fixturePolicy("platform", 0))
	if err != nil || !fresh {
		t.Fatalf("create run %s: fresh=%v error=%v", id, fresh, err)
	}
	return run
}

func checkArtifactChunkBoundary(t *testing.T, ctx context.Context, repo *RunsRepo, runID, id string, body []byte, expected domain.ArtifactBlob) {
	t.Helper()
	metadata, reader, err := repo.OpenArtifactContent(ctx, runID, id)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	if metadata.ID != id || metadata.Size != expected.Size || metadata.SHA256 != expected.SHA256 ||
		metadata.Content != "" || metadata.BlobID != expected.ID {
		t.Fatalf("range metadata did not match manifest: id=%q size=%d sha=%q", metadata.ID, metadata.Size, metadata.SHA256)
	}
	start := int64(runstore.ArtifactChunkBytes - 13)
	if got, err := reader.Seek(start, io.SeekStart); got != start || err != nil {
		t.Fatalf("range seek got offset %d: %v", got, err)
	}
	bytesRead := make([]byte, 41)
	if _, err := io.ReadFull(reader, bytesRead); err != nil || !bytes.Equal(bytesRead, body[start:start+int64(len(bytesRead))]) {
		t.Fatalf("cross-chunk range: got %x, error %v", bytesRead, err)
	}
	if _, err := reader.Seek(-9, io.SeekEnd); err != nil {
		t.Fatal(err)
	}
	tail, err := io.ReadAll(reader)
	if err != nil || !bytes.Equal(tail, body[len(body)-9:]) {
		t.Fatalf("suffix range: got %x, error %v", tail, err)
	}
}

func transferBytes(size int) []byte {
	pattern := []byte{0, 0xff, 17, 44, 7, 81, 3}
	return bytes.Repeat(pattern, (size+len(pattern)-1)/len(pattern))[:size]
}

func stagedArtifactRows(runID string) bson.D {
	return bson.D{
		{Key: "run_id", Value: runID},
		{Key: "expires_at", Value: bson.D{{Key: "$exists", Value: true}}},
	}
}

type unreadArtifactSource struct{ read bool }

func (s *unreadArtifactSource) Read([]byte) (int, error) {
	s.read = true
	return 0, errors.New("replay read a body")
}

type artifactBoundaryFailure struct {
	data    *bytes.Reader
	failure error
}

func (r *artifactBoundaryFailure) Read(p []byte) (int, error) {
	n, err := r.data.Read(p)
	if r.data.Len() == 0 {
		return n, r.failure
	}
	return n, err
}

type artifactPublicationBarrier struct {
	data    io.Reader
	entered chan<- struct{}
	gate    <-chan struct{}
	ctx     context.Context
	once    sync.Once
}

func (r *artifactPublicationBarrier) Read(p []byte) (int, error) {
	r.once.Do(func() { r.entered <- struct{}{} })
	select {
	case <-r.gate:
		return r.data.Read(p)
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	}
}

// The fallback keeps a regression from holding an integration worker forever.
type emptyArtifactReads struct{ reads int }

func (r *emptyArtifactReads) Read([]byte) (int, error) {
	r.reads++
	if r.reads > 1024 {
		return 0, errors.New("source was repeatedly read without progress")
	}
	return 0, nil
}
