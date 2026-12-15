package repo

import (
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"

	"github.com/go-sql-driver/mysql"
)

func TestArtifactBlobInterruptedUploadRestartsCleanly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	store, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testArtifactBlobInterruptedUpload(t, store)
}

func TestPostgresArtifactBlobInterruptedUpload(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_ARTIFACT_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_ARTIFACT_DSN to a fresh PostgreSQL execution fixture")
	}
	store, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testArtifactBlobInterruptedUpload(t, store)
}

func TestMySQLArtifactBlobInterruptedUpload(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_ARTIFACT_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_ARTIFACT_DSN to a fresh MySQL execution fixture")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL fixture configuration")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || cfg.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(cfg.DBName, "mantis_test_") {
		t.Fatal("MySQL artifact fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	store, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	testArtifactBlobInterruptedUpload(t, store)
}

func testArtifactBlobInterruptedUpload(t *testing.T, store *Store) {
	t.Helper()
	var artifacts runstore.Artifacts = store.RunsRepo
	const runID = "upload-run"
	id := domain.RunnerOutputBlobID("task", "plan.md", 1)
	content := strings.Repeat("a", artifactBlobChunkBytes) + "\x00\xff"
	interrupted := io.MultiReader(strings.NewReader(content), interruptedArtifactBody{})
	if _, err := artifacts.SaveArtifactBlob(t.Context(), runID, id, interrupted); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("interrupted upload returned %v", err)
	}
	if _, err := artifacts.ArtifactBlob(t.Context(), runID, id); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("incomplete upload left a committed reference: %v", err)
	}
	blob, err := artifacts.SaveArtifactBlob(t.Context(), runID, id, strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	replayed, err := artifacts.SaveArtifactBlob(t.Context(), runID, id, strings.NewReader("another body"))
	if err != nil || replayed != blob || blob.Size != int64(len(content)) {
		t.Fatalf("blob=%+v replayed=%+v err=%v", blob, replayed, err)
	}
	_, body, err := artifacts.OpenArtifactBlob(t.Context(), runID, id)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(body)
	body.Close()
	if err != nil || string(got) != content {
		t.Fatalf("read %d bytes, want %d: %v", len(got), len(content), err)
	}
	const artifactID = "file"
	const inlineID = "legacy"
	if err := store.PutRun(domain.Run{ID: runID, Status: "succeeded", Artifacts: []domain.Artifact{
		{ID: artifactID, RunID: runID, BlobID: blob.ID, Name: "plan", Size: blob.Size, SHA256: blob.SHA256},
		{ID: inlineID, RunID: runID, Name: "legacy", Content: "inline data"},
	}}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.DeleteRun(runID); err != nil {
			t.Error(err)
		}
	})
	artifact, rangeBody, err := artifacts.OpenArtifactContent(t.Context(), runID, artifactID)
	if err != nil {
		t.Fatal(err)
	}
	defer rangeBody.Close()
	if artifact.SHA256 != blob.SHA256 || artifact.Size != blob.Size {
		t.Fatalf("artifact metadata changed: %+v", artifact)
	}
	if _, err := rangeBody.Seek(artifactBlobChunkBytes-1, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	if read, err := io.ReadAll(rangeBody); err != nil || string(read) != "a\x00\xff" {
		t.Fatalf("range crossed chunk boundary: %x (%v)", read, err)
	}

	inline, inlineBody, err := artifacts.OpenArtifactContent(t.Context(), runID, inlineID)
	if err != nil {
		t.Fatal(err)
	}
	defer inlineBody.Close()
	if read, err := io.ReadAll(inlineBody); err != nil || string(read) != "inline data" || inline.Size != int64(len(read)) {
		t.Fatalf("legacy artifact changed: %q (%v)", read, err)
	}
	if _, _, err := artifacts.OpenArtifactContent(t.Context(), "different-run", artifactID); !errors.Is(err, runstore.ErrArtifactNotFound) {
		t.Fatalf("artifact lookup escaped its run: %v", err)
	}
}

type interruptedArtifactBody struct{}

func (interruptedArtifactBody) Read([]byte) (int, error) {
	return 0, io.ErrUnexpectedEOF
}
