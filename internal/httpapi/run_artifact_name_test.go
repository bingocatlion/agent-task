package httpapi

import (
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
)

func TestArtifactFileNameKeepsTheDeliverableExtension(t *testing.T) {
	for _, tc := range []struct {
		artifact domain.Artifact
		want     string
	}{
		{domain.Artifact{Name: "model", Path: "out/model.bin", MediaType: "application/octet-stream"}, "model.bin"},
		{domain.Artifact{Name: "plan", Path: "plan.md", MediaType: "text/markdown"}, "plan.md"},
		{domain.Artifact{Name: "result", Path: "result.md", MediaType: "text/markdown"}, "result.md"},
		{domain.Artifact{Name: "gate", Path: "gate.json", MediaType: "application/json"}, "gate.json"},
		{domain.Artifact{Name: "notes", Path: "notes", MediaType: "text/plain"}, "notes.txt"},
		{domain.Artifact{Name: "legacy", MediaType: "text/markdown"}, "legacy.md"},
	} {
		if got := artifactFileName(tc.artifact); got != tc.want {
			t.Fatalf("artifactFileName(%q, %q) = %q, want %q", tc.artifact.Name, tc.artifact.Path, got, tc.want)
		}
	}
}

func TestRunArtifactByteRangeCrossesStoredChunks(t *testing.T) {
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const runID, artifactID = "range-run", "model"
	const boundary = 4 << 20
	content := strings.Repeat("a", boundary) + "\x00\xfftail"
	blob, err := store.SaveArtifactBlob(t.Context(), runID, "model-blob", strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.PutRun(domain.Run{ID: runID, Status: "succeeded", Artifacts: []domain.Artifact{{
		ID: artifactID, RunID: runID, Name: "model.bin", MediaType: "application/octet-stream", BlobID: blob.ID, SHA256: blob.SHA256,
	}}}); err != nil {
		t.Fatal(err)
	}
	handler := New(store, engine.New(store, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces"))), tracker.NewService(), "", "")
	path := "/api/runs/" + runID + "/artifacts/" + artifactID
	partial := requestWithHeaders(t, handler, http.MethodGet, path, nil, map[string]string{"Range": fmt.Sprintf("bytes=%d-%d", boundary-2, boundary+1)})
	wantRange := fmt.Sprintf("bytes %d-%d/%d", boundary-2, boundary+1, len(content))
	if partial.Code != http.StatusPartialContent || partial.Body.String() != "aa\x00\xff" || partial.Header().Get("Content-Range") != wantRange {
		t.Fatalf("partial artifact: status=%d range=%q (%d bytes)", partial.Code, partial.Header().Get("Content-Range"), partial.Body.Len())
	}
	full := requestWithHeaders(t, handler, http.MethodGet, path, nil, map[string]string{"Range": "bytes=0-1", "If-Range": `"old"`})
	if full.Code != http.StatusOK || full.Body.String() != content {
		t.Fatalf("mismatched If-Range: status=%d (%d bytes)", full.Code, full.Body.Len())
	}
	invalid := requestWithHeaders(t, handler, http.MethodGet, path, nil, map[string]string{"Range": "bytes=99999999-"})
	if invalid.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("invalid range returned %d", invalid.Code)
	}
}
