package httpapi

import (
	"bufio"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/runtime"
)

func TestRunTransfersStopAfterRevocation(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	h, _ := workbenchFixture(t)
	if err := h.repo.PutUser(domain.User{LoginName: "transfer-viewer"}); err != nil {
		t.Fatal(err)
	}
	viewer, _ := h.repo.UserByLoginName("transfer-viewer")
	project, _ := h.repo.Project("workbench")
	project.Members = []domain.ProjectMember{{UserID: viewer.ID, Role: "viewer"}}
	if err := h.repo.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if err := h.repo.PutIssue(domain.Issue{ID: "revoke-issue", ProjectID: project.ID, Title: "Legacy transfer authorization"}); err != nil {
		t.Fatal(err)
	}

	const runPath = "/api/runs/revoke-test"
	const artifactPath = runPath + "/artifacts/bin"
	content := strings.Repeat("binary\x00\xff", 128<<10)
	blob, err := h.repo.SaveArtifactBlob(t.Context(), "revoke-test", "revoke-blob", strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	if err := h.repo.PutRun(domain.Run{
		ID: "revoke-test", Status: "running",
		ExecutionContext: domain.TelemetryContext{IssueID: "revoke-issue"},
		Artifacts:        []domain.Artifact{{ID: "bin", Name: "artifact.bin", MediaType: "application/octet-stream", BlobID: blob.ID}},
	}); err != nil {
		t.Fatal(err)
	}
	// Use a historical Run without the project stamp assigned by PutRun.
	if err := h.repo.DB.Exec(`UPDATE runs SET execution_context = json_remove(execution_context, '$.projectId'),
		quota_project_id = NULL WHERE id = 'revoke-test'`).Error; err != nil {
		t.Fatal(err)
	}

	firstWrite, resume := make(chan struct{}), make(chan struct{})
	var unblock sync.Once
	release := func() { unblock.Do(func() { close(resume) }) }
	defer release()
	api := New(h.repo, engine.New(h.repo, runtime.NewManager(t.TempDir())), nil, "", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == artifactPath && r.Header.Get("Range") == "" && r.URL.Query().Has("hold") {
			w = &heldArtifactWriter{ResponseWriter: w, first: firstWrite, resume: resume}
		}
		api.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	client := server.Client()
	client.Timeout = 6 * time.Second

	cookie, err := auth.NewClientFromEnv().SignUser(domainUserToAuth(viewer))
	if err != nil {
		t.Fatal(err)
	}
	request := func(path, bearer, byteRange string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept-Encoding", "gzip")
		if bearer != "" {
			req.Header.Set("Authorization", "Bearer "+bearer)
		} else {
			req.AddCookie(&http.Cookie{Name: authCookieName, Value: cookie})
		}
		if byteRange != "" {
			req.Header.Set("Range", byteRange)
		}
		response, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = response.Body.Close() })
		return response
	}
	// Decode the wire fields explicitly. Embedding domain.Run promotes its
	// UnmarshalJSON method and bypasses decoding effectiveProjectId.
	type projection struct {
		EffectiveProjectID string                  `json:"effectiveProjectId"`
		ExecutionContext   domain.TelemetryContext `json:"executionContext"`
	}
	expectProjection := func(view projection, expectedProject, expectedStamp string) {
		t.Helper()
		if view.EffectiveProjectID != expectedProject || view.ExecutionContext.ProjectID != expectedStamp {
			t.Fatalf("unexpected authorized project %q or frozen stamp %q",
				view.EffectiveProjectID, view.ExecutionContext.ProjectID)
		}
	}
	expectDetail := func(path, bearer, expectedProject, expectedStamp string) {
		t.Helper()
		response := request(path, bearer, "")
		defer response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("run detail status %d", response.StatusCode)
		}
		if encoding := response.Header.Get("Content-Encoding"); encoding != "gzip" {
			t.Fatalf("run detail Content-Encoding = %q, want gzip", encoding)
		}
		compressed, err := gzip.NewReader(response.Body)
		if err != nil {
			t.Fatal(err)
		}
		defer compressed.Close()
		var detail projection
		if err := json.NewDecoder(compressed).Decode(&detail); err != nil {
			t.Fatal(err)
		}
		expectProjection(detail, expectedProject, expectedStamp)
	}
	openStream := func(bearer, expectedProject string) *bufio.Reader {
		t.Helper()
		response := request(runPath+"/stream", bearer, "")
		if response.StatusCode != http.StatusOK {
			t.Fatalf("open stream status %d", response.StatusCode)
		}
		reader := bufio.NewReader(response.Body)
		sawRun := false
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			if data, found := strings.CutPrefix(line, "data: "); found {
				var frame struct {
					Run projection `json:"run"`
				}
				if err := json.Unmarshal([]byte(data), &frame); err != nil {
					t.Fatal(err)
				}
				expectProjection(frame.Run, expectedProject, "")
				sawRun = true
			}
			if line == "\n" {
				if !sawRun {
					t.Fatal("first stream message did not include the authorized run projection")
				}
				return reader
			}
		}
	}
	expectClosed := func(reader *bufio.Reader) {
		t.Helper()
		if text, err := reader.ReadString('\n'); text != "" || !errors.Is(err, io.EOF) {
			t.Fatalf("expected idle stream to close on revocation, read %q, %v", text, err)
		}
	}

	download := request(artifactPath+"?hold", "", "")
	<-firstWrite
	if download.StatusCode != http.StatusOK || download.ContentLength != int64(len(content)) ||
		download.Header.Get("Content-Encoding") != "" {
		t.Fatalf("unexpected download headers: %d, %+v", download.StatusCode, download.Header)
	}
	expectDetail(runPath, "", project.ID, "")
	stream := openStream("", project.ID)
	project, _ = h.repo.Project(project.ID)
	project.Members = []domain.ProjectMember{}
	if err := h.repo.PutProject(project); err != nil {
		t.Fatal(err)
	}
	expectClosed(stream)
	release()
	body, err := io.ReadAll(download.Body)
	if !errors.Is(err, io.ErrUnexpectedEOF) || len(body) == 0 || len(body) >= len(content) {
		t.Fatalf("revoked download returned %d of %d bytes, %v", len(body), len(content), err)
	}
	for _, path := range []string{runPath + "/stream", artifactPath} {
		if status := request(path, "", "bytes=0-1").StatusCode; status != http.StatusForbidden {
			t.Errorf("revoked project operation %s: %d", path, status)
		}
	}

	project, _ = h.repo.Project(project.ID)
	project.Members = []domain.ProjectMember{{UserID: viewer.ID, Role: "viewer"}}
	if err := h.repo.PutProject(project); err != nil {
		t.Fatal(err)
	}
	const bearer = "af_test_revoke_transfer"
	hash := sha256.Sum256([]byte(bearer))
	if err := h.repo.PutAPIToken(domain.APIToken{ID: "transfer-token", UserID: viewer.ID, TokenHash: hex.EncodeToString(hash[:])}); err != nil {
		t.Fatal(err)
	}
	// A current viewer of both projects must still leave the old stream when the
	// legacy Issue is moved. The frozen direct Run does not follow that Issue.
	const movedProject = "moved-transfer-project"
	if err := h.repo.PutProject(domain.Project{
		ID: movedProject, Name: "Moved project",
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: "viewer"}},
	}); err != nil {
		t.Fatal(err)
	}
	const stampedRunID = "stamped-transfer-run"
	if err := h.repo.PutRun(domain.Run{
		ID: stampedRunID, Status: "running",
		ExecutionContext: domain.TelemetryContext{IssueID: "revoke-issue", ProjectID: project.ID},
	}); err != nil {
		t.Fatal(err)
	}
	stream = openStream(bearer, project.ID)
	if err := h.repo.PutIssue(domain.Issue{ID: "revoke-issue", ProjectID: movedProject, Title: "Moved legacy issue"}); err != nil {
		t.Fatal(err)
	}
	expectClosed(stream)
	expectDetail(runPath, bearer, movedProject, "")
	expectDetail("/api/runs/"+stampedRunID, bearer, project.ID, project.ID)

	stream = openStream(bearer, movedProject)
	if !h.repo.RevokeAPIToken("transfer-token", viewer.ID, time.Now().UTC()) {
		t.Fatal("token was not revoked")
	}
	expectClosed(stream)
	if status := request(runPath+"/stream", bearer, "").StatusCode; status != http.StatusUnauthorized {
		t.Errorf("revoked token reconnect: %d", status)
	}
}

type heldArtifactWriter struct {
	http.ResponseWriter
	first  chan<- struct{}
	resume <-chan struct{}
}

func (w *heldArtifactWriter) Write(p []byte) (int, error) {
	n, err := w.ResponseWriter.Write(p)
	if w.first != nil {
		w.ResponseWriter.(http.Flusher).Flush()
		close(w.first)
		w.first = nil
		<-w.resume
	}
	return n, err
}
