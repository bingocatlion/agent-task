package httpapi

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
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
	openStream := func(bearer string) *bufio.Reader {
		t.Helper()
		response := request(runPath+"/stream", bearer, "")
		if response.StatusCode != http.StatusOK {
			t.Fatalf("open stream status %d", response.StatusCode)
		}
		reader := bufio.NewReader(response.Body)
		for {
			line, err := reader.ReadString('\n')
			if err != nil {
				t.Fatal(err)
			}
			if line == "\n" {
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
	stream := openStream("")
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
	stream = openStream(bearer)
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
