package httpapi

import (
	"bytes"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func TestServeGateMCPBinarySelectsPlatformArtifact(t *testing.T) {
	dir := t.TempDir()
	linux := filepath.Join(dir, "agentflow-gate-mcp-linux-arm64")
	if err := os.WriteFile(linux, []byte("linux-arm64-gate"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_GATE_MCP_BINARY", filepath.Join(dir, "agentflow-gate-mcp-{os}-{arch}"))
	g := gin.New()
	g.GET("/runners/agentflow-gate-mcp", serveGateMCPBinary)
	rec := httptest.NewRecorder()
	g.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/runners/agentflow-gate-mcp?os=linux&arch=arm64", nil))
	if rec.Code != http.StatusOK || rec.Body.String() != "linux-arm64-gate" {
		t.Fatalf("status=%d body=%q", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Content-Disposition"); got != `attachment; filename="agentflow-gate-mcp"` {
		t.Fatalf("content disposition=%q", got)
	}
	rec = httptest.NewRecorder()
	g.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/runners/agentflow-gate-mcp?os=linux&arch=arm64&metadata=1", nil))
	var metadata struct {
		SHA256 string `json:"sha256"`
	}
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &metadata) != nil {
		t.Fatalf("metadata status=%d body=%q", rec.Code, rec.Body.String())
	}
	want := sha256.Sum256([]byte("linux-arm64-gate"))
	if metadata.SHA256 != hex.EncodeToString(want[:]) {
		t.Fatalf("metadata checksum=%s want=%x", metadata.SHA256, want)
	}
}

func TestServeGateMCPBinaryBuildsAndInvalidatesSourceCache(t *testing.T) {
	root := t.TempDir()
	for _, dir := range []string{"cmd/agentflow-runner", "cmd/agentflow-gate-mcp", "internal"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	cache := t.TempDir()
	for _, variable := range []string{"TMPDIR", "TEMP", "TMP"} {
		t.Setenv(variable, cache)
	}
	t.Setenv("AGENTFLOW_GATE_MCP_BINARY", "")
	t.Setenv("AGENTFLOW_SOURCE_ROOT", root)
	t.Setenv("GOWORK", "off")
	t.Setenv("GOTOOLCHAIN", "local")
	t.Setenv("GOPROXY", "off")
	t.Setenv("GOFLAGS", "")
	request := func() *httptest.ResponseRecorder {
		g := gin.New()
		g.GET("/runners/agentflow-gate-mcp", serveGateMCPBinary)
		rec := httptest.NewRecorder()
		g.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/runners/agentflow-gate-mcp?os=linux&arch=amd64", nil))
		return rec
	}
	if rec := request(); rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "源码摘要") {
		t.Fatalf("missing source manifest response = %d %s", rec.Code, rec.Body.String())
	}
	for name, content := range map[string]string{
		"go.mod":                         "module example.invalid/gatefixture\n\ngo 1.22\n",
		"go.sum":                         "",
		"cmd/agentflow-gate-mcp/main.go": "package main\nfunc main() {}\n",
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	built := request()
	if built.Code != http.StatusOK {
		t.Fatalf("source build status = %d %s", built.Code, built.Body.String())
	}
	file, err := elf.NewFile(bytes.NewReader(built.Body.Bytes()))
	if err != nil {
		t.Fatalf("source download was not a Linux ELF binary: %v", err)
	}
	defer file.Close()
	if file.Class != elf.ELFCLASS64 || file.Machine != elf.EM_X86_64 {
		t.Fatalf("source download platform = %v/%v", file.Class, file.Machine)
	}

	t.Setenv("PATH", t.TempDir())
	if rec := request(); rec.Code != http.StatusOK || !bytes.Equal(rec.Body.Bytes(), built.Body.Bytes()) {
		t.Fatalf("identical source with no compiler did not return the cached binary: status=%d", rec.Code)
	}
	if err := os.WriteFile(filepath.Join(root, "cmd/agentflow-gate-mcp/main.go"), []byte("package main\nfunc main() { panic(\"new source\") }\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if rec := request(); rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "构建 Gate MCP") {
		t.Fatalf("modified source with no compiler served the previous build: status=%d", rec.Code)
	}
}
