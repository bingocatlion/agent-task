package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"

	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"agentflow/internal/tracker"
	webassets "agentflow/web"
)

func TestStudioIndexStampsAssetsWithContentHash(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_ROLLOUT", "legacy")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT_FILE", "")
	static, err := fs.Sub(webassets.Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	js, err := fs.ReadFile(static, "app.js")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(js)
	want := hex.EncodeToString(sum[:8])
	root := t.TempDir()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := New(s, engine.New(s, runtime.NewManager(filepath.Join(root, "workspaces"))), tracker.NewService(), "", "")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("GET /: %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Body)
	html := string(body)
	if !strings.Contains(html, "/app.js?v="+want) {
		t.Fatalf("index.html should stamp app.js with content hash %s, got snippet around script: %s", want, snippet(html, "app.js"))
	}
	if strings.Contains(html, "/app.js?v=20260820s6") || strings.Contains(html, "/app.js?v=20260820s5") {
		t.Fatal("hand-edited cache-bust versions should be replaced")
	}
	css, err := fs.ReadFile(static, "observability.css")
	if err != nil {
		t.Fatal(err)
	}
	cssHash := sha256.Sum256(css)
	if want := `/observability.css?v=` + hex.EncodeToString(cssHash[:8]) + `"`; !strings.Contains(html, want) {
		t.Fatalf("served index must use the activity stylesheet's content hash: want %s, got %s", want, snippet(html, "observability.css"))
	}
}

func TestMantisExecutionBundleUsesItsOwnEntryAndHashedAssets(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_UI", "")
	bundle := fstest.MapFS{
		"index.html":                              {Data: []byte("legacy studio")},
		"mantis-execution/execution.html":         {Data: []byte("Mantis execution")},
		"mantis-execution/assets/run-abcdef12.js": {Data: []byte("execution bundle")},
	}
	for _, test := range []struct {
		path, body, cache string
		status            int
	}{
		{"/execution/", "Mantis execution", "no-store", http.StatusOK},
		{"/execution/assets/run-abcdef12.js", "execution bundle", "public, max-age=31536000, immutable", http.StatusOK},
		{"/execution/assets/missing.js", "404 page not found", "no-store", http.StatusNotFound},
		{"/", "legacy studio", "no-cache", http.StatusOK},
	} {
		rec := httptest.NewRecorder()
		studioFileServer(bundle).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, test.path, nil))
		if rec.Code != test.status || !strings.Contains(rec.Body.String(), test.body) || rec.Header().Get("Cache-Control") != test.cache {
			t.Errorf("%s: got status %d, cache %q, body %q", test.path, rec.Code, rec.Header().Get("Cache-Control"), rec.Body.String())
		}
	}
	rec := httptest.NewRecorder()
	studioFileServer(bundle).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/execution?code=test-code", nil))
	if rec.Code != http.StatusTemporaryRedirect || rec.Header().Get("Location") != "/execution/?code=test-code" {
		t.Fatalf("execution slash redirect dropped the callback: %d %q", rec.Code, rec.Header().Get("Location"))
	}
	t.Setenv("MANTIS_EXECUTION_UI", "off")
	rec = httptest.NewRecorder()
	studioFileServer(bundle).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/execution/", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("disabled execution bundle returned %d", rec.Code)
	}
}

func TestExecutionRolloutUsesApprovedStagesAndAllowsLiveRollback(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_UI", "")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT", "core")
	config := filepath.Join(t.TempDir(), "execution-rollout")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT_FILE", config)
	bundle := fstest.MapFS{
		"index.html":                      {Data: []byte("legacy studio")},
		"execution-routing.html":          {Data: []byte("<head><!-- mantis-execution-rollout --></head>")},
		"execution-entry.js":              {Data: []byte("// routing")},
		"mantis-execution/execution.html": {Data: []byte("Mantis execution")},
	}
	server := studioFileServer(bundle)
	index := func() string {
		t.Helper()
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("root returned %d", rec.Code)
		}
		return rec.Body.String()
	}
	if html := index(); strings.Contains(html, "execution-entry.js") {
		t.Fatalf("missing rollout configuration must open legacy: %s", html)
	}
	for _, test := range []struct{ configuration, stages string }{
		{"core, workbench\n", "core,workbench"},
		{"core,admin", "core,admin"},
		{"legacy\n", ""},
		{"core,unexpected", ""},
	} {
		if err := os.WriteFile(config, []byte(test.configuration), 0600); err != nil {
			t.Fatal(err)
		}
		html := index()
		if test.stages == "" {
			if strings.Contains(html, "execution-entry.js") {
				t.Errorf("%q must open legacy: %s", test.configuration, html)
			}
		} else if !strings.Contains(html, `data-rollout="`+test.stages+`"`) || !strings.Contains(html, `src="/execution-entry.js?v=`) {
			t.Errorf("%q must load the routing entry with stages %q: %s", test.configuration, test.stages, html)
		}
	}
	t.Setenv("MANTIS_EXECUTION_ROLLOUT_FILE", "")
	if html := index(); !strings.Contains(html, `data-rollout="core"`) {
		t.Fatalf("environment rollout stages were lost: %s", html)
	}
	t.Setenv("MANTIS_EXECUTION_UI", "off")
	if html := index(); strings.Contains(html, "execution-entry.js") {
		t.Fatalf("disabled execution UI must not redirect: %s", html)
	}
}

func TestDefaultExecutionEntryDoesNotLoadLegacyStudioAssets(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_UI", "")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT", "")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT_FILE", "")
	bundle := fstest.MapFS{
		"index.html":                      {Data: []byte(`<script src="/app.js"></script>legacy studio`)},
		"execution-routing.html":          {Data: []byte(`<!-- mantis-execution-rollout -->Mantis routing`)},
		"app.js":                          {Data: []byte("// legacy")},
		"execution-entry.js":              {Data: []byte("// routing")},
		"mantis-execution/execution.html": {Data: []byte("Mantis execution")},
	}
	server := studioFileServer(bundle)
	for _, target := range []string{"/", "/index.html"} {
		request := httptest.NewRequest(http.MethodGet, target, nil)
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, request)
		body := rec.Body.String()
		if rec.Code != http.StatusOK || !strings.Contains(body, `data-rollout="core,workbench,admin"`) ||
			!strings.Contains(body, "Mantis routing") || strings.Contains(body, "/app.js") {
			t.Errorf("default %s loaded the legacy page instead of the routing entry: %d %s", target, rec.Code, body)
		}
	}
	rec := httptest.NewRecorder()
	server.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/?mantisLegacy=1", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/app.js?v=") {
		t.Fatalf("legacy compatibility page is unavailable: %d %s", rec.Code, rec.Body)
	}
}

func TestLegacyStudioExecutionSDKFollowsTheRollbackPage(t *testing.T) {
	t.Setenv("MANTIS_EXECUTION_UI", "")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT", "core")
	t.Setenv("MANTIS_EXECUTION_ROLLOUT_FILE", "")
	bundle := fstest.MapFS{
		"index.html":                            {Data: []byte(studioExecutionSDKMarker + "legacy studio")},
		"login.html":                            {Data: []byte(studioExecutionSDKMarker + "legacy login")},
		"execution-routing.html":                {Data: []byte("routing")},
		"mantis-execution/execution.html":       {Data: []byte("execution")},
		"execution-sdk/" + studioExecutionSDKJS: {Data: []byte("export default () => {}")},
	}
	const baseCSP = "default-src 'self'; script-src 'self'; object-src 'none'"
	request := func(server http.Handler, path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		rec.Header().Set("Content-Security-Policy", baseCSP)
		server.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}
	legacy := "/?mantisLegacy=1"
	withoutWasm := request(studioFileServer(bundle), legacy)
	if strings.Contains(withoutWasm.Body.String(), "<meta") || withoutWasm.Header().Get("Content-Security-Policy") != baseCSP {
		t.Fatalf("partial bundles must retain the source-build page: %s", withoutWasm.Body.String())
	}
	if login := request(studioFileServer(bundle), "/login.html"); strings.Contains(login.Body.String(), "<meta") || login.Header().Get("Content-Security-Policy") != baseCSP {
		t.Fatalf("login without WASM must preserve the fallback and CSP: %s", login.Body.String())
	}

	wasm := "execution-sdk/" + studioExecutionSDKWasm
	bundle[wasm] = &fstest.MapFile{Data: []byte{0, 'a', 's', 'm'}}
	if sdk := loadStudioExecutionSDK(bundle); strings.Contains(sdk.meta(), "data-stream") {
		t.Fatalf("a source build with only WASM must not advertise the stream module: %s", sdk.meta())
	}
	stream := "execution-sdk/" + studioExecutionSDKStream
	bundle[stream] = &fstest.MapFile{Data: []byte("export const streamRunWith = () => {}")}
	server := studioFileServer(bundle)
	sdk := loadStudioExecutionSDK(bundle)
	index := request(server, legacy)
	if !strings.Contains(index.Body.String(), sdk.meta()) ||
		!strings.Contains(index.Body.String(), `data-stream="`+sdk.prefix+studioExecutionSDKStream+`"`) ||
		!strings.Contains(index.Header().Get("Content-Security-Policy"), "'wasm-unsafe-eval'") ||
		strings.Contains(index.Header().Get("Content-Security-Policy"), "'unsafe-eval'") {
		t.Fatalf("legacy page needs the paired bindings under its existing CSP: %s", index.Body.String())
	}
	if root := request(server, "/"); root.Body.String() != "routing" || root.Header().Get("Content-Security-Policy") != baseCSP {
		t.Fatalf("the routing page should remain independent: %s", root.Body.String())
	}
	if login := request(server, "/login.html"); !strings.Contains(login.Body.String(), sdk.meta()) ||
		!strings.Contains(login.Header().Get("Content-Security-Policy"), "'wasm-unsafe-eval'") ||
		strings.Contains(login.Header().Get("Content-Security-Policy"), "'unsafe-eval'") {
		t.Fatalf("login needs the packaged SDK and scoped WASM permission: %s", login.Body.String())
	}
	t.Setenv("MANTIS_EXECUTION_ROLLOUT", "legacy")
	if rollback := request(server, "/"); !strings.Contains(rollback.Body.String(), sdk.meta()) {
		t.Fatalf("the rollback page needs the same SDK: %s", rollback.Body.String())
	}
	for name, contentType := range map[string]string{
		studioExecutionSDKJS:     "text/javascript; charset=utf-8",
		studioExecutionSDKWasm:   "application/wasm",
		studioExecutionSDKStream: "text/javascript; charset=utf-8",
	} {
		reply := request(server, sdk.prefix+name)
		if reply.Code != 200 || reply.Header().Get("Content-Type") != contentType ||
			!strings.Contains(reply.Header().Get("Cache-Control"), "immutable") {
			t.Errorf("invalid content for %s: %d %v", name, reply.Code, reply.Header())
		}
	}
	bundle[stream] = &fstest.MapFile{Data: []byte("export const streamRunWith = () => 2")}
	next := studioFileServer(bundle)
	if stale := request(next, sdk.prefix+studioExecutionSDKWasm); stale.Code != 404 {
		t.Fatalf("stale URLs must not serve new WASM: %d", stale.Code)
	}
	if raw := request(next, studioExecutionSDKRoot+studioExecutionSDKWasm); raw.Code != 404 {
		t.Fatalf("unversioned WASM should be unavailable: %d", raw.Code)
	}
}

func TestStudioStylesheetChangesInvalidateURLWithoutEditingIndex(t *testing.T) {
	const index = `<html><head><link rel="stylesheet" href="/observability.css?v=20261031metrics2"></head></html>`
	static := fstest.MapFS{
		"index.html":        {Data: []byte(index)},
		"observability.css": {Data: []byte(`.node-activity-inline{color:gray}`)},
	}
	h := studioFileServer(static)
	previousURL := ""
	for _, css := range []string{
		`.node-activity-inline{color:gray}`,
		`.node-activity-inline.is-running{animation:shimmer 2.4s infinite}`,
	} {
		// The deployment changes only the stylesheet; keep the same HTML and handler.
		static["observability.css"].Data = []byte(css)
		sum := sha256.Sum256([]byte(css))
		url := "/observability.css?v=" + hex.EncodeToString(sum[:8])
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		if rec.Code != http.StatusOK || rec.Header().Get("Cache-Control") != "no-cache" {
			t.Fatalf("index must be revalidated: status=%d cache=%q", rec.Code, rec.Header().Get("Cache-Control"))
		}
		if !strings.Contains(rec.Body.String(), `href="`+url+`"`) || strings.Contains(rec.Body.String(), "20261031metrics2") {
			t.Fatalf("handwritten version must be replaced by the current stylesheet hash: %s", rec.Body.String())
		}
		if url == previousURL {
			t.Fatal("changed stylesheet reused its immutable URL")
		}
		asset := httptest.NewRecorder()
		h.ServeHTTP(asset, httptest.NewRequest(http.MethodGet, url, nil))
		if asset.Code != http.StatusOK || asset.Body.String() != css {
			t.Fatalf("stamped URL must serve the matching stylesheet: status=%d body=%q", asset.Code, asset.Body.String())
		}
		previousURL = url
	}
}

func TestStudioChatbotCacheControl(t *testing.T) {
	const immutable = "public, max-age=31536000, immutable"
	static := fstest.MapFS{
		"native-chat/index.html":                         {Data: []byte(`<script src="/chatbot/assets/main-CiKeIPH5.js"></script>`)},
		"native-chat/preview.html":                       {Data: []byte("Preview")},
		"native-chat/prompt-editor.js":                   {Data: []byte("Prompt editor")},
		"native-chat/assets/main-CiKeIPH5.js":            {Data: []byte("Main module")},
		"native-chat/assets/ReferenceInput-DP7mt_8J.css": {Data: []byte(".reference-input {}")},
		"native-chat/assets/logo-XY0-1_qA.svg":           {Data: []byte("<svg/>")},
		"native-chat/assets/stable.js":                   {Data: []byte("Stable module")},
	}
	h := studioFileServer(static)
	for _, tt := range []struct {
		path  string
		cache string
	}{
		{"/chatbot/", "no-store"},
		{"/chatbot/preview.html", "no-store"},
		{"/chatbot/prompt-editor.js", "no-store"},
		{"/chatbot/assets/stable.js?v=manual", "no-store"},
		{"/chatbot/assets/main-CiKeIPH5.js", immutable},
		{"/chatbot/assets/ReferenceInput-DP7mt_8J.css", immutable},
		{"/chatbot/assets/logo-XY0-1_qA.svg", immutable},
	} {
		t.Run(tt.path, func(t *testing.T) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tt.path, nil))
			if got := rec.Header().Get("Cache-Control"); rec.Code != http.StatusOK || got != tt.cache {
				t.Fatalf("GET %s: status=%d cache=%q, want status=200 cache=%q", tt.path, rec.Code, got, tt.cache)
			}
		})
	}

	missing := httptest.NewRecorder()
	h.ServeHTTP(missing, httptest.NewRequest(http.MethodGet, "/chatbot/assets/missing-AbCd1234.js", nil))
	if cache := missing.Header().Get("Cache-Control"); missing.Code != http.StatusNotFound || cache != "no-store" {
		t.Fatalf("missing asset: status=%d cache=%q, want status=404 cache=no-store", missing.Code, cache)
	}
}

func TestStudioVscodePageStampsAssetsWithContentHash(t *testing.T) {
	static, err := fs.Sub(webassets.Files, ".")
	if err != nil {
		t.Fatal(err)
	}
	js, err := fs.ReadFile(static, "vscode.js")
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(js)
	want := hex.EncodeToString(sum[:8])
	root := t.TempDir()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := New(s, engine.New(s, runtime.NewManager(filepath.Join(root, "workspaces"))), tracker.NewService(), "", "")
	req := httptest.NewRequest(http.MethodGet, "/vscode.html", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("GET /vscode.html: %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Body)
	html := string(body)
	if !strings.Contains(html, "./vscode.js?v="+want) {
		t.Fatalf("vscode.html should stamp vscode.js with content hash %s, got snippet around script: %s", want, snippet(html, "vscode.js"))
	}
	if !strings.Contains(html, `id="workbench"`) || !strings.Contains(html, "./vscode.js?v="+want) {
		t.Fatal("vscode.html should host the vscode-web workbench")
	}
	if rec.Header().Get("X-Frame-Options") != "SAMEORIGIN" {
		t.Fatalf("vscode.html must be embeddable same-origin, got X-Frame-Options=%q", rec.Header().Get("X-Frame-Options"))
	}
	if !strings.Contains(rec.Header().Get("Content-Security-Policy"), "frame-ancestors 'self'") {
		t.Fatalf("vscode.html CSP should allow same-origin framing, got %q", rec.Header().Get("Content-Security-Policy"))
	}
}

func TestStudioIndexInjectsAppDomain(t *testing.T) {
	t.Setenv("AGENTFLOW_APP_DOMAIN", "loopforge-test.example.com")
	root := t.TempDir()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := New(s, engine.New(s, runtime.NewManager(filepath.Join(root, "workspaces"))), tracker.NewService(), "", "")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != 200 {
		t.Fatalf("GET /: %d", rec.Code)
	}
	body, _ := io.ReadAll(rec.Body)
	html := string(body)
	want := `<meta name="agentflow-app-domain" content="loopforge-test.example.com"></head>`
	if !strings.Contains(html, want) {
		t.Fatalf("expected injected domain meta %q, got snippet: %s", want, snippet(html, "agentflow-app-domain"))
	}
	// The CSP forbids inline scripts, so nothing may be injected as one.
	if strings.Contains(html, "<script>") {
		t.Fatalf("index.html carries an inline script the CSP would block: %s", snippet(html, "<script>"))
	}
}

func TestStudioPagesShowShortBuildCommit(t *testing.T) {
	t.Setenv("LOOPFORGE_COMMIT", "60FC455aabbccddeeff001122334455667788990")
	static := fstest.MapFS{
		"index.html":  {Data: []byte(`<html><head></head><body><div id="app"></div></body></html>`)},
		"login.html":  {Data: []byte(`<html><body class="login-page"></body></html>`)},
		"vscode.html": {Data: []byte(`<html><body><div id="workbench"></div></body></html>`)},
	}
	h := studioFileServer(static)
	want := `class="loopforge-build" title="镜像版本 60fc455aabbccddeeff001122334455667788990">60fc455</span>`
	for _, path := range []string{"/", "/login.html", "/vscode.html"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d", path, rec.Code)
		}
		body := rec.Body.String()
		if !strings.Contains(body, want) || strings.Contains(body, "<script>") {
			t.Fatalf("%s should show the short commit without an inline script: %s", path, body)
		}
		if !strings.Contains(body, "position:fixed;right:12px;bottom:8px") {
			t.Fatalf("%s commit label should sit in the corner: %s", path, body)
		}
	}
}

func TestStudioPagesShowCommitBakedByDockerBuild(t *testing.T) {
	t.Setenv("LOOPFORGE_COMMIT", "")
	path := filepath.Join(t.TempDir(), "loopforge-commit")
	if err := os.WriteFile(path, []byte("60fc455aabbccddeeff001122334455667788990\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LOOPFORGE_COMMIT_FILE", path)
	static := fstest.MapFS{
		"index.html": {Data: []byte(`<html><body></body></html>`)},
	}
	rec := httptest.NewRecorder()
	studioFileServer(static).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if !strings.Contains(rec.Body.String(), `>60fc455</span>`) {
		t.Fatalf("docker-build commit file should show in the corner: %s", rec.Body.String())
	}
}

func TestStudioPagesShowSHA256BuildCommit(t *testing.T) {
	t.Setenv("LOOPFORGE_COMMIT", strings.Repeat("60fc455a", 8))
	static := fstest.MapFS{
		"index.html": {Data: []byte(`<html><body></body></html>`)},
	}
	rec := httptest.NewRecorder()
	studioFileServer(static).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if !strings.Contains(rec.Body.String(), `>60fc455</span>`) {
		t.Fatalf("a 64-character commit should show in the corner: %s", rec.Body.String())
	}
}

func TestStudioPagesOmitUnsafeOrMissingBuildCommit(t *testing.T) {
	t.Setenv("LOOPFORGE_COMMIT_FILE", filepath.Join(t.TempDir(), "missing"))
	static := fstest.MapFS{
		"index.html": {Data: []byte(`<html><body></body></html>`)},
	}
	h := studioFileServer(static)
	for _, commit := range []string{"", "60fc45", "<img src=x onerror=alert(1)>", "60fc455;rm", "not-a-sha"} {
		t.Run(commit, func(t *testing.T) {
			t.Setenv("LOOPFORGE_COMMIT", commit)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			if strings.Contains(rec.Body.String(), "loopforge-build") || strings.Contains(rec.Body.String(), "onerror") {
				t.Fatalf("commit %q must not be rendered: %s", commit, rec.Body.String())
			}
		})
	}
}

// The OAuth callback lands here in a separate tab; the page must render under
// the global CSP, so its script is external and nothing secret is on it.
func TestStudioServesGongfengOAuthDonePage(t *testing.T) {
	root := t.TempDir()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := New(s, engine.New(s, runtime.NewManager(filepath.Join(root, "workspaces"))), tracker.NewService(), "", "")
	get := func(path string) (*httptest.ResponseRecorder, string) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		body, _ := io.ReadAll(rec.Body)
		return rec, string(body)
	}
	rec, page := get("/gongfeng-oauth-done.html")
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("GET done page: %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	if !strings.Contains(rec.Header().Get("Content-Security-Policy"), "script-src 'self'") {
		t.Fatalf("done page must stay under the global CSP, got %q", rec.Header().Get("Content-Security-Policy"))
	}
	if strings.Contains(page, "<script>") || !strings.Contains(page, `<script src="./gongfeng-oauth-done.js" defer></script>`) {
		t.Fatalf("done page must load only its same-origin script: %s", snippet(page, "<script"))
	}
	for _, want := range []string{"工蜂授权已完成", "可以关闭此页面回到原页面继续", `id="closePage"`, "关闭页面", `href="./"`, "打开平台"} {
		if !strings.Contains(page, want) {
			t.Fatalf("done page misses %q", want)
		}
	}
	rec, script := get("/gongfeng-oauth-done.js")
	if rec.Code != http.StatusOK || !strings.Contains(rec.Header().Get("Content-Type"), "javascript") {
		t.Fatalf("GET done script: %d %q", rec.Code, rec.Header().Get("Content-Type"))
	}
	for _, want := range []string{"new BroadcastChannel('agentflow-gongfeng-oauth')", "postMessage({type:'gongfeng-oauth-completed'})", "window.close()", "setTimeout(showManual,500)"} {
		if !strings.Contains(script, want) {
			t.Fatalf("done script misses %q", want)
		}
	}
	for _, leak := range []string{"location.search", "location.hash", "code", "state", "token"} {
		if strings.Contains(script, leak) {
			t.Fatalf("done script must not touch %q", leak)
		}
	}
}

func TestStudioServesSiteIcons(t *testing.T) {
	root := t.TempDir()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	h := New(s, engine.New(s, runtime.NewManager(filepath.Join(root, "workspaces"))), tracker.NewService(), "", "")
	icons := map[string]string{
		"/favicon.svg":          "image/svg+xml",
		"/favicon.png":          "image/png",
		"/favicon.ico":          "image/",
		"/apple-touch-icon.png": "image/png",
	}
	for path, wantType := range icons {
		req := httptest.NewRequest(http.MethodGet, path+"?v=2", nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Fatalf("GET %s: %d (%d bytes); is it in web/embed.go?", path, rec.Code, rec.Body.Len())
		}
		if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, wantType) {
			t.Fatalf("GET %s: Content-Type %q, want %s*", path, got, wantType)
		}
	}
	for _, page := range []string{"/", "/vscode.html"} {
		req := httptest.NewRequest(http.MethodGet, page, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		html := rec.Body.String()
		for _, link := range []string{
			`<link rel="icon" type="image/svg+xml" href="/favicon.svg?v=`,
			`<link rel="apple-touch-icon" href="/apple-touch-icon.png?v=`,
		} {
			if page == "/vscode.html" {
				link = strings.Replace(link, `href="/`, `href="./`, 1)
			}
			if !strings.Contains(html, link) {
				t.Fatalf("%s head missing %s", page, link)
			}
		}
	}
}

func snippet(s, needle string) string {
	i := strings.Index(s, needle)
	if i < 0 {
		return "<missing>"
	}
	start := i - 20
	if start < 0 {
		start = 0
	}
	end := i + 40
	if end > len(s) {
		end = len(s)
	}
	return s[start:end]
}

func TestStudioReleaseVersionIsStampedOnlyForReleaseTags(t *testing.T) {
	static := fstest.MapFS{"index.html": {Data: []byte(`<html><head></head><body></body></html>`)}}
	h := studioFileServer(static)
	for _, version := range []string{"v0.4.1-rc.1", "", "main", "<img src=x onerror=alert(1)>"} {
		t.Run(version, func(t *testing.T) {
			t.Setenv("LOOPFORGE_RELEASE_VERSION", version)
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
			want := version == "v0.4.1-rc.1"
			if got := strings.Contains(rec.Body.String(), `<meta name="loopforge-release-version" content="v0.4.1-rc.1">`); got != want ||
				strings.Contains(rec.Body.String(), "onerror") {
				t.Fatalf("unexpected release metadata: %s", rec.Body.String())
			}
		})
	}
}
