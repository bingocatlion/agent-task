package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	htmlpkg "html"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
)

var studioReleaseVersion = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$`)

var studioAssetRef = regexp.MustCompile(`((?:href|src)=")(/[^"]+\.(?:js|css))(\?v=[^"]*)?(")`)

// The default covers released routes. The routing page retains explicit
// compatibility paths for the actions that still need the legacy shell.
const defaultExecutionRollout = "core,workbench,admin"

// Vite emits content-hashed files in assets/ using eight-character URL-safe hashes.
var studioHashedChatAsset = regexp.MustCompile(`^assets/[^/]+-[A-Za-z0-9_-]{8}\.[A-Za-z0-9]+$`)

func stampStudioIndex(static fs.FS, raw []byte) []byte {
	html := string(raw)
	if executionUIAvailable(static) {
		html = strings.Replace(html, "<!-- mantis-execution-entry -->", `<a class="button ghost small" href="/execution/">Mantis 执行平台</a>`, 1)
	}
	html = studioAssetRef.ReplaceAllStringFunc(html, func(m string) string {
		sub := studioAssetRef.FindStringSubmatch(m)
		if len(sub) < 5 {
			return m
		}
		name := strings.TrimPrefix(sub[2], "/")
		body, err := fs.ReadFile(static, name)
		if err != nil {
			return m
		}
		sum := sha256.Sum256(body)
		return sub[1] + sub[2] + "?v=" + hex.EncodeToString(sum[:8]) + sub[4]
	})
	domain := strings.TrimSpace(os.Getenv("AGENTFLOW_APP_DOMAIN"))
	if domain == "" {
		domain = strings.TrimSpace(os.Getenv("APP_DOMAIN"))
	}
	// A meta tag, not an inline script: the CSP is script-src 'self', so an
	// inline assignment would be blocked. app.js copies it onto window.
	if domain != "" && strings.Contains(html, "</head>") {
		tag := fmt.Sprintf(`<meta name="agentflow-app-domain" content="%s"></head>`, htmlpkg.EscapeString(domain))
		html = strings.Replace(html, "</head>", tag, 1)
	}
	if version := strings.TrimSpace(os.Getenv("LOOPFORGE_RELEASE_VERSION")); studioReleaseVersion.MatchString(version) {
		meta := fmt.Sprintf(`<meta name="loopforge-release-version" content="%s"></head>`, version)
		html = strings.Replace(html, "</head>", meta, 1)
	}
	html = injectBuildCommit(html)
	return []byte(html)
}

// defaultBuildCommitFile is written by docker build from the LOOPFORGE_COMMIT
// build-arg, or from git HEAD when none was passed.
const defaultBuildCommitFile = "/app/loopforge-commit"

// buildCommit is the git SHA baked into a published image. A short label in
// the corner is enough to tell two images apart.
func buildCommit() (short, full string) {
	raw := strings.ToLower(strings.TrimSpace(commitSource()))
	// 64 covers SHA-256 repositories.
	if len(raw) < 7 || len(raw) > 64 {
		return "", ""
	}
	for _, r := range raw {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return "", ""
		}
	}
	return raw[:7], raw
}

func commitSource() string {
	if raw := strings.TrimSpace(os.Getenv("LOOPFORGE_COMMIT")); raw != "" {
		return raw
	}
	path := strings.TrimSpace(os.Getenv("LOOPFORGE_COMMIT_FILE"))
	if path == "" {
		path = defaultBuildCommitFile
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(body))
}

func injectBuildCommit(html string) string {
	short, full := buildCommit()
	if short == "" || !strings.Contains(html, "</body>") {
		return html
	}
	// Inline style: login and vscode pages do not share the workbench stylesheet.
	// The CSP allows style-src 'unsafe-inline' and forbids inline scripts.
	label := fmt.Sprintf(
		`<style>.loopforge-build{position:fixed;right:12px;bottom:8px;z-index:35;margin:0;font:11px/1 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;letter-spacing:.02em;color:#7c7c82;user-select:text}</style><span class="loopforge-build" title="%s">%s</span></body>`,
		htmlpkg.EscapeString("镜像版本 "+full),
		htmlpkg.EscapeString(short),
	)
	return strings.Replace(html, "</body>", label, 1)
}

func studioFileServer(static fs.FS) http.Handler {
	const chatPath = "/chatbot/"
	files := http.FileServer(http.FS(static))
	native, _ := fs.Sub(static, "native-chat")
	nativeFiles := http.StripPrefix(chatPath, http.FileServer(http.FS(native)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/execution" || strings.HasPrefix(r.URL.Path, "/execution/") {
			serveMantisExecution(static, w, r)
			return
		}
		if r.URL.Path == "/mantis-execution" || strings.HasPrefix(r.URL.Path, "/mantis-execution/") {
			http.NotFound(w, r)
			return
		}
		if name, ok := strings.CutPrefix(r.URL.Path, chatPath); ok {
			w.Header().Set("Cache-Control", "no-store")
			if studioHashedChatAsset.MatchString(name) {
				info, err := fs.Stat(native, name)
				if errors.Is(err, fs.ErrNotExist) {
					// FileServer removes Cache-Control from its error responses.
					http.NotFound(w, r)
					return
				}
				if err == nil && info.Mode().IsRegular() {
					w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
				}
			}
			nativeFiles.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/login.html" {
			raw, err := fs.ReadFile(static, "login.html")
			if err != nil {
				files.ServeHTTP(w, r)
				return
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(injectBuildCommit(string(raw))))
			return
		}
		if r.URL.Path == "/" || r.URL.Path == "/index.html" || r.URL.Path == "/vscode.html" {
			// 每次请求实时读取并重新计算版本哈希，
			// 保证前端文件修改后无需重启服务即可生效。
			name := "index.html"
			if r.URL.Path == "/vscode.html" {
				name = "vscode.html"
			}
			var raw []byte
			if name == "index.html" && r.URL.Query().Get("mantisLegacy") != "1" {
				raw = executionRoutingPage(static)
			}
			if raw == nil {
				var err error
				raw, err = fs.ReadFile(static, name)
				if err != nil {
					files.ServeHTTP(w, r)
					return
				}
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			// 显式写状态码：gin 的 NoRoute 预设 404，隐式 WriteHeader 会沿用。
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(stampStudioIndex(static, raw))
			return
		}
		if strings.HasPrefix(r.URL.Path, "/extensions/agentflow-workspace/") ||
			r.URL.Path == "/vscode.js" || r.URL.Path == "/vscode.css" {
			w.Header().Set("Cache-Control", "no-store")
		}
		files.ServeHTTP(w, r)
	})
}

func executionUIAvailable(static fs.FS) bool {
	if os.Getenv("MANTIS_EXECUTION_UI") == "off" {
		return false
	}
	entry, err := fs.Stat(static, "mantis-execution/execution.html")
	return err == nil && entry.Mode().IsRegular()
}

// executionRolloutStages is read on each index load so a rollout file can
// switch entry routes while the engine and Runner keep their connections.
func executionRolloutStages() string {
	config := os.Getenv("MANTIS_EXECUTION_ROLLOUT")
	if strings.TrimSpace(config) == "" {
		config = defaultExecutionRollout
	}
	if file := os.Getenv("MANTIS_EXECUTION_ROLLOUT_FILE"); file != "" {
		raw, err := os.ReadFile(file)
		if err != nil {
			return ""
		}
		config = string(raw)
	}
	stages := strings.Split(strings.TrimSpace(config), ",")
	for i, stage := range stages {
		switch stage = strings.TrimSpace(stage); stage {
		case "core", "workbench", "admin":
			stages[i] = stage
		default:
			return ""
		}
	}
	return strings.Join(stages, ",")
}

func executionRoutingPage(static fs.FS) []byte {
	if !executionUIAvailable(static) {
		return nil
	}
	stages := executionRolloutStages()
	if stages == "" {
		return nil
	}
	raw, err := fs.ReadFile(static, "execution-routing.html")
	if err != nil {
		return nil
	}
	entry := `<script src="/execution-entry.js" data-rollout="` + stages + `"></script>`
	return []byte(strings.Replace(string(raw), "<!-- mantis-execution-rollout -->", entry, 1))
}

func serveMantisExecution(static fs.FS, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if (r.Method != http.MethodGet && r.Method != http.MethodHead) || !executionUIAvailable(static) {
		http.NotFound(w, r)
		return
	}
	if r.URL.Path == "/execution" {
		target := (&url.URL{Path: "/execution/", RawQuery: r.URL.RawQuery}).RequestURI()
		http.Redirect(w, r, target, http.StatusTemporaryRedirect)
		return
	}
	if r.URL.Path == "/execution/" {
		body, err := fs.ReadFile(static, "mantis-execution/execution.html")
		if err != nil {
			http.NotFound(w, r)
			return
		}
		if hub := configuredHubWeb(); hub != nil {
			body = []byte(strings.Replace(string(body), "</head>", `<meta name="mantis-hub-web" content="`+htmlpkg.EscapeString(hub.String())+`"></head>`, 1))
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if r.Method == http.MethodGet {
			_, _ = w.Write(body)
		}
		return
	}
	name := strings.TrimPrefix(r.URL.Path, "/execution/")
	entry, err := fs.Stat(static, "mantis-execution/"+name)
	if !strings.HasPrefix(name, "assets/") || !fs.ValidPath(name) || err != nil || !entry.Mode().IsRegular() {
		http.NotFound(w, r)
		return
	}
	if studioHashedChatAsset.MatchString(name) {
		w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
	}
	http.ServeFileFS(w, r, static, "mantis-execution/"+name)
}

// Restrict the frame source to the configured HTTP origin. Host syntax is also
// checked because the origin is interpolated into a CSP source expression.
var hubFrameHost = regexp.MustCompile(`^[a-zA-Z0-9.:[\]\-]+$`)

func configuredHubWeb() *url.URL {
	hub, err := url.Parse(strings.TrimSpace(os.Getenv("MANTIS_HUB_WEB_URL")))
	if err != nil || (hub.Scheme != "https" && hub.Scheme != "http") || hub.Hostname() == "" || !hubFrameHost.MatchString(hub.Host) || hub.User != nil || hub.RawQuery != "" || hub.Fragment != "" {
		return nil
	}
	return hub
}
