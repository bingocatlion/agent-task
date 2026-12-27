package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
)

func TestProbeCLIModelsUsesOfficialEndpointWithoutBaseURL(t *testing.T) {
	h, owner := workbenchFixture(t)
	original := assistantEngineDiscover
	t.Cleanup(func() { assistantEngineDiscover = original })
	handlers := &usersHandlers{deps: h.deps}
	for _, check := range []struct {
		engine, url string
		anthropic   bool
	}{
		{"codex", "https://api.openai.com/v1", false},
		{"claude-code", "https://api.anthropic.com", true},
		{"kimi", "https://api.kimi.com/coding/v1", false},
		{"dsh", "https://api.deepseek.com", false},
		{"zcode", "https://open.bigmodel.cn/api/coding/paas/v4", false},
	} {
		t.Run(check.engine, func(t *testing.T) {
			called := false
			assistantEngineDiscover = func(_ context.Context, anthropic bool, key, endpoint string) ([]assistantDiscoveredModel, error) {
				called = true
				if anthropic != check.anthropic || endpoint != check.url || key != "fixture-key" {
					t.Fatalf("unexpected probe: Anthropic=%v endpoint=%s", anthropic, endpoint)
				}
				return []assistantDiscoveredModel{{ID: "official-model"}}, nil
			}
			input := bytes.NewBufferString(`{"engine":"` + check.engine + `","apiKey":"fixture-key","baseUrl":""}`)
			c, w := workbenchContext(owner, http.MethodPost, "/", input)
			c.Params = gin.Params{{Key: "id", Value: strconv.FormatInt(owner.ID, 10)}}
			handlers.probeCLIModels(c)
			if !called || w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"source":"official"`) ||
				!strings.Contains(w.Body.String(), `"id":"official-model"`) || !strings.Contains(w.Body.String(), `"connected":true`) {
				t.Fatalf("result %d %s", w.Code, w.Body.String())
			}
		})
	}
}

func TestCLIModelProbeUsesSelectedAccountAndUnsavedForm(t *testing.T) {
	h, owner := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	selectedURL := "https://models-selected.invalid/v1"
	legacyURL := "https://models-legacy.invalid/v1"
	const selectedKey = "fixture-selected-key"
	const previewKey = "fixture-unsaved-key"
	if _, err := h.repo.UpdateUserCredentials(owner.ID, repo.UserCredentialUpdate{
		CodexAPIKey: "fixture-legacy-key", CodexBaseURL: &legacyURL,
	}); err != nil {
		t.Fatal(err)
	}
	if err := selected.PutUser(domain.User{ID: owner.ID, LoginName: owner.LoginName}); err != nil {
		t.Fatal(err)
	}
	if _, err := selected.UpdateUserCredentials(owner.ID, repo.UserCredentialUpdate{CodexBaseURL: &selectedURL}); err != nil {
		t.Fatal(err)
	}
	h.accountStore = selected.UsersRepo
	handlers := &usersHandlers{deps: h.deps}
	probe := func(t *testing.T, actor domain.User, input string, want int) cliModelProbeResult {
		t.Helper()
		c, rec := workbenchContext(actor, http.MethodPost, "/", bytes.NewBufferString(input))
		c.Params = gin.Params{{Key: "id", Value: strconv.FormatInt(owner.ID, 10)}}
		handlers.probeCLIModels(c)
		if rec.Code != want {
			t.Fatalf("probe returned HTTP %d, want %d", rec.Code, want)
		}
		for _, key := range []string{selectedKey, previewKey, "fixture-legacy-key"} {
			if strings.Contains(rec.Body.String(), key) {
				t.Fatal("probe response exposed a fixture credential")
			}
		}
		var result cliModelProbeResult
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	original := assistantEngineDiscover
	t.Cleanup(func() { assistantEngineDiscover = original })
	assistantEngineDiscover = func(context.Context, bool, string, string) ([]assistantDiscoveredModel, error) {
		t.Fatal("probe contacted a provider without an authorized selected credential")
		return nil, nil
	}
	foreign := domain.User{ID: owner.ID + 1, LoginName: "other-user"}
	probe(t, foreign, `{"engine":"codex"}`, http.StatusForbidden)
	if result := probe(t, owner, `{"engine":"codex"}`, http.StatusOK); !strings.Contains(result.Error, "Codex API Key") || result.Connected {
		t.Fatalf("probe with revoked credentials returned %+v", result)
	}
	if _, err := selected.UpdateUserCredentials(owner.ID, repo.UserCredentialUpdate{CodexAPIKey: selectedKey}); err != nil {
		t.Fatal(err)
	}
	for _, check := range []struct {
		name   string
		input  string
		key    string
		url    string
		source string
	}{
		{"saved", `{"engine":"codex"}`, selectedKey, selectedURL, "remote"},
		{"unsaved key", `{"engine":"codex","apiKey":" fixture-unsaved-key "}`, previewKey, selectedURL, "remote"},
		{"explicit official endpoint", `{"engine":"codex","baseUrl":""}`, selectedKey, "https://api.openai.com/v1", "official"},
	} {
		t.Run(check.name, func(t *testing.T) {
			calls := 0
			assistantEngineDiscover = func(_ context.Context, anthropic bool, key, url string) ([]assistantDiscoveredModel, error) {
				calls++
				if key != check.key || url != check.url || anthropic {
					t.Fatal("probe sent unexpected endpoint, protocol, or credential")
				}
				return []assistantDiscoveredModel{{ID: "selected-model"}}, nil
			}
			result := probe(t, owner, check.input, http.StatusOK)
			if calls != 1 || result.Source != check.source || !result.Connected || result.Error != "" ||
				len(result.Models) != 1 || result.Models[0].ID != "selected-model" {
				t.Fatalf("probe returned %+v after %d provider requests", result, calls)
			}
		})
	}
	saved, found := selected.User(owner.ID)
	if !found || saved.CodexAPIKey != selectedKey || saved.CodexBaseURL != selectedURL {
		t.Fatal("unsaved probe changed the selected account")
	}
}

func TestProbeCodeBuddyIOAModelsReportsMissingCLI(t *testing.T) {
	h, owner := workbenchFixture(t)
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("AGENTFLOW_CODEBUDDY_BIN", "")
	t.Setenv("AGENTFLOW_MANAGED_CLI_ROOT", "")
	t.Setenv("AGENTFLOW_RUNTIME_CLI_DIR", t.TempDir())
	original := assistantCLIGlobalDirs
	assistantCLIGlobalDirs = []string{bin}
	t.Cleanup(func() { assistantCLIGlobalDirs = original })

	payload := bytes.NewBufferString(`{"engine":"codebuddy","environment":"ioa"}`)
	c, w := workbenchContext(owner, http.MethodPost, "/", payload)
	c.Params = gin.Params{{Key: "id", Value: strconv.FormatInt(owner.ID, 10)}}
	(&usersHandlers{deps: h.deps}).probeCLIModels(c)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "没有安装") {
		t.Fatalf("missing CodeBuddy CLI: %d %s", w.Code, w.Body.String())
	}
}

func TestDiscoverGeminiModelsKeepsGenerativeIDs(t *testing.T) {
	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1beta/models" || r.Header.Get("x-goog-api-key") != "fixture-key" {
			http.Error(w, "unexpected model-list request", http.StatusBadRequest)
			return
		}
		_, _ = io.WriteString(w, `{"models":[
			{"name":"models/embedding","supportedGenerationMethods":["embedContent"]},
			{"name":"models/gemini-fixture","displayName":"Gemini Fixture","supportedGenerationMethods":["generateContent"]}
		]}`)
	}))
	t.Cleanup(service.Close)
	models, err := discoverGeminiModels(context.Background(), "fixture-key", service.URL+"/v1beta")
	if err != nil || !reflect.DeepEqual(models, []assistantDiscoveredModel{{ID: "gemini-fixture", Name: "Gemini Fixture"}}) {
		t.Fatalf("models=%+v error=%v", models, err)
	}
}

func TestProbeCursorModelsUsesPrivateCLIAndReportsProviderOutcomes(t *testing.T) {
	h, owner := workbenchFixture(t)
	handlers := &usersHandlers{deps: h.deps}
	parentHome := t.TempDir()
	scratch := t.TempDir()
	t.Setenv("HOME", parentHome)
	t.Setenv("TMPDIR", scratch)
	t.Setenv("OPENAI_API_KEY", "unrelated-fixture-key")
	t.Setenv("CURSOR_API_KEY", "unrelated-cursor-key")
	binary := filepath.Join(t.TempDir(), "cursor-agent")
	t.Setenv("AGENTFLOW_CURSOR_BIN", binary)
	script := `#!/bin/sh
set -eu
[ "$#" -eq 1 ] && [ "$1" = models ]
[ "$PWD" = "$HOME" ] && [ ! -e "$HOME/.parent-home-marker" ]
[ "${OPENAI_API_KEY-unset}" = unset ]
case "$CURSOR_API_KEY" in
  fixture-access) printf '%s\n' 'gemini-4-neon-low - Gemini 4 Neon Low' 'gemini-4-neon-high - Gemini 4 Neon High' ;;
  fixture-denied) printf '%s\n' 'Unauthorized 401' >&2; exit 23 ;;
  fixture-empty) printf '%s\n' 'Available models' ;;
  fixture-failed) printf '%s\n' 'could not contact fixture endpoint' >&2; exit 24 ;;
  *) exit 25 ;;
esac
`
	if err := os.WriteFile(binary, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(parentHome, ".parent-home-marker"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name     string
		key      string
		modelID  string
		errorHas string
	}{
		{name: "official catalog folds model variants", key: "fixture-access", modelID: "gemini-4-neon"},
		{name: "invalid key", key: "fixture-denied", errorHas: (assistantCredentialError{engine: runtime.AgentCLICursor}).Error()},
		{name: "no models", key: "fixture-empty", errorHas: "Cursor CLI 没有返回可用模型"},
		{name: "process failure", key: "fixture-failed", errorHas: "cursor-agent models"},
		{name: "missing key", errorHas: "API Key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body, err := json.Marshal(map[string]string{"engine": runtime.AgentCLICursor, "apiKey": tc.key})
			if err != nil {
				t.Fatal(err)
			}
			c, response := workbenchContext(owner, http.MethodPost, "/", bytes.NewBuffer(body))
			c.Params = gin.Params{{Key: "id", Value: strconv.FormatInt(owner.ID, 10)}}
			handlers.probeCLIModels(c)
			var result cliModelProbeResult
			if err := json.Unmarshal(response.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if response.Code != http.StatusOK || response.Header().Get("Cache-Control") != "private, no-store" {
				t.Fatalf("probe returned HTTP %d with headers %v", response.Code, response.Header())
			}
			if tc.modelID != "" {
				if result.Source != "official" || result.Error != "" || len(result.Models) != 1 || result.Models[0].ID != tc.modelID {
					t.Fatalf("unexpected Cursor catalog: %+v", result)
				}
			} else if len(result.Models) != 0 || !strings.Contains(result.Error, tc.errorHas) {
				t.Fatalf("unexpected Cursor response: %+v, want error containing %q", result, tc.errorHas)
			}
			homes, err := filepath.Glob(filepath.Join(scratch, "agentflow-cursor-models-*"))
			if err != nil || len(homes) != 0 {
				t.Fatalf("probe homes left behind: %v (%v)", homes, err)
			}
		})
	}

	canceled, stop := context.WithCancel(t.Context())
	stop()
	_, err := cursorAgentModels(canceled, "fixture-access")
	if err == nil || !strings.Contains(err.Error(), "响应超时") {
		t.Fatalf("canceled CLI result: %v", err)
	}
}

func TestDiscoverGeminiModelsReportsEndpointErrors(t *testing.T) {
	ctx := t.Context()
	for _, tc := range []struct {
		name     string
		status   int
		body     string
		errorHas string
	}{
		{name: "authentication failure", status: http.StatusUnauthorized, errorHas: "HTTP 401"},
		{name: "malformed response", status: http.StatusOK, body: "<html>", errorHas: "invalid character"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(server.Close)
			result, err := discoverGeminiModelsWithClient(ctx, nil, "fixture-key", server.URL)
			if len(result) != 0 || err == nil || !strings.Contains(err.Error(), tc.errorHas) {
				t.Fatalf("received %v (%v), want error containing %q", result, err, tc.errorHas)
			}
		})
	}
	canceled, stop := context.WithCancel(ctx)
	stop()
	_, err := discoverGeminiModels(canceled, "fixture-key", "https://models.invalid")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled discovery: %v", err)
	}
}

func TestAntigravityCatalogFollowsCredentialSource(t *testing.T) {
	ctx := context.Background()
	user := domain.User{AgentCLICredentials: map[string]domain.AgentCLICredential{
		"agy": {APIKey: "fixture-key", Protocol: domain.AgentCLIProtocolGemini},
	}}
	builtin, _ := assistantEngineModels(ctx, user, nil)
	for id, efforts := range map[string][]string{
		"gemini-4-neon-high":     {"low", "medium", "high", "xhigh"},
		"gemini-4-carbon-medium": {"low", "medium", "high"},
		"gemini-4-argon-medium":  {"low", "medium", "high"},
		"gemini-4-hydrogen-high": {"low", "medium", "high", "xhigh"},
	} {
		var found []string
		for _, model := range builtin {
			if model.ID == "agy:"+id {
				found = model.Efforts
				break
			}
		}
		if !reflect.DeepEqual(found, efforts) {
			t.Errorf("built-in %s efforts = %v, want %v", id, found, efforts)
		}
	}

	service := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/v1beta/models" && r.Header.Get("x-goog-api-key") == "fixture-key":
			_, _ = io.WriteString(w, `{"models":[{"name":"models/gemini-gateway","displayName":"Gateway Gemini","supportedGenerationMethods":["generateContent"]}]}`)
		case (r.URL.Path == "/models" || r.URL.Path == "/v1/models") && r.Header.Get("Authorization") == "Bearer fixture-key":
			_, _ = io.WriteString(w, `{"data":[]}`)
		default:
			t.Errorf("unexpected Gemini catalog request: %s", r.URL.Path)
		}
	}))
	t.Cleanup(service.Close)
	cred := user.AgentCLICredentials["agy"]
	cred.BaseURL = service.URL
	user.AgentCLICredentials["agy"] = cred
	custom, _ := assistantEngineModels(ctx, user, nil)
	if len(custom) != 1 || custom[0].ID != "agy:gemini-gateway" {
		t.Fatalf("custom endpoint models = %+v", custom)
	}
	cred.Protocol = domain.AgentCLIProtocolChat
	user.AgentCLICredentials["agy"] = cred
	if fallback, _ := assistantEngineModels(ctx, user, nil); len(fallback) != 0 {
		t.Fatalf("an unavailable gateway offered native models: %+v", fallback)
	}
}

func TestCursorModelFamiliesFoldGemini4(t *testing.T) {
	output := `
gemini-4-neon-low - Gemini 4 Neon Low
gemini-4-neon-medium - Gemini 4 Neon Medium
gemini-4-neon-high - Gemini 4 Neon High
gemini-4-neon-xhigh - Gemini 4 Neon Extra High
gemini-4-carbon-low - Gemini 4 Carbon Low
gemini-4-carbon-medium - Gemini 4 Carbon Medium
gemini-4-carbon-high - Gemini 4 Carbon High
gemini-4-hydrogen-low - Gemini 4 Hydrogen Low
gemini-4-hydrogen-medium - Gemini 4 Hydrogen Medium
gemini-4-hydrogen-high - Gemini 4 Hydrogen High
gemini-4-hydrogen-xhigh - Gemini 4 Hydrogen Extra High
gemini-4-argon-low - Gemini 4 Argon Low
gemini-4-argon-medium - Gemini 4 Argon Medium (default)
gemini-4-argon-high - Gemini 4 Argon High
`
	got := cursorModelFamilies(parseCursorModels(output))
	want := []domain.CLIModel{
		{ID: "gemini-4-neon", Name: "Gemini 4 Neon"},
		{ID: "gemini-4-carbon", Name: "Gemini 4 Carbon"},
		{ID: "gemini-4-hydrogen", Name: "Gemini 4 Hydrogen"},
		{ID: "gemini-4-argon", Name: "Gemini 4 Argon"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("families:\n got %v\nwant %v", got, want)
	}
}
