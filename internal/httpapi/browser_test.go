package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"

	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func TestBrowserControlRequiresProjectMembership(t *testing.T) {
	a, owner, _, out, _ := sharedWorkbenchFixture(t)
	h := &browserHandlers{deps: a.deps}
	h.engine = engine.New(h.repo, runtime.NewManager(t.TempDir()))
	call := func(user domain.User, body string) (int, domain.BrowserState) {
		t.Helper()
		c, w := workbenchContext(user, "POST", "/", bytes.NewBufferString(body))
		c.Params = gin.Params{{Key: "id", Value: "shared-run"}}
		h.browser(c)
		var state domain.BrowserState
		_ = json.Unmarshal(w.Body.Bytes(), &state)
		return w.Code, state
	}
	if code, _ := call(out, `{"operation":"input","events":[{"type":"text","text":"x"}]}`); code != 403 {
		t.Fatalf("outsider input: %d", code)
	}
	if code, _ := call(out, `{"operation":"navigate","url":"example.com"}`); code != 403 {
		t.Fatalf("outsider navigate: %d", code)
	}
	code, state := call(out, `{"operation":"status"}`)
	if code != 200 || state.Available || !strings.Contains(state.Reason, "尚未启动") {
		t.Fatalf("read-only status: %d %+v", code, state)
	}
	start := domain.BrowserRequest{Operation: "status", Ensure: true}
	body, err := json.Marshal(start)
	if err != nil {
		t.Fatal(err)
	}
	if code, _ := call(out, string(body)); code != http.StatusForbidden {
		t.Fatalf("read-only account requested browser startup: %d", code)
	}
	if code, state := call(owner, `{"operation":"navigate","url":"example.com"}`); code != 200 || state.Available {
		t.Fatalf("owner without a browser: %d %+v", code, state)
	}
}

func TestBrowserControlKeepsConversationWorkspaceAlive(t *testing.T) {
	a, owner, _, _, _ := sharedWorkbenchFixture(t)
	h := &browserHandlers{deps: a.deps}
	h.engine = engine.New(h.repo, runtime.NewManager(t.TempDir()))
	call := func(body string) {
		t.Helper()
		c, _ := workbenchContext(owner, "POST", "/", bytes.NewBufferString(body))
		c.Params = gin.Params{{Key: "id", Value: "shared-run"}}
		h.browser(c)
	}
	call(`{"operation":"frame"}`)
	if _, ok := h.repo.WorkspaceCheckpoint("shared-run"); ok {
		t.Fatal("frame polling must not count as workspace use")
	}
	call(`{"operation":"navigate","url":"example.com"}`)
	first, ok := h.repo.WorkspaceCheckpoint("shared-run")
	if !ok || !first.FollowUp || first.LastUsedAt.IsZero() {
		t.Fatalf("control did not mark use: %+v %v", first, ok)
	}
	call(`{"operation":"navigate","url":"example.com"}`)
	if again, _ := h.repo.WorkspaceCheckpoint("shared-run"); !again.LastUsedAt.Equal(first.LastUsedAt) {
		t.Fatal("touches within the interval must be throttled")
	}
}

func TestBrowserUsesSelectedExecutionRunAndProject(t *testing.T) {
	primary, owner, selectedOwner, _, _ := sharedWorkbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer selected.Close()
	if err := selected.PutUser(selectedOwner); err != nil {
		t.Fatal(err)
	}
	if err := selected.PutProject(domain.Project{ID: "workbench", OwnerID: selectedOwner.ID}); err != nil {
		t.Fatal(err)
	}
	run, found := primary.repo.RunState("shared-run")
	if !found {
		t.Fatal("primary fixture did not create its browser Run")
	}
	run.ID = "selected-browser-run"
	run.ExecutionContext.ExecutionMode = domain.ExecutionModeRunner
	run.ExecutionContext.ExecutionRunnerID = "selected-browser-runner"
	if err := selected.PutRun(run); err != nil {
		t.Fatal(err)
	}
	stores := ExecutionHTTPStorage{Runs: selected.RunsRepo, Projects: selected.ProjectsRepo, Workspaces: selected.RunsRepo}
	stores.configure(primary.deps)
	h := &browserHandlers{deps: primary.deps}
	h.engine = engine.New(selected, runtime.NewManager(t.TempDir()))
	call := func(user domain.User, id, operation string) int {
		t.Helper()
		c, w := workbenchContext(user, http.MethodPost, "/", bytes.NewBufferString(operation))
		c.Params = gin.Params{{Key: "id", Value: id}}
		h.browser(c)
		return w.Code
	}
	if code := call(selectedOwner, run.ID, `{"operation":"status"}`); code != http.StatusOK {
		t.Fatalf("selected browser status: HTTP %d", code)
	}
	if code := call(owner, "shared-run", `{"operation":"status"}`); code != http.StatusNotFound {
		t.Fatalf("browser status for a Run outside the selected store: HTTP %d", code)
	}
	c, preview := workbenchContext(selectedOwner, http.MethodGet, "/devpreview/", bytes.NewBuffer(nil))
	if got, ok := h.devServerRun(c, run.ID); !ok || got.ID != run.ID {
		t.Fatalf("selected development preview: HTTP %d, run %q", preview.Code, got.ID)
	}
	c, preview = workbenchContext(owner, http.MethodGet, "/devpreview/", bytes.NewBuffer(nil))
	if _, ok := h.devServerRun(c, run.ID); ok || preview.Code != http.StatusForbidden {
		t.Fatalf("development preview with superseded project owner: HTTP %d", preview.Code)
	}
	if _, ok := selected.WorkspaceCheckpoint(run.ID); !ok {
		t.Fatal("development preview did not mark the selected workspace as used")
	}

	router := gin.New()
	router.GET("/runs/:id/browser/stream", func(c *gin.Context) {
		c.Request = c.Request.WithContext(context.WithValue(c.Request.Context(), requestUserContextKey{}, domainUserToAuth(selectedOwner)))
		h.stream(c)
	})
	server := httptest.NewServer(router)
	defer server.Close()
	dialer := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	url := "ws" + strings.TrimPrefix(server.URL, "http") + "/runs/" + run.ID + "/browser/stream"
	ws, _, err := dialer.Dial(url, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.Close()
	if err := ws.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var message browserStreamMessage
	if err := ws.ReadJSON(&message); err != nil || message.Type != "state" || message.State == nil || message.State.Reason != "执行端未连接" {
		t.Fatalf("selected browser WebSocket: %+v %v", message, err)
	}

	run.Status = "succeeded"
	if err := selected.PutRun(run); err != nil {
		t.Fatal(err)
	}
	stream := browserStream{h: h, runID: run.ID}
	if got := stream.currentRun(true); got.ID != run.ID || got.Status != "succeeded" {
		t.Fatalf("browser stream refreshed from unexpected Run: %q %q", got.ID, got.Status)
	}
}
