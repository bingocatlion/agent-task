package httpapi

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
	"github.com/gin-gonic/gin"
)

func TestWorkbenchDecisionRejectsStaleAttempt(t *testing.T) {
	st, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	testWorkbenchDecisionRejectsStaleAttempt(t, st)
}

func TestPostgresWorkbenchDecisionRejectsStaleAttempt(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_APPROVAL_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_APPROVAL_DSN to a fresh PostgreSQL execution fixture")
	}
	st, err := repo.OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	testWorkbenchDecisionRejectsStaleAttempt(t, st)
}

func testWorkbenchDecisionRejectsStaleAttempt(t *testing.T, st *repo.Store) {
	t.Helper()
	if err := st.PutRun(domain.Run{ID: "decision", Status: "waiting", Nodes: map[string]*domain.NodeRun{"test": {NodeID: "test", Status: "waiting_approval", Attempt: 2, ReworkCount: 1}}}); err != nil {
		t.Fatal(err)
	}
	newAPI := func() *gin.Engine {
		h := &runsHandlers{deps: &deps{repo: st, engine: engine.New(st, runtime.NewManager(t.TempDir()))}}
		g := gin.New()
		g.POST("/api/runs/:id/approve", h.run)
		return g
	}
	firstAPI, secondAPI := newAPI(), newAPI()
	first := auth.User{ID: 42, LoginName: "first-reviewer"}
	second := auth.User{ID: 43, LoginName: "second-reviewer"}
	request := func(g *gin.Engine, attempt string, user *auth.User) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/api/runs/decision/approve", strings.NewReader(`{"nodeId":"test","expected":{"status":"waiting_approval","attempt":`+attempt+`,"reworkCount":1}}`))
		req.Header.Set("Content-Type", "application/json")
		req = req.WithContext(context.WithValue(req.Context(), requestUserContextKey{}, user))
		g.ServeHTTP(rec, req)
		return rec
	}
	if rec := request(firstAPI, "1", &first); rec.Code != http.StatusConflict {
		t.Fatalf("stale decision = %d %s", rec.Code, rec.Body.String())
	}
	r, _ := st.RunState("decision")
	if r.Nodes["test"].Status != "waiting_approval" || r.Nodes["test"].Approval != nil {
		t.Fatal("stale action changed state")
	}
	start := make(chan struct{})
	type decision struct {
		user     *auth.User
		response *httptest.ResponseRecorder
	}
	responses := make(chan decision, 2)
	approve := func(api *gin.Engine, user *auth.User) {
		<-start
		responses <- decision{user, request(api, "2", user)}
	}
	go approve(firstAPI, &first)
	go approve(secondAPI, &second)
	close(start)
	var winner *auth.User
	var accepted, rejected int
	for range 2 {
		result := <-responses
		switch result.response.Code {
		case http.StatusOK:
			accepted++
			winner = result.user
		case http.StatusConflict:
			rejected++
		default:
			t.Fatalf("concurrent decision = %d %s", result.response.Code, result.response.Body.String())
		}
	}
	if accepted != 1 || rejected != 1 {
		t.Fatalf("concurrent decisions: %d accepted, %d rejected", accepted, rejected)
	}
	view, ok := st.RunView("decision")
	want := domain.NodeApproval{UserID: winner.ID, Login: winner.LoginName, Attempt: 2, ReworkCount: 1}
	if !ok || view.Nodes["test"] == nil || view.Nodes["test"].Approval == nil || *view.Nodes["test"].Approval != want {
		t.Fatalf("wrong approval provenance in run view: %+v", view.Nodes["test"])
	}
	view.Nodes["test"].Attempt++
	if publicRun(view, false).Nodes["test"].Approval != nil {
		t.Fatal("previous approval leaked onto another attempt")
	}
}

func TestWorkbenchApprovalAndPauseCannotReplacePendingCancellation(t *testing.T) {
	st, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	const id = "cancel-requested"
	run := domain.Run{ID: id, Status: "waiting", Nodes: map[string]*domain.NodeRun{
		"gate": {NodeID: "gate", Status: "waiting_approval", Attempt: 1},
	}}
	if err := st.PutRun(run); err != nil {
		t.Fatal(err)
	}
	requested, err := st.RequestRunCancel(id)
	if err != nil {
		t.Fatal(err)
	}
	e := engine.New(st, runtime.NewManager(t.TempDir()))
	e.ConfigureExecution("decision-api", "decision-host", 0, false)
	h := &runsHandlers{deps: &deps{repo: st, engine: e}}
	g := gin.New()
	g.POST("/api/runs/:id/approve", h.run)
	g.POST("/api/runs/:id/pause", h.run)
	for _, action := range []string{"approve", "pause"} {
		rec := requestWithHeaders(t, g, http.MethodPost, "/api/runs/"+id+"/"+action,
			map[string]any{"nodeId": "gate"}, nil)
		if rec.Code != http.StatusConflict {
			t.Fatalf("%s with pending cancellation returned %d: %s", action, rec.Code, rec.Body.String())
		}
	}
	current, ok := st.RunState(id)
	if !ok || !current.CancelRequested || current.PauseRequested || current.Revision != requested.Revision ||
		current.Nodes["gate"].Approval != nil || len(current.Artifacts) != 0 {
		t.Fatalf("conflicting requests wrote run state: %+v", current)
	}
}
