package httpapi

import (
	"bytes"
	"net/http"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

func TestRunnerMaintenanceRequiresOwnerAndDispatchesToBoundRunner(t *testing.T) {
	h, owner := workbenchFixture(t)
	row := domain.Runner{ID: "maintenance-runner", OwnerUserID: owner.ID, RunnerVersion: domain.RunnerVersionCLISettings,
		Status: domain.RunnerStatusOnline, Runtimes: []domain.RunnerRuntime{
			{Provider: "codex", Capabilities: []string{domain.RuntimeCapabilityManagedUpdate}},
			{Provider: "claude-code"},
			{Provider: "cursor", Capabilities: []string{domain.RuntimeCapabilityNativeUpdate}},
		}}
	if err := h.repo.PutRunner(row); err != nil {
		t.Fatal(err)
	}
	hub := quietRunnerHub()
	conn := testRunnerConn(row.ID)
	registerTestConn(hub, conn)
	t.Cleanup(conn.close)
	handlers := &runnersHandlers{deps: h.deps, runnerControls: hub}

	peer := domain.User{ID: owner.ID + 100, LoginName: "maintenance-peer"}
	c, w := workbenchContext(peer, http.MethodPost, "/", bytes.NewBuffer(nil))
	c.Params = gin.Params{{Key: "id", Value: row.ID}}
	handlers.runnerMaintenance(c)
	if w.Code != http.StatusForbidden {
		t.Fatalf("non-owner update returned %d", w.Code)
	}
	c, w = workbenchContext(owner, http.MethodPost, "/?provider=claude-code", bytes.NewBuffer(nil))
	c.Params = gin.Params{{Key: "id", Value: row.ID}}
	handlers.runnerMaintenance(c)
	if w.Code != http.StatusConflict {
		t.Fatalf("unmanaged CLI update returned %d", w.Code)
	}

	for _, tc := range []struct {
		method, query, provider string
		statusOnly              bool
		want                    int
	}{
		{http.MethodGet, "", "", false, 200},
		{http.MethodPost, "", "", false, 202},
		{http.MethodPost, "?provider=codex", "codex", false, 202},
		{http.MethodPost, "?provider=cursor", "cursor", false, 202},
		{http.MethodGet, "?provider=codex&status=1", "codex", true, 200},
	} {
		c, w := workbenchContext(owner, tc.method, "/"+tc.query, bytes.NewBuffer(nil))
		c.Params = gin.Params{{Key: "id", Value: row.ID}}
		done := make(chan struct{})
		go func() { handlers.runnerMaintenance(c); close(done) }()
		request := answerOnce(t, hub, conn, domain.RunnerWorkspaceResponse{Status: 200, Payload: []byte(`{"status":"updating"}`)})
		<-done
		want := domain.RunnerMaintenanceRequest{Provider: tc.provider, Apply: tc.method == http.MethodPost, StatusOnly: tc.statusOnly}
		if request.Operation != domain.RunnerWorkspaceOperationMaintenance || request.Maintenance == nil || *request.Maintenance != want ||
			w.Code != tc.want || !strings.Contains(w.Body.String(), "updating") {
			t.Fatalf("%s %s: request=%+v status=%d %s", tc.method, tc.query, request.Maintenance, w.Code, w.Body)
		}
	}
}

func TestFixedRunnerMaintenanceUsesSelectedRegistrationAndCurrentSocket(t *testing.T) {
	h, owner := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	runner := domain.Runner{ID: "fixed-maintenance-runner", OwnerUserID: owner.ID,
		Status: domain.RunnerStatusOnline, RunnerVersion: domain.RunnerVersionCLISettings, SessionTokenHash: strings.Repeat("b", 64),
		Runtimes: []domain.RunnerRuntime{{Provider: "codex", Capabilities: []string{domain.RuntimeCapabilityManagedUpdate}},
			{Provider: "claude-code"}}}
	if err := selected.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	other := domain.User{ID: owner.ID + 1, LoginName: "other-maintenance-owner"}
	primary := runner
	primary.OwnerUserID = other.ID
	if err := h.repo.PutRunner(primary); err != nil {
		t.Fatal(err)
	}
	hub := quietRunnerHub()
	stale := testRunnerConn(runner.ID)
	stale.ownerUserID, stale.sessionHash = owner.ID, strings.Repeat("a", 64)
	registerTestConn(hub, stale)
	t.Cleanup(stale.close)
	handlers := &runnersHandlers{deps: &deps{repo: h.repo, runnerStore: selected.RunnersRepo, fixedExecution: true}, runnerControls: hub}
	for _, try := range []struct {
		user domain.User
		path string
		want int
	}{
		{other, "/?provider=codex", http.StatusForbidden},
		{owner, "/?provider=claude-code&status=1", http.StatusConflict},
		{owner, "/?provider=codex", http.StatusServiceUnavailable},
	} {
		c, w := workbenchContext(try.user, http.MethodPost, try.path, bytes.NewBuffer(nil))
		c.Params = gin.Params{{Key: "id", Value: runner.ID}}
		handlers.runnerMaintenance(c)
		if w.Code != try.want || len(stale.send) != 0 {
			t.Fatalf("%s returned %d, want %d with no send", try.path, w.Code, try.want)
		}
	}
	active := testRunnerConn(runner.ID)
	active.ownerUserID, active.sessionHash = owner.ID, runner.SessionTokenHash
	registerTestConn(hub, active)
	t.Cleanup(active.close)
	c, w := workbenchContext(owner, http.MethodPost, "/?provider=codex", bytes.NewBuffer(nil))
	c.Params = gin.Params{{Key: "id", Value: runner.ID}}
	done := make(chan struct{})
	go func() { handlers.runnerMaintenance(c); close(done) }()
	request := answerOnce(t, hub, active, domain.RunnerWorkspaceResponse{Status: 200, Payload: []byte(`{"status":"updating"}`)})
	<-done
	if request.Operation != domain.RunnerWorkspaceOperationMaintenance || request.Maintenance == nil ||
		!request.Maintenance.Apply || request.Maintenance.Provider != "codex" || w.Code != http.StatusAccepted ||
		w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("selected Runner update did not return its original acceptance: %+v HTTP %d", request.Maintenance, w.Code)
	}
}
