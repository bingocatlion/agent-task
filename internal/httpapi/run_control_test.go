package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"

	"github.com/gin-gonic/gin"
)

func TestRunControlWaitsForRunnerTaskToStop(t *testing.T) {
	a, owner, _, _, _ := sharedWorkbenchFixture(t)
	h := &runsHandlers{deps: a.deps, runnerTasks: a.repo.RunnersRepo}
	run, _ := a.repo.RunState("shared-run")
	run.Status = "waiting"
	if err := a.repo.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if _, err := a.repo.RequestRunPause(run.ID); err != nil {
		t.Fatal(err)
	}
	for _, task := range []domain.RunnerTask{
		{ID: "paused-task", RunID: run.ID, RunnerID: "runner", Provider: "terminal", Status: domain.RunnerTaskQueued},
		{ID: "unrelated-task", RunID: "another-run", RunnerID: "runner", Provider: "terminal", Status: domain.RunnerTaskQueued},
	} {
		if err := a.repo.PutRunnerTask(task); err != nil {
			t.Fatal(err)
		}
	}

	assertControl := func(stopping bool) {
		t.Helper()
		c, response := workbenchContext(owner, http.MethodGet, "/api/runs/"+run.ID+"/control", &bytes.Buffer{})
		c.Params = gin.Params{{Key: "id", Value: run.ID}}
		h.runControl(c)
		var state struct {
			RunnerStopping bool     `json:"runnerStopping"`
			AllowedActions []string `json:"allowedActions"`
		}
		if response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &state) != nil {
			t.Fatalf("control returned %d %s", response.Code, response.Body.String())
		}
		if state.RunnerStopping != stopping || slices.Contains(state.AllowedActions, "runs_resume") == stopping {
			t.Fatalf("control during Runner stop %v: %+v", stopping, state)
		}
		if got := response.Header().Get("Cache-Control"); got != "private, no-store" {
			t.Fatalf("cache policy = %q", got)
		}
	}

	assertControl(true)
	if err := a.repo.CancelRunnerTask("paused-task", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	assertControl(false)
}
