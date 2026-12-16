package httpapi

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestRunnerCLITestUsesOwnerLoginAndCleansUp(t *testing.T) {
	h, owner := workbenchFixture(t)
	runner := domain.Runner{ID: "test-laptop", OwnerUserID: owner.ID, Status: domain.RunnerStatusOnline,
		RunnerVersion: domain.RunnerVersionCLISettings, Runtimes: []domain.RunnerRuntime{{Provider: "claude-code", AuthMode: "local"}}}
	if err := h.repo.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	h.runnerControls = quietRunnerHub()
	conn := testRunnerConn(runner.ID)
	registerTestConn(h.runnerControls, conn)
	t.Cleanup(conn.close)
	runners := &runnersHandlers{deps: h.deps, assistant: h}
	body := `{"runnerId":"test-laptop","provider":"claude-code"}`

	foreign := domain.User{ID: owner.ID + 1, LoginName: "other"}
	c, rec := workbenchContext(foreign, http.MethodPost, "/api/runners/runtimes/test", bytes.NewBufferString(body))
	runners.runnerRuntimeTest(c)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("other user could test the runner: %d %s", rec.Code, rec.Body)
	}
	c, rec = workbenchContext(owner, http.MethodPost, "/api/runners/runtimes/test", bytes.NewBufferString(body))
	done := make(chan struct{})
	go func() {
		defer close(done)
		runners.runnerRuntimeTest(c)
	}()
	var started bool
	var discarded bool
	for !discarded {
		select {
		case msg := <-conn.send:
			var req runtime.ConversationProcessRequest
			if msg.WorkspaceRequest == nil || json.Unmarshal(msg.WorkspaceRequest.Conversation, &req) != nil ||
				!req.Transient || msg.WorkspaceRequest.RunID != "" {
				t.Fatalf("probe requested an ordinary workspace: %+v", msg)
			}
			result := runtime.ConversationProcessResult{ID: req.ID}
			switch req.Operation {
			case "start":
				if req.Command == nil || !req.Command.RunnerLogin || req.Command.Credentials.ClaudeCode.APIKey != "" {
					t.Fatal("probe failed to select runner login without a personal key")
				}
				if !strings.Contains(strings.Join(req.Command.Argv, " "), "Respond with OK.") {
					t.Fatal("probe did not launch a model request")
				}
				started = true
			case "poll":
				result.Events = []domain.TelemetryEvent{{Name: "process.stdout", Message: `{"type":"result","result":"OK"}`}}
				result.Sequence, result.Done = 1, true
			case "stop":
				result.Done = true
			case "discard":
				discarded = true
			case "prepare", "resetAssets", "sync":
			default:
				t.Fatalf("unexpected runner operation %q", req.Operation)
			}
			raw, _ := json.Marshal(result)
			h.runnerControls.resolveWorkspace(conn, msg.RequestID, domain.RunnerWorkspaceResponse{Status: 200, Payload: raw})
		case <-done:
			t.Fatalf("test ended before runner cleanup: %d %s", rec.Code, rec.Body)
		case <-time.After(5 * time.Second):
			t.Fatal("probe stopped making progress")
		}
	}
	<-done
	if !started || rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok":true`) {
		t.Fatalf("probe failed: %d %s", rec.Code, rec.Body)
	}
}

func TestRunnerRuntimePreferenceUsesSelectedOwnerAndCommitsBothFields(t *testing.T) {
	assistant, owner := workbenchFixture(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	h := &runnersHandlers{deps: &deps{repo: assistant.repo, runnerStore: selected.RunnersRepo}}
	initial := domain.RunnerRuntime{Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal}
	runner := domain.Runner{ID: "same-runner-id", OwnerUserID: owner.ID, Status: domain.RunnerStatusOnline,
		Runtimes: []domain.RunnerRuntime{initial}}
	if err := selected.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	other := domain.User{ID: owner.ID + 1, LoginName: "other"}
	runner.OwnerUserID = other.ID
	if err := assistant.repo.PutRunner(runner); err != nil {
		t.Fatal(err)
	}
	request := func(actor domain.User, body string) int {
		c, rec := workbenchContext(actor, http.MethodPut, "/api/runners/runtimes", bytes.NewBufferString(body))
		h.runnerRuntimeStatus(c)
		if rec.Code == http.StatusOK {
			var updated domain.Runner
			if err := json.Unmarshal(rec.Body.Bytes(), &updated); err != nil {
				t.Fatal(err)
			}
			if len(updated.Runtimes) != 1 || updated.Runtimes[0].Status != domain.RuntimeStatusDisabled ||
				updated.Runtimes[0].AuthMode != domain.RuntimeAuthPersonal {
				t.Fatalf("expected committed preferences in response, got %+v", updated.Runtimes)
			}
		}
		return rec.Code
	}
	good := `{"runnerId":"same-runner-id","provider":"codex","status":"disabled","authMode":"personal"}`
	bad := `{"runnerId":"same-runner-id","provider":"codex","status":"disabled","authMode":"invalid"}`
	if code := request(other, good); code != http.StatusForbidden {
		t.Fatalf("primary owner got HTTP %d", code)
	}
	if code := request(owner, bad); code != http.StatusBadRequest {
		t.Fatalf("invalid combined update got HTTP %d", code)
	}
	unchanged, found := selected.Runner(runner.ID)
	if !found || unchanged.Runtimes[0].Status != initial.Status || unchanged.Runtimes[0].AuthMode != initial.AuthMode {
		t.Fatalf("failed update changed selected record: %+v", unchanged)
	}
	if code := request(owner, good); code != http.StatusOK {
		t.Fatalf("selected owner got HTTP %d", code)
	}
	now := time.Now().UTC()
	reported := initial
	reported.Version = "1.2.3"
	if err := selected.RunnerHeartbeat(runner.ID, []domain.RunnerRuntime{reported}, "", false, now, now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	current, found := selected.Runner(runner.ID)
	if !found || current.Runtimes[0].Status != domain.RuntimeStatusDisabled ||
		current.Runtimes[0].AuthMode != domain.RuntimeAuthPersonal || current.Runtimes[0].Version != reported.Version {
		t.Fatalf("heartbeat lost the selected preferences or inventory: %+v", current)
	}
	primary, found := assistant.repo.Runner(runner.ID)
	if !found || primary.OwnerUserID != other.ID || primary.Runtimes[0].Status != initial.Status ||
		primary.Runtimes[0].AuthMode != initial.AuthMode {
		t.Fatalf("request changed the primary registration: %+v", primary)
	}
}
