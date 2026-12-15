// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/notification"
	"agentflow/internal/repo"
	"agentflow/internal/runeval"
	"agentflow/internal/runtime"
)

type runEvalWorkflowRace struct {
	*repo.CatalogRepo
	beforeSave func() error
}

func (s *runEvalWorkflowRace) SaveWorkflowForEvaluation(next, previous domain.WorkflowDefinition) (domain.WorkflowDefinition, error) {
	if s.beforeSave != nil {
		change := s.beforeSave
		s.beforeSave = nil
		if err := change(); err != nil {
			return domain.WorkflowDefinition{}, err
		}
	}
	return s.CatalogRepo.SaveWorkflowForEvaluation(next, previous)
}

type runEvalAgentFailure struct{ *repo.CatalogRepo }

func (s runEvalAgentFailure) ReadAgentForEvaluation(string) (domain.AgentDefinition, bool, error) {
	return domain.AgentDefinition{}, false, errors.New("selected evaluation role storage unavailable")
}

func TestRunEvalSelectedStorageRoutes(t *testing.T) {
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_SESSION_SECRET", "run-eval-selected-storage-fixture")
	t.Setenv("AGENTFLOW_SCHEDULER_ENABLED", "false")

	open := func() *repo.Store {
		t.Helper()
		store, err := repo.OpenTest()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.Close() })
		return store
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	primary, selected := open(), open()
	const projectID, workflowID = "eval-selected-project", "eval-selected-workflow"
	const runID, issueID = "eval-selected-run", "eval-selected-issue"
	const agentID, foreignID = "eval-selected-role", "eval-private-role"
	const root = "/api/runs/" + runID

	var owner, viewer, outsider domain.User
	for _, store := range []*repo.Store{primary, selected} {
		for i, target := range []*domain.User{&owner, &viewer, &outsider} {
			login := []string{"eval-selected-owner", "eval-selected-viewer", "eval-selected-outsider"}[i]
			must(store.PutUser(domain.User{StaffID: 7401 + i, LoginName: login}))
			user, found := store.UserByLoginName(login)
			if !found || (target.ID != 0 && user.ID != target.ID) {
				t.Fatalf("could not seed matching account %s", login)
			}
			*target = user
		}
		role, key, name, threshold, attempts := domain.ProjectRoleMember, "ck_primary_fixture", "primary", 93, 9
		status := "running"
		if store == selected {
			role, key, name, threshold, attempts = domain.ProjectRoleViewer, "ck_selected_fixture", "selected", 77, 1
			status = "succeeded"
		}
		_, err := store.UpdateUserCredentials(owner.ID, repo.UserCredentialUpdate{CodeBuddyAPIKey: key})
		must(err)
		project := domain.Project{ID: projectID, Key: "EV", Name: name, OwnerID: owner.ID,
			Members: []domain.ProjectMember{{UserID: viewer.ID, Role: role}},
			RunEval: domain.RunEvalPolicy{Threshold: threshold}}
		if store == primary {
			// The same accounts could write the primary project. The selected ACL is authoritative.
			project.Members = append(project.Members, domain.ProjectMember{UserID: outsider.ID, Role: domain.ProjectRoleMember})
		}
		must(store.PutProject(project))
		must(store.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Number: 1, Title: name}))
		must(store.PutAgent(domain.AgentDefinition{ID: agentID, Name: name, Prompt: name + " role prompt", Shared: true, Version: 4}))
		must(store.PutAgent(domain.AgentDefinition{ID: foreignID, ProjectID: "eval-other-project", Name: "private", Prompt: "foreign private prompt", Version: 5}))
		wf := domain.WorkflowDefinition{ID: workflowID, ProjectID: projectID, Name: name, Status: "draft", Version: 1, SandboxProfileID: "test-native",
			Nodes: []domain.WorkflowNode{{ID: "fix", Name: "Fix", Type: "agent", AgentID: agentID, MaxAttempts: attempts},
				{ID: "legacy", Name: "Legacy", Type: "agent", AgentID: foreignID, MaxAttempts: 1}}}
		must(store.PutWorkflow(wf))
		must(store.PutRun(domain.Run{ID: runID, Status: status, Input: name + " run input", WorkflowID: workflowID,
			ExecutionContext: domain.TelemetryContext{IssueID: issueID, ResponsibleUserID: owner.ID},
			WorkflowSnapshot: wf,
			Nodes:            map[string]*domain.NodeRun{"fix": {Status: "succeeded", Attempt: attempts}},
			Telemetry:        []domain.TelemetryEvent{{Sequence: 1, NodeID: "fix", Category: "lifecycle", Name: "node.start", Phase: "start"}}}))
	}
	historicalID := domain.SOPDetectionEvalID(runID)
	must(selected.PutRunEval(domain.RunEvalRecord{ID: historicalID, RunID: runID, Status: domain.RunEvalSucceeded, CreatedAt: time.Now().UTC().Add(-time.Hour)}))
	must(selected.PutRunEval(domain.RunEvalRecord{ID: "eval-other-run", RunID: "other", Status: domain.RunEvalSucceeded}))

	const modelResult = `{"summary":"Selected evaluation","dimensions":{"control":80,"latency":80,"tools":80,"tokens":80,"recovery":80,"delivery":80},"recommendations":[{"id":"workflow-change","title":"Increase attempts","target":"workflow","targetId":"eval-selected-workflow","action":"update_node","nodeId":"fix","set":{"maxAttempts":3}},{"id":"role-change","title":"Append prompt","target":"agent","targetId":"eval-selected-role","action":"append_instructions","nodeId":"fix","text":"selected recommendation"}, {"id":"private-change","title":"Private role","target":"agent","targetId":"eval-private-role","action":"append_instructions","nodeId":"legacy","text":"must never be stored"}]}`
	frame, err := json.Marshal(map[string]string{"type": "result", "result": modelResult})
	must(err)
	bin := filepath.Join(t.TempDir(), "codebuddy")
	script := "#!/bin/sh\nif [ \"$CODEBUDDY_API_KEY\" != ck_selected_fixture ]; then\n" +
		"  echo 'unexpected evaluation account' >&2\n  exit 1\nfi\ncat <<'FRAME'\n" + string(frame) + "\nFRAME\n"
	must(os.WriteFile(bin, []byte(script), 0o700))
	t.Setenv("AGENTFLOW_CODEBUDDY_BIN", bin)

	workflows := &runEvalWorkflowRace{CatalogRepo: selected.CatalogRepo}
	stores := ExecutionHTTPStorage{Runs: selected.RunsRepo, Projects: selected.ProjectsRepo, Accounts: selected.UsersRepo,
		Issues: selected.IssuesRepo, Workflows: workflows, Assets: selected.CatalogRepo}
	newRouter := func(stores ExecutionHTTPStorage) http.Handler {
		t.Helper()
		execution := engine.New(primary, runtime.NewManager(t.TempDir()))
		router, bg := NewWithNotificationsAndBackground(t.Context(), primary, execution, nil, "", "", notification.New(primary), BackgroundOptions{ExecutionStorage: stores})
		t.Cleanup(bg.Stop)
		return router
	}
	router := newRouter(stores)
	peer := newRouter(stores)
	requestJSONAuthed[map[string]string](t, router, outsider, http.MethodGet, root+"/eval", nil, http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodPost, root+"/eval", map[string]string{}, http.StatusForbidden)
	historical := requestJSONAuthed[domain.RunEvalRecord](t, router, viewer, http.MethodGet, root+"/eval", nil, http.StatusOK)
	if historical.ID != historicalID {
		t.Fatalf("historical evaluation ID = %q, want %q", historical.ID, historicalID)
	}

	started := requestJSONAuthed[domain.RunEvalRecord](t, router, owner, http.MethodPost, root+"/eval", map[string]string{"model": "default"}, http.StatusAccepted)
	if started.Policy.Threshold != 77 || started.CreatedBy != owner.ID {
		t.Fatalf("evaluation selected wrong project or owner: %+v", started)
	}
	completed := waitForSelectedRunEval(t, peer, viewer, root+"/eval", started.ID)
	if completed.Status != domain.RunEvalSucceeded || completed.Score != 80 || !completed.Result.Passed {
		t.Fatalf("evaluation status=%q score=%d error=%q", completed.Status, completed.Score, completed.Error)
	}
	facts := completed.Facts
	if facts.Input != "selected run input" || facts.ProjectID != projectID || facts.TelemetryCount != 1 ||
		len(facts.EditableCatalog.Agents) != 1 || facts.EditableCatalog.Agents[0].Prompt != "selected role prompt" {
		t.Fatalf("evaluation facts were not selected and project-scoped: %+v", facts)
	}

	history := requestJSONAuthed[[]domain.RunEvalRecord](t, peer, viewer, http.MethodGet, root+"/evals", nil, http.StatusOK)
	if len(history) != 2 || history[0].ID != started.ID || history[1].ID != historicalID {
		t.Fatalf("selected evaluation history = %+v", history)
	}
	stream := httptest.NewRecorder()
	peer.ServeHTTP(stream, authedRequest(t, httptest.NewRequest(http.MethodGet, root+"/eval/stream", nil), viewer))
	if stream.Code != http.StatusOK || !strings.Contains(stream.Body.String(), "event: done\n") || !strings.Contains(stream.Body.String(), started.ID) {
		t.Fatalf("durable evaluation stream: %d %s", stream.Code, stream.Body)
	}

	apply := func(eval string, ids ...string) map[string]any {
		return map[string]any{"evalId": eval, "recommendationIds": ids}
	}
	requestJSONAuthed[map[string]string](t, router, owner, http.MethodPost, root+"/eval/apply", apply("eval-other-run", "workflow-change"), http.StatusNotFound)
	requestJSONAuthed[map[string]string](t, router, viewer, http.MethodPost, root+"/eval/apply", apply(started.ID, "workflow-change"), http.StatusForbidden)
	requestJSONAuthed[map[string]string](t, router, outsider, http.MethodPost, root+"/eval/apply", apply(started.ID, "role-change"), http.StatusForbidden)

	workflows.beforeSave = func() error {
		wf, _ := selected.Workflow(workflowID)
		wf.Name = "selected concurrent edit"
		return selected.PutWorkflow(wf)
	}
	conflict := requestJSONAuthed[domain.RunEvalRecord](t, router, owner, http.MethodPost, root+"/eval/apply", apply(started.ID, "workflow-change"), http.StatusOK)
	if rec := conflict.Result.Recommendations[0]; rec.Status != domain.RunEvalRecPending || !strings.Contains(rec.ApplyError, "workflow revision conflict") {
		t.Fatalf("workflow conflict receipt = %+v", rec)
	}
	wf, _ := selected.Workflow(workflowID)
	if wf.Name != "selected concurrent edit" || wf.Nodes[0].MaxAttempts != 1 {
		t.Fatalf("review overwrote a concurrent edit: %+v", wf)
	}

	body := apply(started.ID, "workflow-change", "role-change", "private-change")
	result := requestJSONAuthed[domain.RunEvalRecord](t, router, owner, http.MethodPost, root+"/eval/apply", body, http.StatusOK)
	recs := result.Result.Recommendations
	copyID := runeval.CloneID(agentID, projectID)
	if len(recs) != 3 || recs[0].Status != domain.RunEvalRecApplied || recs[0].AppliedTargetID != workflowID ||
		recs[1].Status != domain.RunEvalRecApplied || recs[1].AppliedTargetID != copyID ||
		recs[2].Status != domain.RunEvalRecPending || recs[2].ApplyError == "" {
		t.Fatalf("selected apply receipts = %+v", recs)
	}
	wf, _ = selected.Workflow(workflowID)
	copied, exists := selected.Agent(copyID)
	original, _ := selected.Agent(agentID)
	private, _ := selected.Agent(foreignID)
	if !exists || copied.ProjectID != projectID || copied.Shared || !strings.Contains(copied.Prompt, "selected recommendation") ||
		wf.Name != "selected concurrent edit" || wf.Nodes[0].MaxAttempts != 3 || wf.Nodes[0].AgentID != copyID ||
		original.Prompt != "selected role prompt" || private.Prompt != "foreign private prompt" {
		t.Fatalf("selected edits escaped their scope: workflow=%+v copied=%+v", wf, copied)
	}
	requestJSONAuthed[domain.RunEvalRecord](t, router, owner, http.MethodPost, root+"/eval/apply", apply(started.ID, "workflow-change", "role-change"), http.StatusOK)
	replayedWf, _ := selected.Workflow(workflowID)
	replayedAgent, _ := selected.Agent(copyID)
	if replayedWf.Revision != wf.Revision || replayedAgent.Version != copied.Version {
		t.Fatalf("applied receipts failed to fence replay: workflow %d→%d, role %d→%d", wf.Revision, replayedWf.Revision, copied.Version, replayedAgent.Version)
	}

	stores.Assets = runEvalAgentFailure{selected.CatalogRepo}
	unavailable := newRouter(stores)
	second := requestJSONAuthed[domain.RunEvalRecord](t, unavailable, owner, http.MethodPost, root+"/eval", map[string]string{}, http.StatusAccepted)
	failed := waitForSelectedRunEval(t, peer, viewer, root+"/eval", second.ID)
	if failed.Status != domain.RunEvalFailed || !strings.Contains(failed.Error, "selected evaluation role storage unavailable") || failed.Facts.RunID != "" {
		t.Fatalf("failed role lookup did not stop evaluation: status=%q error=%q facts=%+v", failed.Status, failed.Error, failed.Facts)
	}
	primaryWf, _ := primary.Workflow(workflowID)
	primaryAgent, _ := primary.Agent(agentID)
	if primaryWf.Name != "primary" || primaryWf.Nodes[0].MaxAttempts != 9 || primaryAgent.Prompt != "primary role prompt" ||
		len(primary.ListRunEvals(runID)) != 0 {
		t.Fatalf("evaluations wrote to the primary store: workflow=%+v role=%+v", primaryWf, primaryAgent)
	}
	if _, found := primary.Agent(copyID); found {
		t.Fatal("the primary store contains the selected role copy")
	}
}

func waitForSelectedRunEval(t *testing.T, router http.Handler, user domain.User, path, id string) domain.RunEvalRecord {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		record := requestJSONAuthed[domain.RunEvalRecord](t, router, user, http.MethodGet, path, nil, http.StatusOK)
		if record.ID == id && record.Status != domain.RunEvalRunning {
			return record
		}
		if time.Now().After(deadline) {
			t.Fatalf("evaluation %q did not finish: latest=%+v", id, record)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
