// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/credcrypt"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedExecutionGateRejection(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-gate-rejection-fixture-session")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")

	keys, err := credcrypt.Parse("gate-rejection:" + base64.StdEncoding.EncodeToString(make([]byte, 32)))
	if err != nil {
		t.Fatal(err)
	}
	openAPI := func(db *mongo.Database) (http.Handler, *executionmongo.ExecutionStores, *executionmongo.FixedTargetLifecycle) {
		t.Helper()
		stores, _, err := executionmongo.OpenExecutionStores(ctx, db, keys)
		if err != nil {
			t.Fatal(err)
		}
		lifecycle, err := executionmongo.NewFixedTargetLifecycle(stores.Runs, executionmongo.FixedTargetSettings{})
		if err != nil {
			t.Fatal(err)
		}
		api, err := engine.NewFixedRunnerRuntime(runtime.NewManager(t.TempDir()), stores.Workflows, stores.Assets,
			engine.ExecutionConfiguration{Projects: stores.Projects, Accounts: stores.Accounts, Issues: stores.Issues,
				ProjectCredentials: stores.ProjectCredentials, Repositories: stores.Repositories, Runners: stores.Runners},
			engine.ExecutionRuntimeStores{Lifecycle: lifecycle, Instances: stores.Instances, Workspaces: stores.Runs,
				Artifacts: stores.Runs, Timeline: stores.Runs})
		if err != nil {
			t.Fatal(err)
		}
		api.ConfigureExecution("gate-fixture-api", "gate-fixture-host", time.Minute, false)
		router, background, err := NewFixedExecutionServer(ctx, api, ExecutionHTTPStorage{
			Runs: stores.Runs, Projects: stores.Projects, Accounts: stores.Accounts, Tokens: stores.Tokens, Workflows: stores.Workflows,
			Issues: stores.Issues, Repositories: stores.Repositories, ProjectCredentials: stores.ProjectCredentials,
			Assets: stores.Assets, Sandboxes: stores.Assets, Workspaces: stores.Runs,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(background.Stop)
		return router, stores, lifecycle
	}
	first, stores, lifecycle := openAPI(db)
	peer, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := peer.Disconnect(ctx); err != nil {
			t.Error(err)
		}
	})
	second, peerStores, peerLifecycle := openAPI(peer.Database(db.Name()))

	identity := func(login string) (domain.User, map[string]string) {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || user.ID <= 0 {
			t.Fatalf("seed %q: %v", login, err)
		}
		raw := "fixture-mongo-gate-" + login
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
		if err := stores.Tokens.PutAPIToken(domain.APIToken{ID: login, UserID: user.ID, TokenHash: digest}); err != nil {
			t.Fatal(err)
		}
		return user, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, _ := identity("rework-owner")
	operator, operatorAuth := identity("rework-operator")
	viewer, viewerAuth := identity("rework-viewer")
	const project, runnerID, worker, workspace = "rework-project", "rework-runner", "rework-worker", "original-checkout"
	err = stores.Projects.PutProject(domain.Project{ID: project, OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: operator.ID, Role: domain.ProjectRoleMember}, {UserID: viewer.ID, Role: domain.ProjectRoleViewer},
	}})
	if err != nil {
		t.Fatal(err)
	}
	err = stores.Runners.RegisterRunner(domain.Runner{ID: runnerID, OwnerUserID: owner.ID, Status: domain.RunnerStatusOnline,
		SessionTokenHash: fmt.Sprintf("%x", sha256.Sum256([]byte("synthetic-fixture-runner-session")))}, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := stores.Runners.SetRunnerSharedProjects(runnerID, owner.ID, []string{project}); err != nil {
		t.Fatal(err)
	}

	const gateID, buildID, sideID = "review", "build", "unrelated"
	seed := func(id, gateType string) (domain.Run, runstore.Dispatch) {
		t.Helper()
		now := time.Now().UTC()
		draft := domain.Run{ID: id, Status: "running", WorkflowID: "rework-loop", CreatedAt: now,
			OwnerInstanceID: worker, LeaseUntil: now.Add(time.Minute), Generation: 1,
			ExecutionContext: domain.TelemetryContext{ProjectID: project, ResponsibleUserID: owner.ID,
				ExecutionMode: domain.ExecutionModeRunner, ExecutionPinned: true, ExecutionRunnerID: runnerID},
			WorkflowSnapshot: domain.WorkflowDefinition{ID: "rework-loop",
				Nodes: []domain.WorkflowNode{{ID: buildID, Type: "script"}, {ID: gateID, Type: gateType, RejectTo: buildID, MaxReworks: 2}, {ID: sideID, Type: "script"}},
				Edges: []domain.WorkflowEdge{{Source: buildID, Target: gateID, When: "success"}}},
			Nodes: map[string]*domain.NodeRun{
				buildID: {NodeID: buildID, Status: "succeeded", Attempt: 1, Output: "old build"},
				gateID:  {NodeID: gateID, Status: "running", Attempt: 2, ReworkCount: 1, Provider: "fixture-provider", Model: "review-model"},
				sideID:  {NodeID: sideID, Status: "succeeded", Attempt: 1, Output: "keep this output"},
			},
			Events: []domain.RunEvent{{ID: id + "-start", RunID: id, Type: "run.started", Timestamp: now}},
		}
		dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: "key-" + id, Fingerprint: "fixture-" + id}
		created, fresh, err := lifecycle.CreateDispatchedRunContext(ctx, draft, dispatch)
		if err != nil || !fresh || created.AdmissionState != "held" {
			t.Fatalf("seed admission for %s: %+v %t %v", id, created, fresh, err)
		}
		if bound, err := stores.Runs.BindRunWorkspace(id, worker, 1, runnerID, workspace); err != nil || !bound {
			t.Fatalf("seed bound workspace for %s: %t %v", id, bound, err)
		}
		created, ok := stores.Runs.RunState(id)
		if !ok {
			t.Fatalf("reload created run %s", id)
		}
		created.Status = "waiting"
		created.Nodes[gateID].Status = "waiting_approval"
		created.Nodes[gateID].FinishedAt = now
		if err := stores.Runs.PutRun(created); err != nil {
			t.Fatal(err)
		}
		if err := stores.Runs.ReleaseRunLease(id, worker, created.Generation); err != nil {
			t.Fatal(err)
		}
		waiting, ok := stores.Runs.RunState(id)
		if !ok {
			t.Fatalf("reload waiting run %s", id)
		}
		return waiting, dispatch
	}
	call := func(handler http.Handler, method, path string, body any, auth map[string]string, status int) []byte {
		t.Helper()
		rec := requestWithHeaders(t, handler, method, path, body, auth)
		if rec.Code != status {
			t.Fatalf("%s %s: %d want %d: %s", method, path, rec.Code, status, rec.Body.String())
		}
		return rec.Body.Bytes()
	}
	req := domain.RejectRequest{NodeID: gateID, TargetID: buildID, Reason: "fix the original checkout",
		Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 2, ReworkCount: 1}}
	original, dispatch := seed("gate-rework", "approval")
	path := "/api/runs/" + original.ID
	var control struct{ AllowedActions []string }
	if err := json.Unmarshal(call(first, http.MethodGet, path+"/control", nil, operatorAuth, http.StatusOK), &control); err != nil ||
		!slices.Contains(control.AllowedActions, "runs_reject") {
		t.Fatalf("MongoDB did not advertise an eligible gate: %+v %v", control, err)
	}
	call(first, http.MethodPost, path+"/reject", req, viewerAuth, http.StatusForbidden)
	viewerDecision := runstore.GateRejection{NodeID: gateID, TargetID: buildID, ActorID: viewer.ID, Expected: *req.Expected}
	_, denied := apperr.As(peerLifecycle.PutGateRejectionAtRevision(original, original.Revision, viewerDecision))
	if !denied {
		t.Fatal("the MongoDB decision transaction did not independently deny the viewer")
	}
	missing := req
	missing.Expected = nil
	call(first, http.MethodPost, path+"/reject", missing, operatorAuth, http.StatusBadRequest)
	stale := req
	stale.Expected = &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1, ReworkCount: 1}
	call(second, http.MethodPost, path+"/reject", stale, operatorAuth, http.StatusConflict)
	wrong := req
	wrong.TargetID = sideID
	call(second, http.MethodPost, path+"/reject", wrong, operatorAuth, http.StatusBadRequest)
	nonGate, _ := seed("not-a-gate", "script")
	call(first, http.MethodPost, "/api/runs/"+nonGate.ID+"/reject", req, operatorAuth, http.StatusBadRequest)

	race := func(runID, left, right string, leftBody, rightBody any) {
		t.Helper()
		start := make(chan struct{})
		results := make(chan int, 2)
		send := func(api http.Handler, suffix string, body any) {
			<-start
			results <- requestWithHeaders(t, api, http.MethodPost, "/api/runs/"+runID+suffix, body, operatorAuth).Code
		}
		go send(first, left, leftBody)
		go send(second, right, rightBody)
		close(start)
		status := []int{<-results, <-results}
		slices.Sort(status)
		if !slices.Equal(status, []int{http.StatusOK, http.StatusConflict}) {
			t.Fatalf("independent APIs must commit exactly one decision: %v", status)
		}
	}
	race(original.ID, "/reject", "/reject", req, req)
	call(second, http.MethodPost, path+"/reject", req, operatorAuth, http.StatusConflict)
	stored, ok := peerStores.Runs.RunState(original.ID)
	if !ok || stored.ID != original.ID || stored.Revision != original.Revision+1 || stored.Generation != original.Generation ||
		stored.OwnerInstanceID != "" || stored.WorkspaceHost != original.WorkspaceHost || stored.WorkspaceRoot != original.WorkspaceRoot ||
		stored.ExecutionContext.ExecutionRunnerID != runnerID || stored.AdmissionState != "held" || stored.Status != "running" ||
		stored.Nodes[buildID].Status != "pending" || stored.Nodes[buildID].ReworkCount != 1 || stored.Nodes[buildID].Output != "" ||
		stored.Nodes[gateID].Status != "pending" || stored.Nodes[gateID].Attempt != 2 ||
		stored.Nodes[sideID].Status != "succeeded" || stored.Nodes[sideID].Output != "keep this output" {
		t.Fatalf("rework did not reset the exact frozen graph under the original admission and workspace: %+v", stored)
	}
	staleDecision := runstore.GateRejection{NodeID: gateID, TargetID: buildID, ActorID: operator.ID, Expected: *req.Expected}
	if err := peerLifecycle.PutGateRejectionAtRevision(stored, stored.Revision, staleDecision); !errors.Is(err, runstore.ErrRunDecisionStale) {
		t.Fatalf("current revision incorrectly authorized an old gate in the transaction: %v", err)
	}
	count := 0
	for _, event := range stored.Events {
		if event.Type == "gate.rejected" && event.NodeID == gateID {
			count++
		}
	}
	if count != 1 || len(stored.Artifacts) != 1 {
		t.Fatalf("expected a single durable decision event and artifact: events=%d artifacts=%d", count, len(stored.Artifacts))
	}
	decision, ok := peerStores.Runs.Artifact(stored.ID, stored.Artifacts[0].ID)
	if !ok || decision.Attempt != 2 || decision.NodeID != gateID || decision.Name != "decision" ||
		!strings.Contains(decision.Content, operator.LoginName) || !strings.Contains(decision.Content, fmt.Sprintf("user %d", operator.ID)) ||
		!strings.Contains(decision.Content, "review-model") || !strings.Contains(decision.Content, req.Reason) {
		t.Fatalf("rejection did not retain the author, attempt and original model: %+v", decision)
	}
	replayed, err := peerStores.Runs.RunForDispatch(project, dispatch.DispatchKey, dispatch.Fingerprint)
	if err != nil || replayed.ID != original.ID {
		t.Fatalf("rework changed the original dispatch receipt: %q %v", replayed.ID, err)
	}

	contested, _ := seed("gate-review-race", "approval")
	race(contested.ID, "/reject", "/approve", req, domain.HumanDecision{NodeID: gateID, Expected: req.Expected})
}
