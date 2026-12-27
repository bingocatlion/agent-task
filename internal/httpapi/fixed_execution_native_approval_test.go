// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gin-gonic/gin"
)

type nativeApprovalAccessFixture struct {
	runstore.AccessReader
	mismatchAt int
	reads      int
}

func (f *nativeApprovalAccessFixture) RunAccess(id string) (runstore.Access, bool, error) {
	f.reads++
	access, found, err := f.AccessReader.RunAccess(id)
	if f.reads == f.mismatchAt && found && err == nil {
		access.ID = "different-run"
	}
	return access, found, err
}

type nativeApprovalCommandFixture struct {
	NativeFixedRunCommands
	approve func(string, string, domain.HumanDecision, domain.User) error
}

func (f nativeApprovalCommandFixture) Approve(_ context.Context, runID, projectID string, request domain.HumanDecision, actor domain.User) error {
	return f.approve(runID, projectID, request, actor)
}

func TestFixedNativeApprovalUsesExactRunAndReportsWorkerConflicts(t *testing.T) {
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	store, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const runID, projectID = "run-awaiting-approval", "project-gate"
	owner := domain.User{ID: 21, LoginName: "gate-owner"}
	viewer := domain.User{ID: 22, LoginName: "gate-viewer"}
	if err := store.PutProject(domain.Project{ID: projectID, Name: "Gate project", OwnerID: owner.ID,
		Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRun(domain.Run{ID: runID, Status: "running", ExecutionContext: domain.TelemetryContext{ProjectID: projectID}}); err != nil {
		t.Fatal(err)
	}

	tests := []struct {
		name       string
		mismatchAt int
		actor      domain.User
		workerErr  error
		wantStatus int
		wantCode   string
		wantRetry  string
		wantCalls  int
	}{
		{name: "different run at middleware", mismatchAt: 1, actor: owner, wantStatus: http.StatusNotFound},
		{name: "different run on decision read", mismatchAt: 2, actor: owner, wantStatus: http.StatusNotFound},
		{name: "viewer cannot decide", actor: viewer, wantStatus: http.StatusForbidden},
		{name: "current attempt accepted", actor: owner, wantStatus: http.StatusOK, wantCalls: 1},
		{name: "stale attempt", actor: owner, workerErr: runstore.ErrRunDecisionStale,
			wantStatus: http.StatusConflict, wantCode: "run_decision_stale", wantCalls: 1},
		{name: "checkpoint saving", actor: owner, workerErr: scylladb.ErrNativeWorkspaceCheckpointInUse,
			wantStatus: http.StatusConflict, wantCode: domain.WorkspaceErrorBusy, wantRetry: "1", wantCalls: 1},
		{name: "invalid decision", actor: owner, workerErr: scylladb.ErrFixedNativeApprovalInvalid,
			wantStatus: http.StatusBadRequest, wantCode: "run_decision_invalid", wantCalls: 1},
		{name: "permission changed before commit", actor: owner, workerErr: scylladb.ErrFixedNativeApprovalScope,
			wantStatus: http.StatusForbidden, wantCode: "run_decision_denied", wantCalls: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := deps{repo: store, fixedExecution: true, runAccess: &nativeApprovalAccessFixture{
				AccessReader: store.RunsRepo, mismatchAt: tt.mismatchAt,
			}}
			calls := 0
			commands := nativeApprovalCommandFixture{approve: func(id, project string, decision domain.HumanDecision, actor domain.User) error {
				calls++
				if id != runID || project != projectID || actor.ID != owner.ID || decision.NodeID != "review" ||
					decision.Expected == nil || decision.Expected.Attempt != 2 {
					t.Fatalf("unexpected native approval input: %q, %q, %#v, actor %d", id, project, decision, actor.ID)
				}
				return tt.workerErr
			}}
			h := runsHandlers{deps: &d, native: commands}
			router := gin.New()
			router.POST("/api/runs/:id/approve", d.runWriteGuard(), h.run)
			ctx := context.WithValue(context.Background(), requestUserContextKey{}, domainUserToAuth(tt.actor))
			request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/runs/"+runID+"/approve",
				strings.NewReader(`{"nodeId":"review","expected":{"status":"waiting_approval","attempt":2}}`))
			request.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			router.ServeHTTP(response, request)
			if response.Code != tt.wantStatus || calls != tt.wantCalls || response.Header().Get("Retry-After") != tt.wantRetry {
				t.Fatalf("got status %d, Worker calls %d, Retry-After %q, body %s",
					response.Code, calls, response.Header().Get("Retry-After"), response.Body.String())
			}
			if tt.wantCode != "" && !strings.Contains(response.Body.String(), fmt.Sprintf(`"code":%q`, tt.wantCode)) {
				t.Fatalf("expected error code %q, got %s", tt.wantCode, response.Body.String())
			}
		})
	}
}
