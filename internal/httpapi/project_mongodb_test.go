// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/engine"
	"agentflow/internal/runstore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func TestMongoProjectRunHTTPAuthorizationTracksRoster(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := executionmongo.OpenRunsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	issues, err := executionmongo.OpenIssuesRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	identities, err := executionmongo.OpenAccountsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	tokens, err := executionmongo.OpenTokensRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	createUser := func(kind string) (int64, map[string]string) {
		t.Helper()
		login := "mongo-project-fixture-" + kind
		u, err := identities.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		if u.ID <= 0 {
			t.Fatal("fixture account is missing")
		}
		raw := "fixture-api-token-" + kind
		digest := sha256.Sum256([]byte(raw))
		if err := tokens.PutAPIToken(domain.APIToken{ID: login, UserID: u.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return u.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, ownerToken := createUser("owner")
	member, memberToken := createUser("member")
	viewer, viewerToken := createUser("viewer")
	outsider, outsiderToken := createUser("outsider")

	const projectID = "mongo-http-project"
	const runID = "mongo-http-project-run"
	const runnerID = "mongo-http-project-runner"
	const issueID = "mongo-http-issue"
	const legacyRun = "mongo-http-legacy-run"
	const danglingRun = "mongo-http-dangling-run"
	const personalRun = "mongo-http-personal-run"
	if err := projects.PutProject(domain.Project{
		ID: projectID, Name: "Fixture project", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	fixtureSession := sha256.Sum256([]byte("fixture-http-project-runner-session"))
	if err := runners.RegisterRunner(domain.Runner{
		ID: runnerID, Status: domain.RunnerStatusOnline, SessionTokenHash: hex.EncodeToString(fixtureSession[:]),
	}, false); err != nil {
		t.Fatal(err)
	}
	_, created, err := runs.CreateDispatchedRun(ctx, domain.Run{
		ID: runID, WorkflowID: "fixture", Status: "running", CreatedAt: time.Now().UTC(),
		ExecutionContext: domain.TelemetryContext{
			ProjectID: projectID, ResponsibleUserID: owner,
			ExecutionRunnerID: runnerID, ExecutionMode: "runner", ExecutionPinned: true,
		},
	}, runstore.Dispatch{ProjectID: projectID, DispatchKey: runID, Fingerprint: "project-http-access"},
		executionmongo.FixedTargetSettings{PlatformRunnerIDs: []string{runnerID}})
	if err != nil || !created {
		t.Fatalf("create secure fixture run: created=%v error=%v", created, err)
	}
	if err := issues.PutIssue(domain.Issue{ID: issueID, ProjectID: projectID, Title: "Fixture requirement"}); err != nil {
		t.Fatal(err)
	}
	// Seed historical run shapes that the fixed-target dispatch route cannot
	// create. The guard reads scopes through the production MongoDB adapter.
	legacyScope := func(id, kind, issue string, responsible int64) bson.D {
		return bson.D{{Key: "_id", Value: id}, {Key: "project_id", Value: ""}, {Key: "access", Value: bson.D{
			{Key: "kind", Value: kind}, {Key: "issue_id", Value: issue}, {Key: "responsible_user_id", Value: responsible}, {Key: "version", Value: 1},
		}}}
	}
	if _, err := db.Collection("execution_run_snapshots").InsertMany(ctx, []bson.D{
		legacyScope(legacyRun, "", issueID, owner), legacyScope(danglingRun, "", "missing-issue", owner),
		legacyScope(personalRun, domain.RunKindWorkspace, issueID, member),
	}); err != nil {
		t.Fatal(err)
	}
	d := &deps{accountStore: identities, tokenStore: tokens, projectAccess: projects, runAccess: runs, engine: &engine.Engine{}}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth(), d.runWriteGuard())
	allowed := func(c *gin.Context) { c.Status(http.StatusNoContent) }
	router.GET("/api/runs/:id", allowed)
	router.POST("/api/runs/:id/approve", allowed)
	router.POST("/api/runs/:id/cancel", allowed)
	runHandlers := &runsHandlers{deps: d, dispatches: runs}
	router.GET("/api/runs/by-dispatch-key/:key", runHandlers.runByDispatchKey)
	router.POST("/api/runs/dispatch/:key/seal", runHandlers.runByDispatchKey)
	projectHandlers := &projectsHandlers{deps: d, store: projects}
	router.POST("/api/projects/:id/join-requests", projectHandlers.createJoinRequest)
	router.POST("/api/project-join-requests/:id/approve", projectHandlers.approveJoinRequest)
	const path = "/api/runs/" + runID
	check := func(method, route string, credentials map[string]string, status int) {
		t.Helper()
		if rec := requestWithHeaders(t, router, method, route, nil, credentials); rec.Code != status {
			t.Fatalf("%s %s returned %d, want %d", method, route, rec.Code, status)
		}
	}
	check(http.MethodGet, path, nil, http.StatusUnauthorized)
	const reconcile = "/api/runs/by-dispatch-key/" + runID + "?projectId=" + projectID
	const seal = "/api/runs/dispatch/" + runID + "/seal?projectId=" + projectID
	check(http.MethodGet, reconcile, memberToken, http.StatusOK)
	check(http.MethodPost, seal, memberToken, http.StatusOK)
	for _, token := range []map[string]string{ownerToken, memberToken} {
		check(http.MethodGet, path, token, http.StatusNoContent)
		check(http.MethodPost, path+"/approve", token, http.StatusNoContent)
	}
	check(http.MethodGet, path, viewerToken, http.StatusNoContent)
	check(http.MethodPost, path+"/approve", viewerToken, http.StatusForbidden)
	check(http.MethodGet, path, outsiderToken, http.StatusForbidden)
	check(http.MethodPost, path+"/approve", outsiderToken, http.StatusForbidden)
	legacyPath := "/api/runs/" + legacyRun
	danglingPath := "/api/runs/" + danglingRun
	personalPath := "/api/runs/" + personalRun
	check(http.MethodGet, legacyPath, outsiderToken, http.StatusForbidden)
	check(http.MethodGet, legacyPath, viewerToken, http.StatusNoContent)
	check(http.MethodPost, legacyPath+"/approve", viewerToken, http.StatusForbidden)
	check(http.MethodGet, danglingPath, outsiderToken, http.StatusForbidden)
	check(http.MethodPost, danglingPath+"/approve", outsiderToken, http.StatusForbidden)
	check(http.MethodPost, danglingPath+"/cancel", outsiderToken, http.StatusForbidden)
	check(http.MethodPost, danglingPath+"/approve", ownerToken, http.StatusNoContent)
	check(http.MethodPost, danglingPath+"/cancel", ownerToken, http.StatusNoContent)
	check(http.MethodGet, personalPath, ownerToken, http.StatusForbidden)
	check(http.MethodPost, personalPath+"/approve", ownerToken, http.StatusForbidden)
	check(http.MethodGet, personalPath, memberToken, http.StatusNoContent)
	createdRequest := requestWithHeaders(t, router, http.MethodPost, "/api/projects/"+projectID+"/join-requests", map[string]string{
		"role": domain.ProjectRoleViewer, "reason": "fixture access request",
	}, outsiderToken)
	var join domain.ProjectJoinRequest
	if err := json.Unmarshal(createdRequest.Body.Bytes(), &join); createdRequest.Code != http.StatusOK || err != nil ||
		join.ID <= 0 || join.ProjectID != projectID || join.UserID != outsider || join.Status != domain.JoinRequestPending {
		t.Fatalf("HTTP join request returned status=%d, decode error=%v", createdRequest.Code, err)
	}
	joinApproval := fmt.Sprintf("/api/project-join-requests/%d/approve", join.ID)
	check(http.MethodPost, joinApproval, viewerToken, http.StatusForbidden)
	check(http.MethodGet, path, outsiderToken, http.StatusForbidden)
	approved := requestWithHeaders(t, router, http.MethodPost, joinApproval, map[string]string{"role": domain.ProjectRoleViewer}, ownerToken)
	var receipt domain.ProjectJoinRequest
	if err := json.Unmarshal(approved.Body.Bytes(), &receipt); approved.Code != http.StatusOK || err != nil ||
		receipt.ID != join.ID || receipt.Status != domain.JoinRequestApproved || receipt.Role != domain.ProjectRoleViewer || receipt.ReviewerID != owner {
		t.Fatalf("HTTP join approval returned status=%d, decode error=%v", approved.Code, err)
	}
	check(http.MethodGet, path, outsiderToken, http.StatusNoContent)
	check(http.MethodPost, path+"/approve", outsiderToken, http.StatusForbidden)
	check(http.MethodGet, legacyPath, outsiderToken, http.StatusNoContent)
	check(http.MethodPost, legacyPath+"/approve", outsiderToken, http.StatusForbidden)

	project, ok := projects.Project(projectID)
	if !ok {
		t.Fatal("project missing before roster update")
	}
	project.Members = []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleViewer}, {UserID: viewer, Role: domain.ProjectRoleMember}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	check(http.MethodGet, reconcile, memberToken, http.StatusOK)
	check(http.MethodPost, seal, memberToken, http.StatusForbidden)
	project, ok = projects.Project(projectID)
	if !ok {
		t.Fatal("project missing before removal")
	}
	project.Members = []domain.ProjectMember{{UserID: viewer, Role: domain.ProjectRoleMember}}
	if err := projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	check(http.MethodGet, reconcile, memberToken, http.StatusForbidden)
	check(http.MethodGet, path, memberToken, http.StatusForbidden)
	check(http.MethodPost, path+"/approve", memberToken, http.StatusForbidden)
	check(http.MethodPost, path+"/approve", viewerToken, http.StatusNoContent)
	check(http.MethodGet, path, outsiderToken, http.StatusForbidden)
	check(http.MethodGet, legacyPath, outsiderToken, http.StatusForbidden)
	const movedProjectID = "mongo-http-moved-issue-project"
	if err := projects.PutProject(domain.Project{ID: movedProjectID, Name: "Moved issue project", OwnerID: outsider}); err != nil {
		t.Fatal(err)
	}
	if _, err := issues.PatchIssue(issueID, func(issue *domain.Issue) error {
		issue.ProjectID = movedProjectID
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	check(http.MethodPost, legacyPath+"/approve", outsiderToken, http.StatusNoContent)
	check(http.MethodGet, legacyPath, ownerToken, http.StatusForbidden)
	check(http.MethodGet, path, outsiderToken, http.StatusForbidden)
	archivedAt := time.Now().UTC()
	if err := projects.SetProjectArchived(projectID, &archivedAt, owner); err != nil {
		t.Fatal(err)
	}
	check(http.MethodGet, path, outsiderToken, http.StatusForbidden)
}
