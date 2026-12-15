// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runnerstore"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/gin-gonic/gin"
)

func TestMongoRunnerTeamHTTPShareAndSelection(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	projects, err := executionmongo.OpenProjectsRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := executionmongo.OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	identities, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(identities.Close)
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	createUser := func(label string) (int64, map[string]string) {
		t.Helper()
		login := "fixture-mongo-runner-team-" + label
		if err := identities.PutUser(domain.User{LoginName: login}); err != nil {
			t.Fatal(err)
		}
		u, ok := identities.UserByLoginName(login)
		if !ok {
			t.Fatal("missing fixture account")
		}
		raw := "fixture-team-api-token-" + label
		digest := sha256.Sum256([]byte(raw))
		if err := identities.PutAPIToken(domain.APIToken{ID: login, UserID: u.ID, TokenHash: hex.EncodeToString(digest[:])}); err != nil {
			t.Fatal(err)
		}
		return u.ID, map[string]string{"Authorization": "Bearer " + raw}
	}
	owner, ownerToken := createUser("owner")
	member, memberToken := createUser("member")
	viewer, viewerToken := createUser("viewer")
	const projectID = "mongo-runner-http-shared-project"
	const runnerID = "mongo-http-team-runner"
	const session = runnerSessionTokenPrefix + "fixture-mongo-team-runner-session"
	if err := projects.PutProject(domain.Project{
		ID: projectID, Name: "Team project fixture", OwnerID: owner,
		Members: []domain.ProjectMember{{UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer}},
	}); err != nil {
		t.Fatal(err)
	}
	sessionHash := sha256.Sum256([]byte(session))
	if err := runners.RegisterRunner(domain.Runner{
		ID: runnerID, Name: "Team runner", Status: domain.RunnerStatusOnline, OwnerUserID: owner,
		RunnerVersion: domain.RunnerVersionDefaultSelection, SessionTokenHash: hex.EncodeToString(sessionHash[:]),
		Labels: []string{"owner-only-label"}, Runtimes: []domain.RunnerRuntime{{
			Provider: "codex", Status: domain.RuntimeStatusOnline, BinaryPath: "/fixture/owner/private/codex", AuthMode: domain.RuntimeAuthLocal,
		}},
	}, false); err != nil {
		t.Fatal(err)
	}
	// User credentials and platform load/status use the local SQL fixture.
	// The Runner registry, grants, preferences, and project roles use MongoDB.
	d := &deps{repo: identities, runnerStore: runners, runnerTeamStore: runners}
	h := &runnersHandlers{deps: d}
	router := gin.New()
	router.Use((&tokenHandlers{deps: d}).userAccessAuth())
	router.GET("/api/runners", h.runners)
	router.GET("/api/runners/default", h.runnerDefault)
	router.PUT("/api/runners/default", h.runnerDefaultSet)
	router.PUT("/api/runners/:id/shared-projects", h.runnerSharedProjectsSet)
	router.POST("/runners/deregister", h.runnerDeregister)
	check := func(method, path string, body any, token map[string]string, status int) []byte {
		t.Helper()
		response := requestWithHeaders(t, router, method, path, body, token)
		if response.Code != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, path, response.Code, status, response.Body.String())
		}
		return response.Body.Bytes()
	}
	const share = "/api/runners/" + runnerID + "/shared-projects"
	const personal = "/api/runners/default"
	const scoped = personal + "?projectId=" + projectID
	const list = "/api/runners?projectId=" + projectID
	selection := map[string]string{"runnerId": runnerID}
	grant := map[string][]string{"projectIds": {" " + projectID, projectID}}
	check(http.MethodPut, share, grant, nil, http.StatusUnauthorized)
	check(http.MethodPut, share, grant, memberToken, http.StatusForbidden)
	check(http.MethodPut, share, grant, ownerToken, http.StatusOK)
	var visible []runnerstore.RunnerProjectView
	if err := json.Unmarshal(check(http.MethodGet, list, nil, memberToken, http.StatusOK), &visible); err != nil || len(visible) != 1 ||
		visible[0].ID != runnerID || !visible[0].CanUseInProject || len(visible[0].SharedProjectIDs) != 0 || len(visible[0].Labels) != 0 ||
		len(visible[0].Runtimes) != 1 || visible[0].Runtimes[0].BinaryPath != "" || visible[0].Runtimes[0].AuthMode != domain.RuntimeAuthPersonal {
		t.Fatal("shared Runner view failed to redact the machine owner's details")
	}
	if data := check(http.MethodGet, list, nil, viewerToken, http.StatusOK); string(data) != "[]" {
		t.Fatal("viewer unexpectedly received the shared execution machine")
	}
	check(http.MethodPut, personal, selection, memberToken, http.StatusForbidden)
	check(http.MethodPut, scoped, selection, viewerToken, http.StatusForbidden)
	check(http.MethodPut, personal, selection, ownerToken, http.StatusOK)
	check(http.MethodPut, scoped, selection, memberToken, http.StatusOK)
	assertDefault := func(path, id, projectMode string, token map[string]string) {
		t.Helper()
		var result struct {
			RunnerID string `json:"runnerId"`
			Mode     string `json:"projectRunnerMode"`
		}
		if err := json.Unmarshal(check(http.MethodGet, path, nil, token, http.StatusOK), &result); err != nil ||
			result.RunnerID != id || result.Mode != projectMode {
			t.Fatalf("GET %s returned Runner %q mode %q, want %q/%q: %v", path, result.RunnerID, result.Mode, id, projectMode, err)
		}
	}
	assertDefault(scoped, runnerID, "", memberToken)
	check(http.MethodPut, scoped, map[string]string{"mode": domain.RunnerSelectionModeAuto}, ownerToken, http.StatusOK)
	assertDefault(scoped, "", domain.RunnerSelectionModeAuto, ownerToken)
	assertDefault(personal, runnerID, "", ownerToken)
	check(http.MethodPut, scoped, map[string]string{}, ownerToken, http.StatusOK)
	assertDefault(scoped, runnerID, "", ownerToken)
	check(http.MethodPut, share, map[string][]string{"projectIds": {}}, ownerToken, http.StatusOK)
	assertDefault(scoped, "", "", memberToken)
	assertDefault(personal, runnerID, "", ownerToken)
	check(http.MethodPut, scoped, selection, memberToken, http.StatusForbidden)
	if err := runners.MarkRunnerOffline(runnerID, time.Now()); err != nil {
		t.Fatal(err)
	}
	check(http.MethodPut, personal, selection, ownerToken, http.StatusConflict)
	check(http.MethodPost, "/runners/deregister", nil, map[string]string{"Authorization": "Bearer " + session}, http.StatusOK)
	assertDefault(personal, "", "", ownerToken)
	check(http.MethodPut, personal, selection, ownerToken, http.StatusNotFound)
}
