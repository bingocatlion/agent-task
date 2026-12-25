// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"
)

func TestMongoFixedExecutionInsights(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-mongo-insight-fixture-session")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	api, stores := openMongoAnalyticsAPI(t, ctx, db, true)
	peer, _ := openMongoAnalyticsAPI(t, ctx, db, true)
	without, _ := openMongoAnalyticsAPI(t, ctx, db, false)
	sourcesOnly, _ := openMongoAnalyticsAPIWithStorage(t, ctx, db, func(storage *ExecutionHTTPStorage, stores *executionmongo.ExecutionStores) {
		storage.InsightSources = stores.Insights
	})
	intakeOnly, _ := openMongoAnalyticsAPIWithStorage(t, ctx, db, func(storage *ExecutionHTTPStorage, stores *executionmongo.ExecutionStores) {
		storage.InsightIntake = stores.Insights
	})
	identity := func(login string) (domain.User, string) {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		token := "fixture-mongo-insight-" + login
		if err := stores.Tokens.PutAPIToken(domain.APIToken{ID: login, UserID: user.ID, TokenHash: insightTokenHash(token)}); err != nil {
			t.Fatal(err)
		}
		return user, token
	}
	owner, ownerToken := identity("owner")
	viewer, viewerToken := identity("viewer")
	maintainer, maintainerToken := identity("maintainer")
	admin, adminToken := identity("admin")
	_, outsiderToken := identity("outsider")
	if err := stores.Accounts.SetUserPlatformRole(admin.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	if err := stores.Projects.PutProject(domain.Project{ID: "p", Name: "Project", OwnerID: owner.ID, Members: []domain.ProjectMember{
		{UserID: viewer.ID, Role: domain.ProjectRoleViewer}, {UserID: maintainer.ID, Role: domain.ProjectRoleMaintainer},
	}}); err != nil {
		t.Fatal(err)
	}
	call := func(server http.Handler, token, method, path string, body any, want int) string {
		t.Helper()
		rec := requestWithHeaders(t, server, method, path, body, map[string]string{"Authorization": "Bearer " + token})
		if rec.Code != want {
			t.Fatalf("%s %s status %d want %d", method, path, rec.Code, want)
		}
		return rec.Body.String()
	}
	const sources = "/api/insights/v1/sources"
	input := map[string]any{"projectId": "p", "name": "CI", "userMappings": map[string]int64{"alice": viewer.ID}}
	call(without, ownerToken, "POST", sources, input, 501)
	call(api, viewerToken, "POST", sources, input, 403)
	call(api, outsiderToken, "GET", sources+"?projectId=p", nil, 403)
	call(api, maintainerToken, "GET", sources+"?projectId=p", nil, http.StatusOK)
	call(api, adminToken, "GET", sources+"?projectId=p", nil, http.StatusOK)
	var created struct {
		Source domain.InsightSource
		Token  string
	}
	if err := json.Unmarshal([]byte(call(api, ownerToken, "POST", sources, input, 201)), &created); err != nil || !strings.HasPrefix(created.Token, "afi_") {
		t.Fatalf("source creation %v", err)
	}
	list := call(sourcesOnly, ownerToken, "GET", sources+"?projectId=p", nil, 200)
	if !strings.Contains(list, created.Source.ID) || strings.Contains(list, created.Token) || strings.Contains(list, insightTokenHash(created.Token)) {
		t.Fatal("invalid source listing")
	}
	call(peer, created.Token, "GET", sources+"?projectId=p", nil, 401)
	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	v := domain.InsightExecution{ID: "record", ExternalExecutionID: "execution", Type: "workflow_execution", Workflow: domain.InsightWorkflow{ID: "wf", Name: "Workflow"}, ExternalUserID: "alice", StartedAt: at.Add(-time.Hour), FinishedAt: at, Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "provider", Model: "model", InputTokens: 15, CostStatus: "unknown"}}}
	call(api, ownerToken, "POST", insightIngestPath, v, 401)
	call(sourcesOnly, created.Token, "POST", insightIngestPath, v, http.StatusNotImplemented)
	call(intakeOnly, created.Token, "POST", insightIngestPath, v, 201)
	call(intakeOnly, created.Token, "GET", "/api/auth/tokens", nil, http.StatusUnauthorized)
	call(intakeOnly, ownerToken, "GET", sources+"?projectId=p", nil, http.StatusNotImplemented)
	call(intakeOnly, ownerToken, "POST", sources, input, http.StatusNotImplemented)
	if !strings.Contains(call(peer, created.Token, "POST", insightIngestPath, v, 200), "duplicate") {
		t.Fatal("missing replay acknowledgement")
	}
	changed := v
	changed.ID = "different"
	call(peer, created.Token, "POST", insightIngestPath, changed, 409)
	changed = v
	changed.ExternalExecutionID = "different"
	call(peer, created.Token, "POST", insightIngestPath, changed, 409)
	path := sources + "/" + created.Source.ID
	call(peer, viewerToken, "DELETE", path, nil, 403)
	call(intakeOnly, ownerToken, "DELETE", path, nil, http.StatusNotImplemented)
	call(sourcesOnly, adminToken, "DELETE", path, nil, 200)
	call(intakeOnly, created.Token, "POST", insightIngestPath, v, 401)
	filter := domain.AnalyticsFilter{ProjectIDs: []string{"p"}, UserID: strconv.FormatInt(viewer.ID, 10), From: at, To: at}
	rows, err := stores.Insights.InsightExecutions(ctx, filter)
	if err != nil || len(rows) != 1 || rows[0].ProjectID != "p" || rows[0].UserID != viewer.ID || rows[0].SourceID != created.Source.ID || rows[0].Value.ID != v.ID {
		t.Fatalf("missing durable fact after revoke: %v %v", rows, err)
	}
}
