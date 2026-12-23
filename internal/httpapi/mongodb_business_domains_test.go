// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/engine"
	executionmongo "agentflow/internal/runstore/mongodb"
	"agentflow/internal/runtime"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedExecutionBusinessDomains(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	t.Setenv("AGENTFLOW_SESSION_SECRET", "isolated-business-domain-fixture-session")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "domain-admin")
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "false")
	first, stores := openMongoAnalyticsAPI(t, ctx, db, false)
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
	second, peerStores := openMongoAnalyticsAPI(t, ctx, peer.Database(db.Name()), false)

	identity := func(login string) (domain.User, map[string]string) {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil || user.ID <= 0 {
			t.Fatalf("seed %q: %v", login, err)
		}
		raw := "fixture-mongo-domain-" + login
		digest := fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
		if err := stores.Tokens.PutAPIToken(domain.APIToken{ID: login, UserID: user.ID, TokenHash: digest}); err != nil {
			t.Fatal(err)
		}
		return user, map[string]string{"Authorization": "Bearer " + raw}
	}
	admin, adminAuth := identity("domain-admin")
	manager, managerAuth := identity("domain-manager")
	viewer, viewerAuth := identity("domain-viewer")
	owner, ownerAuth := identity("domain-owner")
	call := func(api http.Handler, auth map[string]string, method, path string, body any, status int, out any) {
		t.Helper()
		result := requestWithHeaders(t, api, method, path, body, auth)
		if result.Code != status {
			t.Fatalf("%s %s got %d, want %d: %s", method, path, result.Code, status, result.Body)
		}
		if out != nil {
			if err := json.Unmarshal(result.Body.Bytes(), out); err != nil {
				t.Fatal(err)
			}
		}
	}
	const catalog = "/api/business-domains"
	const create = catalog + "?createOnly=true"
	const assignment = "/api/projects/domain-project/business-domain"
	const history = assignment + "/history"
	call(first, nil, "GET", catalog, nil, 401, nil)
	call(first, ownerAuth, "POST", "/api/projects", domain.Project{ID: "domain-project", Name: "Domain project", Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}, 200, nil)
	item := domain.BusinessDomain{ID: "alpha", Name: "Alpha", Active: true, ManagerIDs: []int64{manager.ID}}
	call(first, managerAuth, "PUT", create, item, 403, nil)
	var created domain.BusinessDomain
	call(first, adminAuth, "PUT", create, item, 200, &created)
	call(second, adminAuth, "PUT", create, item, 409, nil)
	call(second, adminAuth, "PUT", create, domain.BusinessDomain{ID: "beta", Name: item.Name}, 409, nil)
	item.ViewerIDs = []int64{999999}
	call(second, managerAuth, "PUT", catalog, item, 400, nil)
	item.ViewerIDs = []int64{viewer.ID}
	item.Description = "Manager edit"
	var edited domain.BusinessDomain
	call(second, managerAuth, "PUT", catalog, item, 200, &edited)
	if !edited.CreatedAt.Equal(created.CreatedAt) || !edited.UpdatedAt.After(created.UpdatedAt) {
		t.Fatalf("unexpected edit revision: %+v", edited)
	}
	for _, auth := range []map[string]string{viewerAuth, ownerAuth} {
		call(first, auth, "PUT", catalog, item, 403, nil)
	}
	item.Active = false
	call(first, managerAuth, "PUT", catalog, item, 403, nil)
	item.Active = true
	item.ManagerIDs = nil
	call(first, managerAuth, "PUT", catalog, item, 403, nil)
	for _, tc := range []struct {
		auth                map[string]string
		admin, manage, view bool
	}{
		{adminAuth, true, true, true}, {managerAuth, false, true, true}, {viewerAuth, false, false, true}, {ownerAuth, false, false, false},
	} {
		var list struct {
			CanAdmin bool
			Items    []struct {
				Domain             domain.BusinessDomain
				CanManage, CanView bool
			}
		}
		call(first, tc.auth, "GET", catalog, nil, 200, &list)
		if len(list.Items) != 1 || list.CanAdmin != tc.admin || list.Items[0].CanManage != tc.manage || list.Items[0].CanView != tc.view || list.Items[0].Domain.Description != edited.Description {
			t.Fatalf("unexpected directory permissions: %+v", list)
		}
	}
	var boot struct{ BusinessDomains []domain.BusinessDomain }
	call(first, ownerAuth, "GET", "/api/bootstrap", nil, 200, &boot)
	if len(boot.BusinessDomains) != 1 || boot.BusinessDomains[0].ID != "alpha" {
		t.Fatalf("missing bootstrap domains: %+v", boot)
	}
	call(first, adminAuth, "PUT", create, domain.BusinessDomain{ID: "beta", Name: "Beta"}, 200, nil)
	change := func(from, to string) map[string]string {
		return map[string]string{"expectedDomainId": from, "businessDomainId": to, "reason": "  change " + to + "  "}
	}
	for _, auth := range []map[string]string{viewerAuth, managerAuth} {
		call(first, auth, "PUT", assignment, change("", "alpha"), 403, nil)
		call(second, auth, "GET", history, nil, 403, nil)
	}
	call(first, ownerAuth, "PUT", assignment, change("", "missing"), 404, nil)
	call(first, ownerAuth, "PUT", assignment, change("", "beta"), 400, nil)
	call(first, ownerAuth, "PUT", assignment, change("", "alpha"), 200, nil)
	// A visible catalog and authorized project selection do not establish
	// full tracker coverage. Never expose partial metrics through this route.
	var unsupported struct{ Code string }
	call(second, viewerAuth, "GET", "/api/business-domain-report?businessDomainId=alpha", nil, http.StatusNotImplemented, &unsupported)
	if unsupported.Code != "fixed_execution_unsupported" {
		t.Fatalf("partial report response %+v", unsupported)
	}
	call(second, ownerAuth, "PUT", assignment, change("alpha", ""), 403, nil)
	call(second, adminAuth, "PUT", assignment, change("alpha", "alpha"), 200, nil)
	call(second, adminAuth, "PUT", catalog, domain.BusinessDomain{ID: "beta", Name: "Beta", Active: true}, 200, nil)

	// The same expected source can authorize just one transfer across API processes.
	start := make(chan struct{})
	codes := make(chan int, 2)
	for api, target := range map[http.Handler]string{first: "beta", second: ""} {
		go func() {
			<-start
			codes <- requestWithHeaders(t, api, "PUT", assignment, change("alpha", target), adminAuth).Code
		}()
	}
	close(start)
	statuses := []int{<-codes, <-codes}
	sort.Ints(statuses)
	if statuses[0] != 200 || statuses[1] != 409 {
		t.Fatalf("concurrent assignments returned %v", statuses)
	}
	project, ok := peerStores.Projects.Project("domain-project")
	if !ok || (project.BusinessDomainID != "beta" && project.BusinessDomainID != "") {
		t.Fatalf("unexpected project projection: %+v", project)
	}
	for api, auth := range map[http.Handler]map[string]string{first: ownerAuth, second: adminAuth} {
		var rows []domain.BusinessDomainAssignment
		call(api, auth, "GET", history, nil, 200, &rows)
		if len(rows) != 2 || rows[0].ID <= rows[1].ID || rows[0].ActorID != admin.ID || rows[0].FromDomainID != "alpha" || rows[0].ToDomainID != project.BusinessDomainID || rows[1].ActorID != owner.ID || rows[1].FromDomainID != "" || rows[1].ToDomainID != "alpha" || rows[1].Reason != "change alpha" {
			t.Fatalf("history mismatch: %+v", rows)
		}
	}
	if os.Getenv("MANTIS_EXECUTION_PLAYWRIGHT") != "" {
		const browserProject = "domain-browser-project"
		call(first, ownerAuth, http.MethodPost, "/api/projects", domain.Project{ID: browserProject, Name: "Browser project",
			Members: []domain.ProjectMember{{UserID: viewer.ID, Role: domain.ProjectRoleViewer}}}, http.StatusOK, nil)
		server := httptest.NewServer(first)
		defer server.Close()
		signer := auth.NewClient(auth.Config{SessionSecret: os.Getenv("AGENTFLOW_SESSION_SECRET")})
		cookies := map[string]string{}
		for role, user := range map[string]domain.User{"ADMIN": admin, "OWNER": owner, "VIEWER": viewer} {
			cookie, err := signer.SignUser(&auth.User{ID: user.ID, LoginName: user.LoginName, AuthTime: time.Now()})
			if err != nil {
				t.Fatal(err)
			}
			cookies[role] = cookie
		}
		verifyFixedExecutionBrowserControls(t, ctx, server.URL, "business-domains", browserProject, "", cookies)
		project, ok := peerStores.Projects.Project(browserProject)
		if !ok || project.BusinessDomainID != "browser-domain" {
			t.Fatalf("second MongoDB connection did not read the browser assignment: %+v", project)
		}
	}
}

func openMongoAnalyticsAPI(t *testing.T, ctx context.Context, db *mongo.Database, enableInsights bool) (http.Handler, *executionmongo.ExecutionStores) {
	t.Helper()
	return openMongoAnalyticsAPIWithStorage(t, ctx, db, func(storage *ExecutionHTTPStorage, stores *executionmongo.ExecutionStores) {
		if enableInsights {
			storage.InsightSources, storage.InsightIntake = stores.Insights, stores.Insights
			storage.BusinessReports = stores.Deliveries
		}
	})
}

func openMongoAnalyticsAPIWithStorage(t *testing.T, ctx context.Context, db *mongo.Database,
	configure func(*ExecutionHTTPStorage, *executionmongo.ExecutionStores),
) (http.Handler, *executionmongo.ExecutionStores) {
	t.Helper()
	stores, _, err := executionmongo.OpenExecutionStores(ctx, db, nil)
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
	api.ConfigureExecution("domain-fixture-api", "domain-fixture-host", time.Minute, false)
	storage := ExecutionHTTPStorage{
		Runs: stores.Runs, Projects: stores.Projects, BusinessDomains: stores.BusinessDomains, Accounts: stores.Accounts, Tokens: stores.Tokens, Workflows: stores.Workflows,
		Issues: stores.Issues, Repositories: stores.Repositories, ProjectCredentials: stores.ProjectCredentials,
		Assets: stores.Assets, Sandboxes: stores.Assets, Workspaces: stores.Runs,
	}
	configure(&storage, stores)
	router, background, err := NewFixedExecutionServer(ctx, api, storage)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(background.Stop)
	return router, stores
}
