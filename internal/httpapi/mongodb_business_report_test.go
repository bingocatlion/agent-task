// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"encoding/json"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/repositorystore"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func TestMongoFixedExecutionBusinessReport(t *testing.T) {
	ctx, db := newHTTPMongoExecutionFixture(t)
	const secret = "isolated-mongo-report-session"
	t.Setenv("AGENTFLOW_SESSION_SECRET", secret)
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "report-allowlisted")
	api, stores := openMongoAnalyticsAPI(t, ctx, db, true)
	client, err := mongo.Connect(options.Client().ApplyURI(os.Getenv("MANTIS_EXECUTION_TEST_MONGODB_URI")))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := client.Disconnect(ctx); err != nil {
			t.Error(err)
		}
	})
	peer, peerStores := openMongoAnalyticsAPI(t, ctx, client.Database(db.Name()), true)
	identity := func(login string) (domain.User, string) {
		t.Helper()
		user, err := stores.Accounts.RefreshIdentity(domain.User{LoginName: login})
		if err != nil {
			t.Fatal(err)
		}
		token := "http-mongo-report-" + login
		if err := stores.Tokens.PutAPIToken(domain.APIToken{ID: login, UserID: user.ID, TokenHash: insightTokenHash(token)}); err != nil {
			t.Fatal(err)
		}
		return user, token
	}
	owner, ownerToken := identity("report-owner")
	viewer, viewerToken := identity("report-viewer")
	manager, managerToken := identity("report-manager")
	operator, operatorToken := identity("report-operator")
	_, allowlistedToken := identity("report-allowlisted")
	if err := stores.Accounts.SetUserPlatformRole(operator.ID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	for _, d := range []domain.BusinessDomain{
		{ID: "alpha", Name: "Alpha", Active: true, ManagerIDs: []int64{manager.ID}, ViewerIDs: []int64{viewer.ID}},
		{ID: "beta", Name: "Beta", Active: true},
		{ID: "empty", Name: "Empty", Active: true, ViewerIDs: []int64{viewer.ID}},
	} {
		if err := stores.BusinessDomains.PutBusinessDomain(d, nil); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []struct{ id, name, assigned string }{
		{"project-alpha", "Alpha project", "alpha"},
		{"project-beta", "Beta project", "beta"},
		{"project-owner", "Unclassified project", ""},
	} {
		if err := stores.Projects.PutProject(domain.Project{ID: p.id, Name: p.name, OwnerID: owner.ID}); err != nil {
			t.Fatal(err)
		}
		if p.assigned != "" {
			if err := stores.Projects.SetProjectBusinessDomain(p.id, "", p.assigned, owner.ID, "initial classification", true); err != nil {
				t.Fatal(err)
			}
		}
	}
	const project, issueID = "project-alpha", "issue-from-native-mongo"
	const remote = "https://git.example.org/team/report"
	if err := stores.Issues.PutIssue(domain.Issue{ID: issueID, ProjectID: project, Title: "Internal issue title", Status: "todo"}); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Repositories.SaveRepository(ctx, domain.Repository{ID: "repo-alpha", Name: "Repository", ProjectID: project,
		CloneURL: remote + ".git", DefaultBranch: "main"}, domain.Repository{}, repositorystore.Actor{UserID: owner.ID}); err != nil {
		t.Fatal(err)
	}
	mr := deliverystore.ConversationMR{DeliveryMR: domain.DeliveryMR{RepositoryID: "repo-alpha", Project: "gitlab:git.example.org/team/report",
		IID: 12, URL: remote + "/-/merge_requests/12"}, RegisteredBy: owner.ID}
	keys, err := stores.Deliveries.RegisterConversationMRs(ctx, project, issueID, []deliverystore.ConversationMR{mr})
	if err != nil || len(keys) != 1 {
		t.Fatalf("seed review registration: %v %v", keys, err)
	}
	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Second)
	claims, err := stores.Deliveries.PendingMRPage(ctx, at, domain.MRDeliveryKey{}, 10)
	if err != nil || len(claims) != 1 {
		t.Fatalf("seed review claims: %v %v", claims, err)
	}
	if err := stores.Deliveries.RecordMRPoll(ctx, claims[0], remote, "merged", "main", at, at.Add(time.Second)); err != nil {
		t.Fatal(err)
	}

	send := func(server http.Handler, token, method, path string, body any, status int) []byte {
		t.Helper()
		headers := map[string]string{}
		if token != "" {
			headers["Authorization"] = "Bearer " + token
		}
		rec := requestWithHeaders(t, server, method, path, body, headers)
		if rec.Code != status {
			t.Fatalf("%s %s status %d want %d: %s", method, path, rec.Code, status, rec.Body)
		}
		if strings.HasPrefix(path, "/api/business-domain-report") && status != 401 && rec.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("report response can be cached: %v", rec.Header())
		}
		return rec.Body.Bytes()
	}
	const insightSources = "/api/insights/v1/sources"
	var registered struct {
		Source domain.InsightSource
		Token  string
	}
	if err := json.Unmarshal(send(api, ownerToken, "POST", insightSources, map[string]any{"projectId": project, "name": "CI",
		"userMappings": map[string]int64{"owner": owner.ID}}, http.StatusCreated), &registered); err != nil {
		t.Fatal(err)
	}
	observation := domain.InsightExecution{ID: "report-observation", ExternalExecutionID: "external-run-id", Type: "workflow_execution",
		Workflow: domain.InsightWorkflow{ID: "ci", Name: "External CI"}, ExternalUserID: "owner",
		StartedAt: at.Add(-time.Hour), FinishedAt: at, Status: "succeeded",
		Usage: []domain.InsightUsage{{Provider: "provider", Model: "model", InputTokens: 15, CostStatus: "unknown"}}}
	send(api, registered.Token, "POST", insightIngestPath, observation, http.StatusCreated)
	send(peer, ownerToken, "DELETE", insightSources+"/"+registered.Source.ID, nil, http.StatusOK)

	const reportPath = "/api/business-domain-report"
	window := "&from=" + at.Add(-time.Second).Format(time.RFC3339) + "&to=" + at.Format(time.RFC3339) + "&grain=week&timeZone=Asia%2FShanghai"
	read := func(server http.Handler, token, scope string, ids ...string) domain.BusinessDomainReport {
		t.Helper()
		body := send(server, token, "GET", reportPath+"?businessDomainId="+scope+window, nil, http.StatusOK)
		for _, detail := range []string{issueID, mr.URL, observation.ExternalExecutionID, "Internal issue title", "External CI"} {
			if strings.Contains(string(body), detail) {
				t.Fatalf("detail in aggregate response: %q", detail)
			}
		}
		var report domain.BusinessDomainReport
		if err := json.Unmarshal(body, &report); err != nil {
			t.Fatal(err)
		}
		if report.Attribution != "current" || report.GeneratedAt.IsZero() || !report.To.Equal(at) ||
			report.Grain != "week" || report.TimeZone != "Asia/Shanghai" || report.Projects == nil || report.BusinessDomains == nil || len(report.Projects) != len(ids) {
			t.Fatalf("unexpected report scope/filter: %+v", report)
		}
		for i, id := range ids {
			if report.Projects[i].ProjectID != id {
				t.Fatalf("report project %d = %q, want %q", i, report.Projects[i].ProjectID, id)
			}
		}
		return report
	}
	send(api, "", "GET", reportPath, nil, http.StatusUnauthorized)
	send(api, registered.Token, "GET", reportPath, nil, http.StatusUnauthorized)
	send(api, viewerToken, "GET", reportPath+"?businessDomainId=beta", nil, http.StatusForbidden)
	send(api, viewerToken, "GET", reportPath+"?businessDomainId=absent", nil, http.StatusNotFound)
	send(api, viewerToken, "GET", reportPath+"?grain=hour", nil, http.StatusBadRequest)
	send(api, viewerToken, "GET", "/api/issues/"+issueID, nil, http.StatusForbidden)
	for _, token := range []string{viewerToken, managerToken} {
		got := read(api, token, "alpha", project)
		if got.Summary.TotalRuns != 1 || got.Summary.ExternalRuns != 1 || got.Summary.TotalTokens != 15 ||
			got.Summary.MergedMRs != 1 || got.DeliveryMetrics.MergedMRs != 1 ||
			len(got.Trend) != 1 || got.Trend[0].Tokens != 15 || got.Trend[0].MergedMRs != 1 ||
			len(got.BusinessDomains) != 1 || got.BusinessDomains[0].Name != "Alpha" ||
			got.Projects[0].Name != "Alpha project" || got.Projects[0].Tokens != 15 || got.Projects[0].CostKnown {
			t.Fatalf("current Mongo report: %+v", got)
		}
	}
	empty := read(api, viewerToken, "empty")
	if empty.Summary.TotalRuns != 0 || empty.Summary.MergedMRs != 0 || len(empty.BusinessDomains)+len(empty.Trend)+len(empty.DeliveryTrend) != 0 {
		t.Fatalf("empty report borrowed data: %+v", empty)
	}
	read(api, ownerToken, "unclassified", "project-owner")
	read(api, operatorToken, "all", project, "project-beta", "project-owner")
	read(api, allowlistedToken, "all", project, "project-beta", "project-owner")

	if err := peerStores.Accounts.SetUserPlatformRole(operator.ID, ""); err != nil {
		t.Fatal(err)
	}
	signer := auth.NewClient(auth.Config{SessionSecret: secret})
	cookie, err := signer.SignUser(&auth.User{ID: operator.ID, LoginName: operator.LoginName, IsPlatformAdmin: true, AuthTime: time.Now().UTC()})
	if err != nil {
		t.Fatal(err)
	}
	stale := requestWithHeaders(t, api, "GET", reportPath+"?businessDomainId=alpha", nil,
		map[string]string{"Cookie": authCookieName + "=" + cookie})
	if stale.Code != http.StatusForbidden {
		t.Fatalf("signed stale role granted report access: %d %s", stale.Code, stale.Body)
	}
	read(api, operatorToken, "all")
	send(peer, allowlistedToken, "PUT", "/api/projects/"+project+"/business-domain",
		map[string]string{"expectedDomainId": "alpha", "businessDomainId": "beta", "reason": "transfer"}, http.StatusOK)
	read(api, viewerToken, "alpha")
	got := read(api, allowlistedToken, "beta", project, "project-beta")
	if got.BusinessDomains[0].Tokens != 15 || got.Summary.MergedMRs != 1 {
		t.Fatalf("history did not follow current domain: %+v", got)
	}

	// Even when a legacy row retains the same merge time, replacing an
	// authorized provider poll must prevent the old full response being reused.
	if err := peerStores.Deliveries.RecordMRState(ctx, keys[0], "merged", "main", at, at.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	body := send(api, allowlistedToken, "GET", reportPath+"?businessDomainId=beta"+window, nil, http.StatusServiceUnavailable)
	if !strings.Contains(string(body), "business_report_evidence_unavailable") || strings.Contains(string(body), "summary") {
		t.Fatalf("missing historical proof returned a partial report: %s", body)
	}
	read(api, viewerToken, "all")
	alpha, err := peerStores.BusinessDomains.BusinessDomain("alpha")
	if err != nil {
		t.Fatal(err)
	}
	alpha.ViewerIDs = nil
	if err := peerStores.BusinessDomains.PutBusinessDomain(alpha, &alpha.UpdatedAt); err != nil {
		t.Fatal(err)
	}
	send(api, viewerToken, "GET", reportPath+"?businessDomainId=alpha", nil, http.StatusForbidden)
	if !peerStores.Tokens.RevokeAPIToken(viewer.LoginName, viewer.ID, time.Now().UTC()) {
		t.Fatal("revoke viewer token")
	}
	send(api, viewerToken, "GET", reportPath, nil, http.StatusUnauthorized)
}
