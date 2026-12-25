// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBinaryAuditsInsightHTTPAndUsesFencedManagement(t *testing.T) {
	executionBin := os.Getenv("MANTIS_EXECUTION_BIN")
	if executionBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN")
	}
	for _, fixture := range []struct {
		name    string
		version int
	}{
		{name: "ordinary"},
		{name: "with_project_history", version: 33},
		{name: "with_management", version: 34},
		{name: "with_native_mr_observations", version: 35},
		{name: "with_native_mr_discovery", version: 36},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			ctx, writer, _, keyspace := newScyllaHTTPFixtureWithin(t, 120*time.Second)
			if fixture.version >= 33 {
				for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
					scylladb.ApplyBusinessDomainCatalog, scylladb.ApplyBusinessDomainAssignmentCatalog,
					scylladb.ApplyBusinessReportProjectCatalog, scylladb.ApplyBusinessReportIssueCatalog,
					scylladb.ApplyInsightSourcesCatalog, scylladb.ApplyInsightExecutionWriteCatalog,
					scylladb.ApplyInsightSourceHistoryCatalog, scylladb.ApplyInsightProjectHistoryCatalog,
				} {
					if _, err := apply(ctx, writer, keyspace); err != nil {
						t.Fatal(err)
					}
				}
			}
			if fixture.version >= 34 {
				if _, err := scylladb.ApplyInsightManagementCatalog(ctx, writer, keyspace); err != nil {
					t.Fatal(err)
				}
			}
			if fixture.version >= 35 {
				if _, err := scylladb.ApplyNativeMRObservationsCatalog(ctx, writer, keyspace); err != nil {
					t.Fatal(err)
				}
			}
			if fixture.version >= 36 {
				if _, err := scylladb.ApplyNativeMRDiscoveryCatalog(ctx, writer, keyspace); err != nil {
					t.Fatal(err)
				}
			}
			audit, err := scylladb.AuditCatalog(ctx, writer, keyspace)
			if err != nil || audit.Version != audit.TargetVersion || fixture.version != 0 && audit.Version != fixture.version {
				t.Fatalf("unexpected dedicated fixture catalog: %+v %v", audit, err)
			}
			process := startMongoFixtureProcess(t, t.TempDir(), "scylla-insight-api", executionBin,
				scyllaBinaryEnv(keyspace, "AGENTFLOW_AUTH_REQUIRED=true", "AGENTFLOW_ALLOW_SIGNUP=true"),
				"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0")
			base := executionProcessURL(t, ctx, process)
			call := mongoExecutionHTTPCall(t, ctx)
			call(base, http.MethodGet, "/api/health", nil, nil, http.StatusOK, nil)
			if schema := fmt.Sprintf("schema_version=%d keyspace=%s", audit.Version, keyspace); !strings.Contains(process.logs(), "ScyllaDB execution API ready "+schema) {
				t.Fatal("expected normal ScyllaDB execution API startup")
			}
			register := func(login string) (*http.Cookie, int64) {
				t.Helper()
				var identity struct{ User domain.User }
				cookie := call(base, http.MethodPost, "/api/auth/register",
					map[string]string{"login": login, "password": "scylla-insight-fixture-passphrase"}, nil, http.StatusOK, &identity)
				if cookie == nil || identity.User.ID <= 0 {
					t.Fatal("fixture source actor has no authenticated session")
				}
				return cookie, identity.User.ID
			}
			owner, ownerID := register("source-owner")
			const project = "insight-project"
			call(base, http.MethodPut, "/api/projects", domain.Project{ID: project, Name: "Insight", OwnerID: ownerID},
				owner, http.StatusOK, nil)
			if fixture.version >= 34 {
				verifyScyllaInsightHTTP(t, ctx, writer, keyspace, base, project, ownerID, owner, register)
				return
			}
			const sources = "/api/insights/v1/sources"
			call(base, http.MethodGet, sources+"?projectId="+project, nil, owner, http.StatusNotImplemented, nil)
			call(base, http.MethodPost, sources, map[string]string{"projectId": project, "name": "CI"},
				owner, http.StatusNotImplemented, nil)
			call(base, http.MethodDelete, sources+"/unissued", nil, owner, http.StatusNotImplemented, nil)
			call(base, http.MethodPost, insightIngestPath, nil, nil, http.StatusNotImplemented, nil)
		})
	}
}

func verifyScyllaInsightHTTP(t *testing.T, ctx context.Context, writer *gocql.Session, keyspace, base, project string,
	ownerID int64, owner *http.Cookie, register func(string) (*http.Cookie, int64),
) {
	// Keep assertion locations inside the real HTTP sequence for the sanitized CI receipt.
	call := mongoExecutionHTTPCall(t, ctx)
	maintainer, maintainerID := register("source-maintainer")
	viewer, viewerID := register("source-viewer")
	admin, adminID := register("source-admin")
	foreign, foreignID := register("source-foreign-project-owner")
	accounts, err := scylladb.OpenAccountsRepo(ctx, writer, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	if err := accounts.SetUserPlatformRole(adminID, domain.PlatformRoleAdmin); err != nil {
		t.Fatal(err)
	}
	var current domain.Project
	call(base, http.MethodGet, "/api/projects/"+project, nil, owner, http.StatusOK, &current)
	if current.ID != project || current.OwnerID != ownerID || current.MembersVersion == "" {
		t.Fatal("project read did not expose the live roster revision")
	}
	current.Members = []domain.ProjectMember{
		{UserID: maintainerID, Role: domain.ProjectRoleMaintainer},
		{UserID: viewerID, Role: domain.ProjectRoleViewer},
	}
	call(base, http.MethodPut, "/api/projects", current, owner, http.StatusOK, nil)
	call(base, http.MethodPut, "/api/projects", domain.Project{ID: "foreign", Name: "Foreign", OwnerID: foreignID},
		foreign, http.StatusOK, nil)
	const sources = "/api/insights/v1/sources"
	input := map[string]any{"projectId": project, "name": "CI", "userMappings": map[string]int64{"owner": ownerID}}
	for _, denied := range []*http.Cookie{viewer, foreign} {
		call(base, http.MethodPost, sources, input, denied, http.StatusForbidden, nil)
		call(base, http.MethodGet, sources+"?projectId="+project, nil, denied, http.StatusForbidden, nil)
	}
	type credential struct {
		Source domain.InsightSource
		Token  string
	}
	issued := make([]credential, 0, 3)
	for _, actor := range []*http.Cookie{owner, maintainer, admin} {
		var result credential
		call(base, http.MethodPost, sources, input, actor, http.StatusCreated, &result)
		if !strings.HasPrefix(result.Token, "afi_") || result.Source.ProjectID != project || result.Source.ID == "" {
			t.Fatal("guarded source creation did not issue a scoped credential")
		}
		issued = append(issued, result)
	}
	var listing []domain.InsightSource
	call(base, http.MethodGet, sources+"?projectId="+project, nil, maintainer, http.StatusOK, &listing)
	if len(listing) != len(issued) {
		t.Fatalf("source roster returned %d of %d issued sources", len(listing), len(issued))
	}
	client := &http.Client{Timeout: 8 * time.Second}
	request := func(method, path, secret string, body any, status int, dest any) {
		t.Helper()
		scyllaRunnerRequest(t, ctx, client, base, method, path, body, map[string]string{"Authorization": "Bearer " + secret}, status, dest)
	}
	result := issued[0]
	request(http.MethodGet, sources+"?projectId="+project, result.Token, nil, http.StatusUnauthorized, nil)
	var ordinary struct{ Token string }
	call(base, http.MethodPost, "/api/auth/tokens", map[string]any{"name": "ordinary", "expiresInDays": 1}, owner, http.StatusCreated, &ordinary)
	at := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	value := domain.InsightExecution{ID: "receipt", ExternalExecutionID: "external-run", Type: "workflow_execution", ExternalUserID: "owner",
		Workflow: domain.InsightWorkflow{ID: "workflow", Name: "CI"}, StartedAt: at.Add(-time.Minute), FinishedAt: at,
		Status: "succeeded", Usage: []domain.InsightUsage{{Provider: "fixture", Model: "test", InputTokens: 2, CostStatus: "unknown"}}}
	request(http.MethodPost, insightIngestPath, ordinary.Token, value, http.StatusUnauthorized, nil)
	request(http.MethodPost, insightIngestPath, result.Token, map[string]string{"projectId": "foreign"}, http.StatusBadRequest, nil)
	var acknowledgement struct{ SourceID, Status string }
	request(http.MethodPost, insightIngestPath, result.Token, value, http.StatusCreated, &acknowledgement)
	if acknowledgement.Status != "accepted" || acknowledgement.SourceID != result.Source.ID {
		t.Fatalf("incorrect accepted receipt: %+v", acknowledgement)
	}
	request(http.MethodPost, insightIngestPath, result.Token, value, http.StatusOK, &acknowledgement)
	if acknowledgement.Status != "duplicate" {
		t.Fatalf("incorrect replay receipt: %+v", acknowledgement)
	}
	changed := value
	changed.Status = "failed"
	request(http.MethodPost, insightIngestPath, result.Token, changed, http.StatusConflict, nil)
	path := sources + "/" + result.Source.ID
	call(base, http.MethodDelete, path, nil, viewer, http.StatusForbidden, nil)
	call(base, http.MethodDelete, path, nil, foreign, http.StatusForbidden, nil)
	call(base, http.MethodDelete, path, nil, admin, http.StatusOK, nil)
	request(http.MethodPost, insightIngestPath, result.Token, value, http.StatusUnauthorized, nil)
	call(base, http.MethodGet, "/api/business-domain-report", nil, owner, http.StatusNotImplemented, nil)
}
