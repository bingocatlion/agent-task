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

func TestScyllaExecutionBinaryKeepsInsightHTTPClosedBeforeManagementAuthority(t *testing.T) {
	executionBin := os.Getenv("MANTIS_EXECUTION_BIN")
	if executionBin == "" {
		t.Skip("provide built MANTIS_EXECUTION_BIN")
	}
	for _, fixture := range []struct {
		name    string
		upgrade bool
	}{{name: "ordinary"}, {name: "with_project_history", upgrade: true}} {
		t.Run(fixture.name, func(t *testing.T) {
			ctx, writer, _, keyspace := newScyllaHTTPFixtureWithin(t, 120*time.Second)
			if fixture.upgrade {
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
			audit, err := scylladb.AuditCatalog(ctx, writer, keyspace)
			if err != nil || audit.Version != audit.TargetVersion || fixture.upgrade && audit.Version != 33 {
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
			var identity struct{ User domain.User }
			owner := call(base, http.MethodPost, "/api/auth/register",
				map[string]string{"login": "source-owner", "password": "scylla-insight-fixture-passphrase"}, nil, http.StatusOK, &identity)
			if owner == nil || identity.User.ID <= 0 {
				t.Fatal("fixture source owner has no authenticated session")
			}
			const project = "insight-unreleased"
			call(base, http.MethodPut, "/api/projects", domain.Project{ID: project, Name: "Insight", OwnerID: identity.User.ID},
				owner, http.StatusOK, nil)
			const sources = "/api/insights/v1/sources"
			call(base, http.MethodGet, sources+"?projectId="+project, nil, owner, http.StatusNotImplemented, nil)
			call(base, http.MethodPost, sources, map[string]string{"projectId": project, "name": "CI"},
				owner, http.StatusNotImplemented, nil)
			call(base, http.MethodDelete, sources+"/unissued", nil, owner, http.StatusNotImplemented, nil)
			call(base, http.MethodPost, insightIngestPath, nil, nil, http.StatusNotImplemented, nil)
		})
	}
}
