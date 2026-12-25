// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"

	"github.com/gocql/gocql"
)

const scyllaHistoricalViewer = myScyllaFixtureUser + 1
const scyllaHistoricalViewerLogin = "scylla-history-viewer"

func seedScyllaHistoricalReportViewer(t *testing.T, f mysqlScyllaHandoffFixture) {
	t.Helper()
	mysqlExecFixture(t, f.sourceAdmin, "INSERT INTO users (id,login_name) VALUES (?,?)", scyllaHistoricalViewer, scyllaHistoricalViewerLogin)
	mysqlExecFixture(t, f.sourceAdmin, "INSERT INTO project_members (project_id,user_id,role) VALUES (?,?,'viewer')",
		myScyllaFixtureProject, scyllaHistoricalViewer)
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	const date = "2026-10-03T09:08:07.654Z"
	profile := fmt.Sprintf(`{"LoginName":%q,"CreatedAt":%q,"UpdatedAt":%q}`, scyllaHistoricalViewerLogin, date, date)
	f.query(t, "INSERT INTO "+f.table("accounts")+
		" (account_id,canonical_login,account_kind,account_state,account_version,account_nonce,operation_id,profile) VALUES (?,?,'provider','active',1,?,?,?)",
		scyllaHistoricalViewer, scyllaHistoricalViewerLogin, op, op, []byte(profile))
	members := fmt.Sprintf(`[{"userId":%d,"role":"member"},{"userId":%d,"role":"viewer"}]`, myScyllaFixtureUser, scyllaHistoricalViewer)
	f.query(t, "UPDATE "+f.table("projects")+" SET members=? WHERE project_id=?", []byte(members), myScyllaFixtureProject)
}

func verifyScyllaHistoricalReportHTTP(t *testing.T, f mysqlScyllaHandoffFixture, stage []byte) (func(bool, bool), func()) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "verified-stage.json")
	if err := os.WriteFile(path, stage, 0o600); err != nil {
		t.Fatal(err)
	}
	secret := rand.Text()
	env := slices.DeleteFunc(f.cli.environment(migrationScyllaVerifyAction, f.cli.source), func(value string) bool {
		return strings.HasPrefix(value, scyllaOfflineStagePasswordEnv+"=") ||
			strings.HasPrefix(value, executionScyllaEnv+"MIGRATION_USERNAME=") || strings.HasPrefix(value, executionScyllaEnv+"MIGRATION_PASSWORD=")
	})
	env = append(env, scyllaHistoricalReportReceiptEnv+"="+path, "AGENTFLOW_SESSION_SECRET="+secret)
	args := []string{"-db-driver=scylladb", "-role=api", "-addr=127.0.0.1:0"}
	wrong := exec.CommandContext(t.Context(), f.cli.binary, args...)
	wrong.Dir = f.cli.workdir
	wrong.Env = append(append([]string{}, env...), scyllaHistoricalReportSHAEnv+"="+strings.Repeat("0", 64))
	if _, err := f.cli.output(wrong); err == nil || !strings.Contains(err.Error(), "differs from the approved SHA-256") {
		t.Fatalf("historical server accepted a file with the wrong digest: %v", err)
	}
	env = append(env, scyllaHistoricalReportSHAEnv+"="+fmt.Sprintf("%x", sha256.Sum256(stage)))
	wrongAccount := exec.CommandContext(t.Context(), f.cli.binary, args...)
	wrongAccount.Dir = f.cli.workdir
	wrongAccount.Env = append(append([]string{}, env...), executionScyllaEnv+"MIGRATION_USERNAME=invalid_role")
	if _, err := f.cli.output(wrongAccount); err == nil || !strings.Contains(err.Error(), "requires the independent verification account") {
		t.Fatalf("historical server accepted a migration writer login: %v", err)
	}
	ctx, stop := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, f.cli.binary, args...)
	cmd.Dir = f.cli.workdir
	cmd.Env = env
	base, stopAPI := startStoppableHistoricalReportFixtureAPI(t, cmd, stop, "ScyllaDB historical MR API listening on ", append(slices.Clone(f.cli.secrets), secret)...)
	signer := auth.NewClient(auth.Config{SessionSecret: secret})
	sign := func(id int64, login string) string {
		t.Helper()
		token, err := signer.SignUser(&auth.User{ID: id, LoginName: login, IsPlatformAdmin: true, AuthTime: time.Now().UTC()})
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	owner := sign(myScyllaFixtureUser, myScyllaFixtureActor)
	viewer := sign(scyllaHistoricalViewer, scyllaHistoricalViewerLogin)
	const reportPath = "/api/business-domain-report/historical-mr"
	const insightPath = "/api/business-domain-report/historical-insight"
	const window = "&from=2026-10-03T09:01:02.345Z&to=2026-10-03T09:01:02.345Z&timeZone=Pacific%2FHonolulu"
	const insightWindow = "&from=2026-10-12T11:12:13.654Z&to=2026-10-12T11:12:13.654Z&timeZone=Etc%2FGMT%2B12"
	query := "?projectId=" + myScyllaFixtureProject
	request := func(method, route, session string, status int) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, method, base+route, nil)
		if err != nil {
			t.Fatal(err)
		}
		if session != "" {
			req.AddCookie(&http.Cookie{Name: "agentflow_user", Value: session})
		}
		response, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer response.Body.Close()
		body, err := io.ReadAll(response.Body)
		if err != nil || response.StatusCode != status {
			t.Fatalf("historical API for %s returned status %d, want %d: %v", method, response.StatusCode, status, err)
		}
		if method == http.MethodGet && (strings.HasPrefix(route, reportPath) || strings.HasPrefix(route, insightPath)) &&
			response.Header.Get("Cache-Control") != "no-store" {
			t.Fatal("historical response permits caching frozen permissions")
		}
		return body
	}
	read := func(session string) {
		t.Helper()
		body := request(http.MethodGet, reportPath+query+window, session, http.StatusOK)
		var report domain.BusinessHistoricalMRReport
		if err := json.Unmarshal(body, &report); err != nil || report.Scope != domain.FrozenSourceMRReportScope ||
			report.ProjectID != myScyllaFixtureProject || report.IssueCount != 2 || report.MergedMRs != 1 || report.MergedMRsMissingTime != 0 ||
			!slices.Equal(report.Trend, []domain.BusinessHistoricalMRPoint{{Date: "2026-10-02", MergedMRs: 1}}) {
			t.Fatalf("historical HTTP report did not match the original merge instant and Issue scope: %v", err)
		}
		for _, private := range []string{"reviews.example.test", myScyllaFixtureIssue, "sourceSha256", "archive", "deliveryMetrics"} {
			if bytes.Contains(body, []byte(private)) {
				t.Fatal("historical HTTP response disclosed archived identities or unsupported metrics")
			}
		}
	}
	request(http.MethodGet, reportPath+query, "", http.StatusUnauthorized)
	request(http.MethodGet, reportPath+query, sign(scyllaHistoricalViewer+1, "outsider"), http.StatusUnauthorized)
	request(http.MethodGet, reportPath+query, sign(scyllaHistoricalViewer+1, scyllaHistoricalViewerLogin), http.StatusUnauthorized)
	request(http.MethodGet, reportPath+"?projectId=unrelated-project", owner, http.StatusForbidden)
	request(http.MethodPost, reportPath+query, owner, http.StatusMethodNotAllowed)
	request(http.MethodGet, "/api/business-domain-report", owner, http.StatusNotFound)
	read(owner)
	read(viewer)
	readInsight := func(session, window string, executions int, tokens int64) {
		t.Helper()
		body := request(http.MethodGet, insightPath+query+window, session, http.StatusOK)
		var report domain.BusinessHistoricalInsightReport
		if err := json.Unmarshal(body, &report); err != nil || report.Scope != domain.FrozenSourceInsightReportScope ||
			report.ProjectID != myScyllaFixtureProject || report.SourceCount != 2 || report.ExecutionCount != executions || report.TotalTokens != tokens {
			t.Fatalf("historical Insight totals did not match the complete original census: %+v %v", report, err)
		}
		if executions == 1 && !slices.Equal(report.Trend, []domain.BusinessHistoricalInsightPoint{{Date: "2026-10-11", Executions: 1, Tokens: 19}}) ||
			executions == 0 && len(report.Trend) != 0 {
			t.Fatal("historical Insight trend did not honor the exact window and time zone")
		}
		for _, private := range []string{fixtureOriginalInsightSource, fixtureUnusedInsightSource, "handoff-record", "sourceRosterSha256"} {
			if bytes.Contains(body, []byte(private)) {
				t.Fatal("historical Insight HTTP disclosed original identifiers or roster proof")
			}
		}
	}
	request(http.MethodGet, insightPath+query, "", http.StatusUnauthorized)
	request(http.MethodGet, insightPath+"?projectId=unrelated-project", viewer, http.StatusForbidden)
	request(http.MethodPost, insightPath+query, owner, http.StatusMethodNotAllowed)
	readInsight(owner, insightWindow, 1, 19)
	readInsight(viewer, insightWindow, 1, 19)
	readInsight(viewer, "&from=2026-10-12T11:12:13.654000001Z", 0, 0)
	return func(mrAvailable, insightAvailable bool) {
		t.Helper()
		if mrAvailable {
			read(owner)
		} else {
			request(http.MethodGet, reportPath+query+window, owner, http.StatusServiceUnavailable)
		}
		if insightAvailable {
			readInsight(owner, insightWindow, 1, 19)
		} else {
			request(http.MethodGet, insightPath+query+insightWindow, owner, http.StatusServiceUnavailable)
		}
	}, stopAPI
}
