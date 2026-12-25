// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const historicalMRFixtureMember = myMongoFixtureUser + 1

func TestMySQLMongoHistoricalMRReportHTTP(t *testing.T) {
	mode := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_HISTORICAL_REPORT_HTTP")
	if mode == "" {
		t.Skip("requires fresh authenticated MySQL/MongoDB handoff fixtures per historical HTTP case")
	}
	if mode != "empty" && mode != "populated" && mode != "older" {
		t.Fatal("use empty, populated, or older with a fresh dedicated fixture")
	}
	scenario := "mr-http-" + mode
	if mode == "older" {
		scenario = "history-v2"
	}
	f := prepareMySQLMongoHandoffFixture(t, scenario)
	f.narrowStager(t)
	_, raw, err := f.decision(t, string(executionmongo.AuthorizeMySQLMongoHandoff), f.client.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	f.assertExactDecision(t, migrationMongoHandoffVerify, raw)
	authority := mongoReverseFixtureSHA(raw)
	secret := rand.Text()
	rejectStartup := func(role, uri, receiptSHA, want string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		output, err := historicalMRFixtureCommand(t, ctx, f, role, uri, receiptSHA, secret).CombinedOutput()
		checkMongoHandoffWorkerOutput(t, output, uri, secret)
		if err == nil || !bytes.Contains(output, []byte(want)) {
			t.Fatalf("historical API accepted the wrong operation authority: %s", want)
		}
	}
	if mode == "older" {
		rejectStartup("api", f.client.reader, authority, "require verified MySQL Issue roster and MR archives")
		return
	}
	rejectStartup("api", f.client.stager, authority, "exact dedicated operation login")
	rejectStartup("api", f.client.reader, strings.Repeat("a", 64), "exact authorization receipt")
	rejectStartup("worker", f.client.reader, authority, "dedicated MongoDB -role api")
	// The normal Worker keeps its own service principal and can continue to
	// use the authorized project while the historical API has read-only credentials.
	runtimeURI := f.installRuntime(t, "execution_business_domains")
	f.runWorker(t, runtimeURI, authority)
	base := startHistoricalMRFixtureAPI(t, f, authority, secret)
	signer := auth.NewClient(auth.Config{SessionSecret: secret})
	sign := func(id int64, login string) string {
		t.Helper()
		token, err := signer.SignUser(&auth.User{ID: id, LoginName: login, IsPlatformAdmin: true, AuthTime: time.Now().UTC()})
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	owner := sign(myMongoFixtureUser, "migration-member")
	member := sign(historicalMRFixtureMember, "history-report-member")
	const path = "/api/business-domain-report/historical-mr"
	query := "?projectId=" + myMongoFixtureProject
	request := func(method, route, session string, status int) []byte {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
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
			t.Fatalf("historical API status for %s = %d, want %d (%v)", route, response.StatusCode, status, err)
		}
		if method == http.MethodGet && strings.HasPrefix(route, path) && response.Header.Get("Cache-Control") != "no-store" {
			t.Fatal("historical report could be served from a stale authorization cache")
		}
		return body
	}
	request(http.MethodGet, path+query, "", http.StatusUnauthorized)
	request(http.MethodGet, path+query, sign(myMongoFixtureUser+2, "migration-member"), http.StatusUnauthorized)
	request(http.MethodGet, path+query, member, http.StatusForbidden)
	request(http.MethodGet, path+"?projectId=unrelated-project", owner, http.StatusForbidden)
	request(http.MethodGet, path+query+"&projectId=unrelated-project", owner, http.StatusBadRequest)
	request(http.MethodGet, path+query+"&businessDomainId=all", owner, http.StatusBadRequest)
	request(http.MethodGet, "/api/business-domain-report", owner, http.StatusNotFound)
	request(http.MethodPost, path+query, owner, http.StatusMethodNotAllowed)
	read := func(session, window string) domain.BusinessHistoricalMRReport {
		t.Helper()
		body := request(http.MethodGet, path+query+window, session, http.StatusOK)
		for _, private := range []string{"reviews.example.test", mongoOriginalDeliveryFixtureRepository, myMongoFixtureIssue,
			"sourceSha256", "archive", "totalTokens", "deliveryMetrics"} {
			if bytes.Contains(body, []byte(private)) {
				t.Fatal("historical HTTP response disclosed original identifiers or unsupported totals")
			}
		}
		var report domain.BusinessHistoricalMRReport
		if err := json.Unmarshal(body, &report); err != nil || report.Scope != domain.FrozenSourceMRReportScope ||
			report.ProjectID != myMongoFixtureProject || report.IssueCount != 2 || report.Trend == nil {
			t.Fatalf("invalid historical projection shape: %+v %v", report, err)
		}
		return report
	}
	window := "&from=2026-10-03T08:09:10.123Z&to=2026-10-03T08:09:10.123Z&timeZone=Pacific%2FHonolulu"
	report := read(owner, window)
	if mode == "empty" {
		if report.MergedMRs != 0 || report.MergedMRsMissingTime != 0 || len(report.Trend) != 0 {
			t.Fatalf("explicitly empty original archive contains merge evidence: %+v", report)
		}
	} else {
		if report.MergedMRs != 1 || report.MergedMRsMissingTime != 1 || len(report.Trend) != 1 ||
			report.Trend[0] != (domain.BusinessHistoricalMRPoint{Date: "2026-10-02", MergedMRs: 1}) {
			t.Fatalf("incorrect archived merge clocks and missing time: %+v", report)
		}
		after := read(owner, "&from=2026-10-03T08:09:10.123000001Z")
		if after.MergedMRs != 0 || after.MergedMRsMissingTime != 1 || len(after.Trend) != 0 {
			t.Fatalf("inexact reporting window: %+v", after)
		}
	}
	runtime, _ := mongoMigrationFixtureClient(t, runtimeURI, f.intent.Candidate.Database)
	project := runtime.Collection("execution_projects")
	if result, err := project.UpdateByID(t.Context(), myMongoFixtureProject,
		bson.D{{Key: "$set", Value: bson.D{{Key: "owner_user_id", Value: historicalMRFixtureMember}}}}); err != nil || result.MatchedCount != 1 {
		t.Fatal("authorized project writer could not change current ownership")
	}
	request(http.MethodGet, path+query, owner, http.StatusForbidden)
	read(member, window)

	const classification = "frozen-history-test-domain"
	domains := runtime.Collection("execution_business_domains")
	if _, err := domains.InsertOne(t.Context(), bson.D{
		{Key: "_id", Value: classification}, {Key: "name", Value: "Frozen history fixture"},
		{Key: "active", Value: true}, {Key: "viewer_ids", Value: bson.A{myMongoFixtureUser}},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := project.UpdateByID(t.Context(), myMongoFixtureProject,
		bson.D{{Key: "$set", Value: bson.D{{Key: "business_domain_id", Value: classification}}}}); err != nil {
		t.Fatal(err)
	}
	read(owner, window)
	request(http.MethodGet, path+query, member, http.StatusForbidden)
	if _, err := domains.UpdateByID(t.Context(), classification,
		bson.D{{Key: "$set", Value: bson.D{{Key: "viewer_ids", Value: bson.A{historicalMRFixtureMember}}}}}); err != nil {
		t.Fatal(err)
	}
	request(http.MethodGet, path+query, owner, http.StatusForbidden)
	read(member, window)

	if mode == "populated" {
		setMongoOriginalDeliveryRepositoryName(t, f, "historical report repository drift")
		body := request(http.MethodGet, path+query, member, http.StatusServiceUnavailable)
		if !bytes.Contains(body, []byte("business_report_history_unavailable")) || bytes.Contains(body, []byte("mergedMrs")) {
			t.Fatal("repository drift returned partial historical data")
		}
		setMongoOriginalDeliveryRepositoryName(t, f, mongoOriginalDeliveryFixtureName)
		native := f.admin.Collection("execution_mr_delivery_states")
		key := bson.D{{Key: "project", Value: "gitlab:reviews.example.test/team/rollback"}, {Key: "iid", Value: 7}}
		if _, err := native.InsertOne(t.Context(), bson.D{{Key: "_id", Value: key}}); err != nil {
			t.Fatal(err)
		}
		request(http.MethodGet, path+query, member, http.StatusServiceUnavailable)
		if _, err := native.DeleteOne(t.Context(), bson.D{{Key: "_id", Value: key}}); err != nil {
			t.Fatal(err)
		}
		read(member, window)
	}
	f.assertSourceFrozen(t)
}

func seedMongoHistoricalMRReportAccess(t *testing.T, f mysqlMongoHandoffFixture, populated bool) {
	t.Helper()
	const login = "history-report-member"
	mysqlExecFixture(t, f.sourceAdmin, "INSERT INTO users (id,login_name) VALUES (?,?)", historicalMRFixtureMember, login)
	mysqlExecFixture(t, f.sourceAdmin, "INSERT INTO project_members (project_id,user_id,role) VALUES (?,?,'member')",
		myMongoFixtureProject, historicalMRFixtureMember)
	if _, err := f.admin.Collection("execution_accounts").InsertOne(t.Context(), bson.D{
		{Key: "_id", Value: historicalMRFixtureMember}, {Key: "canonical_login", Value: login}, {Key: "login_name", Value: login},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.admin.Collection("execution_projects").UpdateByID(t.Context(), myMongoFixtureProject, bson.D{
		{Key: "$inc", Value: bson.D{{Key: "member_count", Value: 1}}},
		{Key: "$push", Value: bson.D{{Key: "members", Value: bson.D{{Key: "user_id", Value: historicalMRFixtureMember}, {Key: "role", Value: "member"}}}}},
	}); err != nil {
		t.Fatal(err)
	}
	if populated {
		mysqlExecFixture(t, f.sourceAdmin, "UPDATE mr_delivery_states SET state='merged' WHERE mr_iid=8")
	}
}

func historicalMRFixtureCommand(t *testing.T, ctx context.Context, f mysqlMongoHandoffFixture, role, uri, authority, secret string) *exec.Cmd {
	t.Helper()
	cmd := exec.CommandContext(ctx, f.client.binary, "-db-driver=mongodb", "-role="+role, "-addr=127.0.0.1:0")
	cmd.Dir = f.client.workdir
	cmd.Env = []string{
		"MANTIS_EXECUTION_MONGODB_DATABASE=" + f.intent.Candidate.Database,
		mongoHistoricalReportURIEnv + "=" + uri,
		mongoRuntimeJournalEnv + "=" + f.intent.Candidate.JournalDatabase,
		mongoRuntimeCandidateEnv + "=" + f.intent.Candidate.IdentitySHA256,
		mongoRuntimeAuthorizationEnv + "=" + authority,
		"AGENTFLOW_SESSION_SECRET=" + secret,
	}
	return cmd
}

func startHistoricalMRFixtureAPI(t *testing.T, f mysqlMongoHandoffFixture, authority, secret string) string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cmd := historicalMRFixtureCommand(t, ctx, f, "api", f.client.reader, authority, secret)
	return startHistoricalReportFixtureAPI(t, cmd, cancel, "historical MR API listening on ", f.client.reader, secret)
}

func startHistoricalReportFixtureAPI(t *testing.T, cmd *exec.Cmd, cancel context.CancelFunc, ready string, credentials ...string) string {
	t.Helper()
	address, _ := startStoppableHistoricalReportFixtureAPI(t, cmd, cancel, ready, credentials...)
	return address
}

func startStoppableHistoricalReportFixtureAPI(t *testing.T, cmd *exec.Cmd, cancel context.CancelFunc, ready string, credentials ...string) (string, func()) {
	t.Helper()
	// Testing cancels t.Context before running cleanup callbacks. The service
	// must still receive SIGTERM and exit through its HTTP shutdown path.
	cmd.Cancel = nil
	stderr, err := cmd.StderrPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	address := make(chan string, 1)
	var output bytes.Buffer
	finished := make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(io.TeeReader(stderr, &output))
		for scanner.Scan() {
			if _, observed, ok := strings.Cut(scanner.Text(), ready); ok {
				address <- observed
			}
		}
		finished <- cmd.Wait()
	}()
	stop := sync.OnceFunc(func() {
		defer cancel()
		select {
		case err := <-finished:
			checkMongoHandoffWorkerOutput(t, output.Bytes(), credentials...)
			t.Errorf("historical report API exited before shutdown: %v", err)
			return
		default:
		}
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
			_ = cmd.Process.Kill()
			<-finished
			checkMongoHandoffWorkerOutput(t, output.Bytes(), credentials...)
			t.Errorf("signal historical report API for shutdown: %v", err)
			return
		}
		select {
		case err := <-finished:
			if err != nil {
				t.Errorf("historical report API did not exit cleanly: %v", err)
			}
		case <-time.After(12 * time.Second):
			_ = cmd.Process.Kill()
			<-finished
			t.Error("historical report API did not finish its SIGTERM shutdown")
		}
		checkMongoHandoffWorkerOutput(t, output.Bytes(), credentials...)
	})
	t.Cleanup(stop)
	select {
	case observed := <-address:
		return "http://" + observed, stop
	case err := <-finished:
		finished <- err
		checkMongoHandoffWorkerOutput(t, output.Bytes(), credentials...)
		t.Fatalf("historical report API did not bind its listener: %v (%s)", err, output.Bytes())
	case <-time.After(time.Minute):
		t.Fatal("historical report API did not publish readiness")
	case <-t.Context().Done():
		t.Fatal("historical report API setup exceeded the fixture context")
	}
	return "", stop
}
