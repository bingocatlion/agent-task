// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/auth"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"go.mongodb.org/mongo-driver/v2/bson"
)

const (
	unusedFrozenInsightFixtureSource = "insight-unused-source"
	usedFrozenInsightFixtureSource   = "insight-original-used-source"
)

func TestMySQLMongoFrozenInsightCoverageHTTP(t *testing.T) {
	mode := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_FROZEN_INSIGHT_HTTP")
	if mode == "" {
		t.Skip("requires fresh authenticated MySQL/MongoDB fixtures for each historical Insight case")
	}
	if mode != "empty" && mode != "populated" {
		t.Fatal("use empty or populated with a fresh dedicated fixture")
	}
	ctx := t.Context()
	source, reader, admin, _, candidateID, cli := prepareMySQLMongoHistoryOffline(t)
	seedMongoHistoricalMRReportAccess(t, mysqlMongoHandoffFixture{sourceAdmin: source, admin: admin}, false)
	populated := mode == "populated"
	var wantSources, wantExecutions int
	if populated {
		seedFrozenInsightFixture(t, source)
		wantSources, wantExecutions = 2, 1
	}
	project := myMongoFixtureProject
	const businessDomain = "frozen-insight-fixture-domain"
	domains := admin.Collection("execution_business_domains")
	if _, err := domains.InsertOne(ctx, bson.D{
		{Key: "_id", Value: businessDomain}, {Key: "name", Value: "Frozen Insight fixture"},
		{Key: "active", Value: true}, {Key: "viewer_ids", Value: bson.A{myMongoFixtureUser}},
	}); err != nil {
		t.Fatal("create the current reporting grant", err)
	}
	if updated, err := admin.Collection("execution_projects").UpdateByID(ctx, project,
		bson.D{{Key: "$set", Value: bson.D{{Key: "business_domain_id", Value: businessDomain}}}}); err != nil || updated.MatchedCount != 1 {
		t.Fatal("bind the project to the reporting grant before approving the archive", err)
	}
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, reader, project,
		executionstorage.MySQLMongoOfflineHistory{Insight: true})
	if err != nil || plan.Counts.InsightHistoryRows != wantExecutions {
		t.Fatalf("could not plan the original usage archive: %v", err)
	}
	intent := executionmongo.MySQLMongoProjectMigration{BatchID: "frozen-insight-http", ProjectID: project,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID}
	freeze := func() { mysqlExecFixture(t, source, "SET PERSIST super_read_only = ON") }
	thaw := func() {
		mysqlExecFixture(t, source, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, source, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, source, "SET GLOBAL read_only = OFF")
	}
	t.Cleanup(thaw)
	freeze()
	staged, err := cli.run(ctx, migrationMongoStageAction, intent, cli.source, "-"+mongoInsightHistoryFlag)
	if err != nil {
		t.Fatal(err)
	}
	if plain, err := cli.run(ctx, migrationMongoVerifyAction, intent, ""); err != nil || !bytes.Equal(staged, plain) {
		t.Fatalf("default historical verification receipt changed: %v", err)
	}
	flag := "-" + mongoFrozenInsightCoverageFlag
	preflight, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, flag)
	var receipt executionmongo.MySQLMongoFrozenInsightVerification
	if err != nil || json.Unmarshal(preflight, &receipt) != nil || receipt.Stage.SourceSHA256 != plan.SourceSHA256 ||
		receipt.Coverage.SourceCount != wantSources || receipt.Coverage.ExecutionCount != wantExecutions ||
		len(receipt.Coverage.SourceRosterSHA) != 64 || receipt.TargetWriteAuthorized {
		t.Fatalf("missing independent two-table census: %v", err)
	}
	if bytes.Contains(preflight, []byte(unusedFrozenInsightFixtureSource)) || bytes.Contains(preflight, []byte("payload-token-marker")) {
		t.Fatal("offline coverage receipt exposed original source metadata")
	}
	if replay, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, flag); err != nil || !bytes.Equal(replay, preflight) {
		t.Fatalf("exact preflight changed on replay: %v", err)
	}
	path := filepath.Join(t.TempDir(), "independent-coverage.json")
	if err := os.WriteFile(path, preflight, 0600); err != nil {
		t.Fatal(err)
	}
	proofSHA := sha256.Sum256(preflight)
	approvedSHA := hex.EncodeToString(proofSHA[:])
	exportFlag := "-" + mongoFrozenInsightExportFlag + "=" + path
	approvalFlag := "-" + mongoFrozenInsightExportSHAFlag + "="
	export := func(client *mysqlMongoMigrationFixtureCLI, sha string, request executionmongo.MySQLMongoProjectMigration) ([]byte, error) {
		return client.run(ctx, migrationMongoVerifyAction, request, client.source, exportFlag, approvalFlag+sha)
	}
	rejectExport := func(client *mysqlMongoMigrationFixtureCLI, sha string, request executionmongo.MySQLMongoProjectMigration, want string) {
		t.Helper()
		if body, err := export(client, sha, request); err == nil || len(body) != 0 || !strings.Contains(err.Error(), want) {
			t.Fatalf("frozen Insight identity export accepted a rejected condition %q: %v", want, err)
		}
	}
	raw, err := export(cli, approvedSHA, intent)
	var identities executionmongo.MySQLMongoFrozenInsightIdentityExport
	if err != nil || json.Unmarshal(raw, &identities) != nil || identities.Kind != "mysql-mongodb-frozen-insight-identities" ||
		identities.Version != 1 || identities.MySQLMongoProjectMigration != intent || identities.ApprovedCoverageSHA256 != approvedSHA ||
		identities.Coverage != receipt.Coverage || identities.TargetWriteAuthorized ||
		identities.Sources == nil || len(identities.Sources) != wantSources ||
		identities.Executions == nil || len(identities.Executions) != wantExecutions {
		t.Fatalf("frozen Insight identity export differs from approved coverage: %v", err)
	}
	if populated {
		hash := func(raw string) string {
			sum := sha256.Sum256([]byte(raw))
			return hex.EncodeToString(sum[:])
		}
		at := time.Date(2026, 10, 3, 9, 9, 10, 123000000, time.UTC)
		for idx, id := range []string{usedFrozenInsightFixtureSource, unusedFrozenInsightFixtureSource} {
			source := identities.Sources[idx]
			if source.ID != id || source.ExpiresAt == nil || !source.ExpiresAt.Equal(at) || source.RevokedAt != nil {
				t.Fatalf("missing exact original roster entry %d", idx)
			}
		}
		if identities.Executions[0] != (executionmongo.MySQLMongoFrozenInsightExecutionIdentity{
			SourceID: usedFrozenInsightFixtureSource, RecordID: "insight-execution-id", ExternalExecutionID: "original-external-event",
			RecordKey:    hash(usedFrozenInsightFixtureSource + "\x00" + "insight-execution-id"),
			ExecutionKey: hash(usedFrozenInsightFixtureSource + "\x00" + "original-external-event"),
		}) {
			t.Fatal("identity export did not preserve the original source-bound execution keys")
		}
	}
	for _, private := range []string{"name is not a mapping", "prefix", "fixture.example.test", "payload-token-marker",
		"original-workflow", "contentSha256", "inputTokens", "userMappings", "tokenHash"} {
		if bytes.Contains(raw, []byte(private)) {
			t.Fatal("identity export leaked non-identity source or execution fields")
		}
	}
	if replay, err := export(cli, approvedSHA, intent); err != nil || !bytes.Equal(replay, raw) {
		t.Fatalf("frozen Insight identities changed on replay: %v", err)
	}
	evidenceFlag := "-" + mongoFrozenInsightReplayEvidenceFlag
	readReplayEvidence := func(sha string) ([]byte, error) {
		return cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, exportFlag, approvalFlag+sha, evidenceFlag)
	}
	evidenceRaw, err := readReplayEvidence(approvedSHA)
	var replayEvidence executionmongo.MySQLMongoFrozenInsightIdentityExport
	if err != nil || json.Unmarshal(evidenceRaw, &replayEvidence) != nil || replayEvidence.Version != 2 ||
		replayEvidence.Executions == nil || len(replayEvidence.Executions) != wantExecutions || replayEvidence.TargetWriteAuthorized {
		t.Fatalf("could not export exact replay evidence for independently approved original coverage: %v", err)
	}
	for i, item := range replayEvidence.Executions {
		if parsed, err := hex.DecodeString(item.ReplayFactsSHA256); err != nil || len(parsed) != sha256.Size {
			t.Fatalf("missing deterministic fingerprint for original execution %d", i)
		}
		replayEvidence.Executions[i].ReplayFactsSHA256 = ""
	}
	replayEvidence.Version = 1
	var legacyReplay bytes.Buffer
	if err := writeExecutionMigrationReport(&legacyReplay, migrationMongoVerifyAction, replayEvidence); err != nil || !bytes.Equal(legacyReplay.Bytes(), raw) {
		t.Fatalf("v2 changed original roster or key evidence: %v", err)
	}
	if replay, err := readReplayEvidence(approvedSHA); err != nil || !bytes.Equal(replay, evidenceRaw) {
		t.Fatalf("frozen replay evidence was not deterministic: %v", err)
	}
	if reply, err := readReplayEvidence(strings.Repeat("a", 64)); err == nil || len(reply) != 0 {
		t.Fatal("frozen replay evidence accepted an unapproved coverage receipt")
	}
	rejectExport(cli, strings.Repeat("a", 64), intent, "differs from the approved SHA-256")
	wrongBatch := intent
	wrongBatch.BatchID = "different-frozen-insight"
	rejectExport(cli, approvedSHA, wrongBatch, "exact candidate and source batch")
	wrongReader := *cli
	wrongReader.reader = cli.stager
	rejectExport(&wrongReader, approvedSHA, intent, "exact dedicated operation login")
	secret := rand.Text()
	command := func(ctx context.Context, approvedSHA string) *exec.Cmd {
		cmd := exec.CommandContext(ctx, cli.binary, "-db-driver=mongodb", "-role=api", "-addr=127.0.0.1:0")
		cmd.Dir = cli.workdir
		cmd.Env = []string{
			"MANTIS_EXECUTION_MONGODB_DATABASE=" + cli.candidate.Database,
			mongoHistoricalReportURIEnv + "=" + cli.reader,
			mongoHistoricalInsightReceiptEnv + "=" + path,
			mongoHistoricalInsightSHAEnv + "=" + approvedSHA,
			mongoMigrationSourceEnv + "=" + cli.source,
			"AGENTFLOW_SESSION_SECRET=" + secret,
		}
		return cmd
	}
	badCtx, end := context.WithTimeout(ctx, 30*time.Second)
	rejected, err := command(badCtx, strings.Repeat("a", 64)).CombinedOutput()
	end()
	checkMongoHandoffWorkerOutput(t, rejected, cli.reader, cli.source, secret)
	if err == nil || !bytes.Contains(rejected, []byte("preflight differs from the approved SHA-256")) {
		t.Fatal("historical Insight server accepted the wrong preflight approval")
	}
	serverCtx, cancel := context.WithCancel(ctx)
	cmd := command(serverCtx, approvedSHA)
	base := startHistoricalReportFixtureAPI(t, cmd, cancel, "historical Insight API listening on ", cli.reader, cli.source, secret)
	signer := auth.NewClient(auth.Config{SessionSecret: secret})
	sign := func(id int64, login string) string {
		t.Helper()
		signed, err := signer.SignUser(&auth.User{ID: id, LoginName: login, IsPlatformAdmin: true, AuthTime: time.Now().UTC()})
		if err != nil {
			t.Fatal(err)
		}
		return signed
	}
	owner := sign(myMongoFixtureUser, "migration-member")
	member := sign(historicalMRFixtureMember, "history-report-member")
	const route = "/api/business-domain-report/historical-insight"
	query := "?projectId=" + project
	request := func(target, token string, status int) []byte {
		t.Helper()
		call, done := context.WithTimeout(ctx, 15*time.Second)
		defer done()
		req, err := http.NewRequestWithContext(call, http.MethodGet, base+target, nil)
		if err != nil {
			t.Fatal(err)
		}
		if token != "" {
			req.AddCookie(&http.Cookie{Name: "agentflow_user", Value: token})
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != status || res.Header.Get("Cache-Control") != "no-store" {
			t.Fatalf("frozen Insight HTTP returned %d, want %d (%v)", res.StatusCode, status, err)
		}
		return body
	}
	request(route+query, "", http.StatusUnauthorized)
	request(route+query, member, http.StatusForbidden)
	request(route+"?projectId=foreign-project", owner, http.StatusForbidden)
	request(route+query+"&projectId=foreign-project", owner, http.StatusBadRequest)
	window := "&from=2026-10-03T08:09:10.123Z&to=2026-10-03T08:09:10.123Z&timeZone=Pacific%2FHonolulu"
	read := func(window string, executions int, tokens int64) domain.BusinessHistoricalInsightReport {
		t.Helper()
		body := request(route+query+window, owner, http.StatusOK)
		for _, private := range []string{"insight-execution-id", unusedFrozenInsightFixtureSource, "payload-token-marker",
			"sourceRosterSha256", "credential"} {
			if bytes.Contains(body, []byte(private)) {
				t.Fatal("frozen Insight HTTP disclosed source-level evidence")
			}
		}
		var report domain.BusinessHistoricalInsightReport
		if err := json.Unmarshal(body, &report); err != nil || report.Scope != domain.FrozenSourceInsightReportScope ||
			report.ProjectID != project || report.SourceCount != wantSources || report.ExecutionCount != executions ||
			report.TotalTokens != tokens || report.Trend == nil || len(report.Trend) != executions {
			t.Fatalf("incorrect original-only usage totals: %+v %v", report, err)
		}
		return report
	}
	initial := read(window, wantExecutions, int64(wantExecutions)*14)
	if populated && initial.Trend[0] != (domain.BusinessHistoricalInsightPoint{Date: "2026-10-02", Executions: 1, Tokens: 14}) {
		t.Fatalf("wrong exact completion window or IANA trend: %+v", initial.Trend)
	}
	read("&from=2026-10-03T08:09:10.123000001Z", 0, 0)
	setViewer := func(viewer int64) {
		t.Helper()
		if updated, err := domains.UpdateByID(ctx, businessDomain,
			bson.D{{Key: "$set", Value: bson.D{{Key: "viewer_ids", Value: bson.A{viewer}}}}}); err != nil || updated.MatchedCount != 1 {
			t.Fatal("change only the current reporting grant", err)
		}
	}
	originalReport := request(route+query+window, owner, http.StatusOK)
	setViewer(historicalMRFixtureMember)
	if denied := request(route+query+window, owner, http.StatusForbidden); bytes.Contains(denied, []byte("totalTokens")) {
		t.Fatal("revoked viewer received historical usage totals")
	}
	if admitted := request(route+query+window, member, http.StatusOK); !bytes.Equal(admitted, originalReport) {
		t.Fatal("changing the current viewer altered the independently approved archive")
	}
	setViewer(myMongoFixtureUser)
	request(route+query+window, member, http.StatusForbidden)
	if restored := request(route+query+window, owner, http.StatusOK); !bytes.Equal(restored, originalReport) {
		t.Fatal("restoring the original grant did not recover the exact archived report")
	}
	if exact, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, flag); err != nil || !bytes.Equal(exact, preflight) {
		t.Fatalf("changing current viewer grants changed the independent frozen proof: %v", err)
	}
	for _, name := range []string{"execution_insight_sources", "execution_insight_executions"} {
		collection := admin.Collection(name)
		row := bson.D{{Key: "_id", Value: "foreign-native-row"}, {Key: "project_id", Value: "foreign-project"}}
		if _, err := collection.InsertOne(ctx, row); err != nil {
			t.Fatal(err)
		}
		rejectExport(cli, approvedSHA, intent, "empty native Insight sources and executions")
		body := request(route+query, owner, http.StatusServiceUnavailable)
		if !bytes.Contains(body, []byte("business_report_history_unavailable")) || bytes.Contains(body, []byte("totalTokens")) {
			t.Fatal("mixed native custody returned partial archive totals")
		}
		if _, err := collection.DeleteOne(ctx, bson.M{"_id": "foreign-native-row"}); err != nil {
			t.Fatal(err)
		}
	}
	if populated {
		thaw()
		mysqlExecFixture(t, source, `UPDATE insight_sources SET id = 'unused-replacement',
			payload = JSON_SET(payload, '$.id', 'unused-replacement') WHERE id = ?`, unusedFrozenInsightFixtureSource)
		freeze()
		rejectExport(cli, approvedSHA, intent, "differs from its independently approved coverage receipt")
		request(route+query, owner, http.StatusServiceUnavailable)
		thaw()
		mysqlExecFixture(t, source, `UPDATE insight_sources SET id = ?, payload = JSON_SET(payload, '$.id', ?) WHERE id = 'unused-replacement'`,
			unusedFrozenInsightFixtureSource, unusedFrozenInsightFixtureSource)
		freeze()
		read(window, wantExecutions, 14)
	}
	thaw()
	mysqlExecFixture(t, source, `INSERT INTO insight_sources (id,project_id,token_hash,payload)
		VALUES ('out-of-scope-insight-source','unrelated-sql-project',REPEAT('e',64),
			JSON_OBJECT('id','out-of-scope-insight-source','projectId','unrelated-sql-project'))`)
	freeze()
	rejectExport(cli, approvedSHA, intent, "out-of-scope original identities")
	if raw, err := cli.run(ctx, migrationMongoVerifyAction, intent, cli.source, flag); err == nil || len(raw) != 0 ||
		!strings.Contains(err.Error(), "out-of-scope original identities") {
		t.Fatalf("independent preflight accepted a foreign unused source: %v", err)
	}
	request(route+query, owner, http.StatusServiceUnavailable)
}

func seedFrozenInsightFixture(t *testing.T, source *sql.DB) {
	t.Helper()
	const usedSource = usedFrozenInsightFixtureSource
	project := myMongoFixtureProject
	at := time.Date(2026, 10, 3, 8, 9, 10, 123000000, time.UTC)
	hash := func(raw string) string {
		sum := sha256.Sum256([]byte(raw))
		return hex.EncodeToString(sum[:])
	}
	for _, id := range []string{usedSource, unusedFrozenInsightFixtureSource} {
		meta := domain.InsightSource{ID: id, ProjectID: project, Name: "name is not a mapping",
			ExpiresAt: at.Add(time.Hour), TokenPrefix: "prefix"}
		raw, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		mysqlExecFixture(t, source, `INSERT INTO insight_sources (id, project_id, token_hash, payload, expires_at)
			VALUES (?, ?, ?, ?, ?)`, id, project, hash("disposable-fixture-"+id), raw, meta.ExpiresAt)
	}
	value := domain.InsightExecution{ID: "insight-execution-id", ExternalExecutionID: "original-external-event", Type: "workflow_execution",
		Workflow: domain.InsightWorkflow{ID: "original-workflow", Name: "internal-ci"}, Status: "succeeded",
		URL: "https://fixture.example.test/details?secret=payload-token-marker", StartedAt: at.Add(-time.Minute), FinishedAt: at,
		Usage: []domain.InsightUsage{{Provider: "fixture", Model: "fixture", InputTokens: 9, OutputTokens: 5, CacheReadTokens: 3, CostStatus: "unknown"}}}
	payload, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	mysqlExecFixture(t, source, `INSERT INTO insight_executions
		(id,execution_key,source_id,project_id,user_id,payload,content_hash,finished_at,received_at)
		VALUES (?,?,?,?,0,?,?,?,?)`, hash(usedSource+"\x00"+value.ID), hash(usedSource+"\x00"+value.ExternalExecutionID),
		usedSource, project, payload, hash(string(payload)), at, at.Add(time.Millisecond))
}
