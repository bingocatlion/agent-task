// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const (
	myScyllaFixtureProject  = "mysql-scylla-original-project"
	myScyllaFixtureWorkflow = "mysql-scylla-original-workflow"
	myScyllaFixtureRun      = "run-1727946487654321000"
	myScyllaFixtureIssue    = "mysql-scylla-original-issue"
	myScyllaFixtureActor    = "mysql-scylla-original-actor"
	myScyllaFixtureUser     = int64(9007199254740881)
)

func TestMySQLScyllaProjectMigrationOffline(t *testing.T) {
	settings := []string{"SOURCE_ADMIN_DSN", "SOURCE_READER_DSN", "HOST", "PORT", "DATACENTER", "SERVER_NAME", "CA_FILE",
		"KEYSPACE", "ADMIN_USERNAME", "ADMIN_PASSWORD", "STAGE_USERNAME", "STAGE_PASSWORD", "VERIFY_USERNAME", "VERIFY_PASSWORD"}
	config := make(map[string]string, len(settings))
	for _, name := range settings {
		if value := os.Getenv(scyllaMigrationFixturePrefix + name); value != "" {
			config[name] = value
		}
	}
	if len(config) == 0 {
		if os.Getenv(scyllaMigrationFixturePrefix+"CLI") != "" || os.Getenv(scyllaMigrationFixturePrefix+"MAKE_ROOT") != "" {
			t.Fatal("set the disposable MySQL and ScyllaDB fixture values for the native CLI or Make checks")
		}
		t.Skip("requires disposable loopback MySQL and authenticated TLS ScyllaDB fixtures")
	}
	host, ipErr := netip.ParseAddr(config["HOST"])
	port, portErr := strconv.Atoi(config["PORT"])
	if len(config) != len(settings) || ipErr != nil || !host.IsLoopback() || portErr != nil || port <= 0 ||
		!strings.HasPrefix(config["KEYSPACE"], "mantis_test_") {
		t.Fatal("set every two-store fixture value, a loopback host and a dedicated mantis_test_ candidate keyspace")
	}
	ctx := t.Context()
	srcAdmin := guardedBatchMySQL(t, config["SOURCE_ADMIN_DSN"])
	srcReader := guardedBatchMySQL(t, config["SOURCE_READER_DSN"])
	checkMySQLMongoSourceFixture(t, srcAdmin, srcReader)
	if err := (executionDatabase{driver: "mysql", mysql: config["SOURCE_ADMIN_DSN"]}).administer(ctx, "init", io.Discard); err != nil {
		t.Fatal(err)
	}
	scyllaConfig := scylladb.ConnectionConfig{Hosts: []string{config["HOST"]}, Port: port, DataCenter: config["DATACENTER"],
		Keyspace: config["KEYSPACE"], Username: config["ADMIN_USERNAME"], Password: config["ADMIN_PASSWORD"],
		CAFile: config["CA_FILE"], ServerName: config["SERVER_NAME"]}
	admin, err := scylladb.OpenConnection(ctx, scyllaConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	start, err := scylladb.AuditCatalog(ctx, admin, scyllaConfig.Keyspace)
	if err != nil || start.Version != 0 {
		t.Fatalf("fixture must start from an empty isolated candidate: %+v %v", start, err)
	}
	if _, err := scylladb.ApplyCatalog(ctx, admin, scyllaConfig.Keyspace, true); err != nil {
		t.Fatal(err)
	}
	candidate := scylladb.MySQLScyllaCandidate{Administrator: scyllaConfig, Stager: config["STAGE_USERNAME"], Reader: config["VERIFY_USERNAME"]}
	artifact := seedMySQLScyllaProjectFixture(t, srcAdmin, admin, candidate)
	reportHistory := os.Getenv(scyllaMigrationFixturePrefix+"REPORT_HISTORY") == "1"
	if reportHistory {
		seedMySQLScyllaReportHistory(t, srcAdmin)
	}
	candidateID, err := scylladb.IdentifyMySQLScyllaCandidate(ctx, candidate)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, srcReader, myScyllaFixtureProject,
		scylladb.MySQLScyllaReportExportHistory(reportHistory))
	if err != nil || plan.OriginalRunID != myScyllaFixtureRun || plan.Counts.PresentDispatches != 1 ||
		plan.Counts.SealedDispatches != 1 || plan.Counts.DeletedDispatches != 1 || plan.Counts.Events != 3 ||
		plan.Counts.Logs != 1 || plan.Counts.Telemetry != 1 || plan.Counts.Artifacts != 2 {
		t.Fatalf("unexpected original export proof: %+v %v", plan, err)
	}
	if reportHistory && (plan.MRHistoryVersion != executionstorage.MySQLMongoMRRepositoryAnchorsVersion ||
		plan.InsightHistoryVersion != executionstorage.MySQLMongoInsightHistoryVersion ||
		plan.IssueRosterVersion != executionstorage.MySQLMongoIssueReportHistoryVersion || plan.Counts.MRHistoryRows != 1 ||
		plan.Counts.MRRepositoryAnchors != 1 || plan.Counts.InsightHistoryRows != 1 || plan.Counts.IssueRosterRows != 1) {
		t.Fatalf("missing original MySQL report evidence: %+v", plan)
	}
	intent := scylladb.MySQLScyllaProjectMigration{BatchID: "scylla-offline-test", ProjectID: plan.ProjectID,
		SourceIdentitySHA256: plan.SourceIdentitySHA256, SourceSHA256: plan.SourceSHA256, TargetIdentitySHA256: candidateID, ReportHistory: reportHistory}
	cli := newMySQLScyllaFixtureCLI(t, config)
	if cli != nil {
		cli.assertPlanAndIdentity(t, plan, intent)
	}
	openSource := func(ctx context.Context) (*sql.DB, error) {
		return executionstorage.ConnectMySQL(ctx, config["SOURCE_READER_DSN"], false)
	}
	stage := func(request scylladb.MySQLScyllaProjectMigration, opener func(context.Context) (*sql.DB, error)) (scylladb.MySQLScyllaProjectReceipt, []byte, error) {
		if cli != nil {
			attempt, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			source := ""
			if opener != nil {
				source = cli.source
			}
			return cli.receipt(attempt, migrationScyllaStageAction, request, source)
		}
		receipt, err := scylladb.StageMySQLScyllaProject(ctx, candidate, config["STAGE_PASSWORD"], request, opener)
		return receipt, nil, err
	}
	verify := func(request scylladb.MySQLScyllaProjectMigration) (scylladb.MySQLScyllaProjectReceipt, error) {
		if cli != nil {
			attempt, cancel := context.WithTimeout(ctx, 45*time.Second)
			defer cancel()
			receipt, _, err := cli.receipt(attempt, migrationScyllaVerifyAction, request, scyllaMigrationInvalidFixtureSecret)
			return receipt, err
		}
		return scylladb.VerifyMySQLScyllaProject(ctx, candidate, config["VERIFY_PASSWORD"], request)
	}
	if result, _, err := stage(intent, openSource); err == nil || result.Kind != "" {
		t.Fatalf("unfrozen source returned a stage receipt: %+v %v", result, err)
	}
	mysqlExecFixture(t, srcAdmin, "SET PERSIST super_read_only = ON")
	t.Cleanup(func() {
		mysqlExecFixture(t, srcAdmin, "RESET PERSIST IF EXISTS super_read_only")
		mysqlExecFixture(t, srcAdmin, "SET GLOBAL super_read_only = OFF")
		mysqlExecFixture(t, srcAdmin, "SET GLOBAL read_only = OFF")
	})
	if _, err := srcAdmin.ExecContext(ctx, "UPDATE projects SET owner_user_id = 2 WHERE id = ?", myScyllaFixtureProject); err == nil {
		t.Fatal("original MySQL allowed writes after the persisted freeze")
	}
	bad := intent
	bad.SourceSHA256 = strings.Repeat("2", 64)
	if result, _, err := stage(bad, openSource); err == nil || result.Kind != "" {
		t.Fatalf("incorrect source digest returned a stage receipt: %+v %v", result, err)
	}
	bad = intent
	bad.TargetIdentitySHA256 = strings.Repeat("2", 64)
	if result, _, err := stage(bad, nil); err == nil || !strings.Contains(err.Error(), "identity differs") || result.Kind != "" {
		t.Fatalf("incorrect target identity reached the source: %+v %v", result, err)
	}
	if result, err := verify(intent); err == nil || result.Kind != "" {
		t.Fatalf("verification exposed an unpublished batch: %+v %v", result, err)
	}
	competing := intent
	competing.BatchID += "-competing"
	type outcome struct {
		intent  scylladb.MySQLScyllaProjectMigration
		receipt scylladb.MySQLScyllaProjectReceipt
		rawJSON []byte
		err     error
	}
	attempts := make(chan outcome, 2)
	for _, request := range []scylladb.MySQLScyllaProjectMigration{intent, competing} {
		go func() {
			receipt, rawJSON, err := stage(request, openSource)
			attempts <- outcome{intent: request, receipt: receipt, rawJSON: rawJSON, err: err}
		}()
	}
	first, second := <-attempts, <-attempts
	if first.err != nil {
		first, second = second, first
	}
	intent, receipt := first.intent, first.receipt
	if first.err != nil || receipt.Kind != "mysql-scylladb-project-stage" || receipt.OriginalRunID != myScyllaFixtureRun ||
		receipt.TargetWriteAuthorized || receipt.Counts != plan.Counts || second.err == nil || second.receipt.Kind != "" {
		t.Fatalf("exactly one offline stage must commit: batch %s (%q, %v), batch %s (%q, %v)",
			first.intent.BatchID, first.receipt.Kind, first.err, second.intent.BatchID, second.receipt.Kind, second.err)
	}
	if replay, _, err := stage(intent, nil); err != nil || replay != receipt {
		t.Fatalf("source-free replay changed the original receipt: %+v %v", replay, err)
	}
	if verified, err := verify(intent); err != nil || verified != receipt {
		t.Fatalf("independent verification changed the original receipt: %+v %v", verified, err)
	}
	if reportHistory {
		withoutHistory := intent
		withoutHistory.ReportHistory = false
		if result, err := verify(withoutHistory); err == nil || result.Kind != "" {
			t.Fatalf("verification accepted a changed archive profile: %+v %v", result, err)
		}
	}
	if cli != nil {
		cli.assertExactReplay(t, intent, first.rawJSON)
		cli.assertRuntimeBlocked(t)
	}
	reader := scyllaConfig
	reader.Username, reader.Password = candidate.Reader, config["VERIFY_PASSWORD"]
	session, err := scylladb.OpenConnection(ctx, reader)
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	if err := scylladb.RequireMySQLScyllaRuntimeAllowed(ctx, session, reader.Keyspace); err == nil {
		t.Fatal("published offline candidate would allow ordinary runtime startup")
	}
	table := fmt.Sprintf("%q.mantis_execution_mysql_stage_rows", reader.Keyspace)
	query := "UPDATE " + table + " SET data=? WHERE batch_id=? AND kind='log' AND position=3"
	var storedBatch gocql.UUID
	publications := fmt.Sprintf("%q.mantis_execution_mysql_run_publications", reader.Keyspace)
	if err := admin.QueryWithContext(ctx, "SELECT batch_id FROM "+publications+" WHERE project_id=?", intent.ProjectID).Scan(&storedBatch); err != nil {
		t.Fatal(err)
	}
	if err := session.QueryWithContext(ctx, query, []byte("denied"), storedBatch).Exec(); err == nil {
		t.Fatal("independent verification login can overwrite offline proof")
	}
	checkMySQLScyllaFixtureNormalReads(t, session, reader.Keyspace, artifact)
	var original []byte
	readQuery := "SELECT data FROM " + table + " WHERE batch_id=? AND kind='log' AND position=3"
	if err := admin.QueryWithContext(ctx, readQuery, storedBatch).Scan(&original); err != nil {
		t.Fatal(err)
	}
	changed := bytes.Replace(original, []byte("frozen log body"), []byte("forged log body"), 1)
	if len(changed) != len(original) || bytes.Equal(changed, original) {
		t.Fatal("fixture did not change the body without changing its length")
	}
	if err := admin.QueryWithContext(ctx, query, changed, storedBatch).Exec(); err != nil {
		t.Fatal(err)
	}
	if result, err := verify(intent); err == nil || result.Kind != "" {
		t.Fatalf("target log alteration passed read-only verification: %+v %v", result, err)
	}
	if err := admin.QueryWithContext(ctx, query, original, storedBatch).Exec(); err != nil {
		t.Fatal(err)
	}
	if verified, err := verify(intent); err != nil || verified != receipt {
		t.Fatalf("restoring original bytes did not restore verification: %+v %v", verified, err)
	}
	if reportHistory {
		position := receipt.ProofRowCount - 1
		where := " WHERE batch_id=? AND kind='proof' AND position=?"
		var footer []byte
		var footerDigest string
		if err := admin.QueryWithContext(ctx, "SELECT data,digest FROM "+table+where, storedBatch, position).Scan(&footer, &footerDigest); err != nil {
			t.Fatal(err)
		}
		changedFooter := bytes.Replace(footer, []byte("source-project-current-issue-report-evidence"), []byte("different-project-issue-report-evidence"), 1)
		if bytes.Equal(changedFooter, footer) {
			t.Fatal("missing the original Issue report coverage footer")
		}
		update := "UPDATE " + table + " SET data=?,digest=?" + where
		if err := admin.QueryWithContext(ctx, update, changedFooter, fmt.Sprintf("%x", sha256.Sum256(changedFooter)), storedBatch, position).Exec(); err != nil {
			t.Fatal(err)
		}
		if result, err := verify(intent); err == nil || result.Kind != "" {
			t.Fatalf("forged archived footer with a matching row digest passed read-only verification: %+v %v", result, err)
		}
		if err := admin.QueryWithContext(ctx, update, footer, footerDigest, storedBatch, position).Exec(); err != nil {
			t.Fatal(err)
		}
		if verified, err := verify(intent); err != nil || verified != receipt {
			t.Fatalf("restoring the original archive footer did not restore verification: %+v %v", verified, err)
		}
		t.Log("SCYLLA_REPORT_HISTORY verified original Issue, MR repository anchor and Insight rows through source-free CLI and Make replay")
	}
}

func seedMySQLScyllaReportHistory(t *testing.T, source *sql.DB) {
	t.Helper()
	const repository = "scylla-report-history-repository"
	const remote = "https://reviews.example.test/team/code"
	const key = "gitlab:reviews.example.test/team/code"
	const review = remote + "/-/merge_requests/7"
	mysqlExecFixture(t, source, `INSERT INTO repositories (id,project_id,name,payload)
		VALUES (?,?,'Original code',JSON_OBJECT('id',?,'projectId',?,'name','Original code','provider','https','cloneUrl',?,'webUrl',?))`,
		repository, myScyllaFixtureProject, repository, myScyllaFixtureProject, remote+".git", remote)
	mysqlExecFixture(t, source, `UPDATE issues SET payload=JSON_SET(payload,'$.id',id,'$.projectId',project_id,
		'$.deliveryMrs',JSON_ARRAY(JSON_OBJECT('project',?,'iid',7,'repositoryId',?,'url',?))) WHERE id=?`,
		key, repository, review, myScyllaFixtureIssue)
	mysqlExecFixture(t, source, `INSERT INTO mr_delivery_states (mr_project,mr_iid,issue_id,mr_url,state,target_branch,merged_at)
		VALUES (?,7,?,?,'merged','main','2026-10-03 09:01:02.345')`, key, myScyllaFixtureIssue, review)
	seedMySQLMongoHandoffInsight(t, source, myScyllaFixtureProject)
}

func seedMySQLScyllaProjectFixture(t *testing.T, source *sql.DB, scylla *gocql.Session, candidate scylladb.MySQLScyllaCandidate) []byte {
	t.Helper()
	ctx := t.Context()
	const date = "2026-10-03 09:08:07.654"
	now := time.Date(2026, 10, 3, 9, 8, 7, 654000000, time.UTC)
	project := fmt.Sprintf(`{"id":%q,"workflowId":%q}`, myScyllaFixtureProject, myScyllaFixtureWorkflow)
	workflow := fmt.Sprintf(`{"id":%q,"projectId":%q,"version":1,"revision":1,"status":"published","nodes":[{"id":"review","type":"approval"}]}`,
		myScyllaFixtureWorkflow, myScyllaFixtureProject)
	head := strings.ReplaceAll(strings.ReplaceAll(workflow, `"version":1`, `"version":2`), `"revision":1`, `"revision":2`)
	scope := fmt.Sprintf(`{"projectId":%q,"issueId":%q,"runId":%q,"responsibleUserId":%d}`, myScyllaFixtureProject,
		myScyllaFixtureIssue, myScyllaFixtureRun, myScyllaFixtureUser)
	my := func(query string, args ...any) { mysqlExecFixture(t, source, query, args...) }
	my("INSERT INTO users (id,login_name) VALUES (?,?)", myScyllaFixtureUser, myScyllaFixtureActor)
	my("INSERT INTO projects (id,owner_user_id,payload) VALUES (?,?,?)", myScyllaFixtureProject, myScyllaFixtureUser, project)
	my("INSERT INTO project_members (project_id,user_id,role) VALUES (?,?,'member')", myScyllaFixtureProject, myScyllaFixtureUser)
	my("INSERT INTO issues (id,project_id,payload) VALUES (?,?,'{}')", myScyllaFixtureIssue, myScyllaFixtureProject)
	my("INSERT INTO workflows (id,version,revision,status,payload) VALUES (?,2,2,'published',?)", myScyllaFixtureWorkflow, head)
	revision := fmt.Sprintf(`{"id":"mysql-original-revision","kind":"workflow","entityId":%q,"version":1,"revision":1,"payload":%s}`, myScyllaFixtureWorkflow, workflow)
	my("INSERT INTO definition_revisions (id,kind,entity_id,version,revision,payload,created_at) VALUES ('mysql-original-revision','workflow',?,1,1,?,?)",
		myScyllaFixtureWorkflow, revision, date)
	my(`INSERT INTO runs (id,workflow_id,status,admission_state,revision,snapshot,execution_context,log_sequence,telemetry_sequence,created_at,updated_at)
		VALUES (?,?,'succeeded','released',5,?,?,31,13,?,?)`, myScyllaFixtureRun, myScyllaFixtureWorkflow, workflow, scope, date, date)
	node := fmt.Sprintf(`{"nodeId":"review","status":"succeeded","attempt":2,"approval":{"userId":%d,"login":%q,"attempt":2,"reworkCount":1}}`,
		myScyllaFixtureUser, myScyllaFixtureActor)
	my("INSERT INTO run_nodes (run_id,node_id,status,attempt,payload) VALUES (?,'review','succeeded',2,?)", myScyllaFixtureRun, node)
	approval := fmt.Sprintf(`{"id":"approval","runId":%q,"nodeId":"review","type":"gate.approved","message":"approved","timestamp":"2026-10-03T09:08:07.654321Z"}`, myScyllaFixtureRun)
	my(`INSERT INTO run_events (run_id,seq,event_id,node_id,type,message,payload,ts) VALUES
		(?,0,'sql-null','review','run.started','',NULL,?),
		(?,2,'json-null','review','run.observed','','null',?),
		(?,6,'approval','review','gate.approved','approved',?,?)`, myScyllaFixtureRun, date,
		myScyllaFixtureRun, date, myScyllaFixtureRun, approval, date)
	my("INSERT INTO run_logs (run_id,seq,payload) VALUES (?,3,?)", myScyllaFixtureRun,
		fmt.Sprintf(`{"id":"original-log","sequence":3,"body":"frozen log body","context":{"runId":%q,"nodeId":"review"}}`, myScyllaFixtureRun))
	my("INSERT INTO run_telemetry (run_id,seq,payload) VALUES (?,9,?)", myScyllaFixtureRun,
		fmt.Sprintf(`{"id":"original-telemetry","runId":%q,"sequence":9,"nodeId":"review","category":"verification","phase":"finish","name":"gate.approved","source":{"adapter":"runner"}}`, myScyllaFixtureRun))
	my("INSERT INTO run_artifacts (id,run_id,node_id,attempt,name,path,media_type,blob_id,content) VALUES ('inline',?,'review',2,'note','note.txt','text/plain','',NULL)", myScyllaFixtureRun)
	first := bytes.Repeat([]byte{0x00, 0xf8, 0xff, 0x24}, runstore.ArtifactChunkBytes/4)
	last := []byte{0xfd, 0x00, 0xca}
	body := append(first, last...)
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	my("INSERT INTO run_artifact_blobs (run_id,id,size,digest) VALUES (?,'original-blob',?,?)", myScyllaFixtureRun, len(body), digest)
	my("INSERT INTO run_artifact_blob_chunks (run_id,blob_id,sequence,data) VALUES (?,'original-blob',0,?),(?,'original-blob',1,?)",
		myScyllaFixtureRun, first, myScyllaFixtureRun, last)
	my(`INSERT INTO run_artifacts (id,run_id,node_id,attempt,name,path,media_type,size_bytes,sha256,blob_id,content)
		VALUES ('binary',?,'review',2,'binary','original.bin','application/octet-stream',?,?,'original-blob','')`, myScyllaFixtureRun, len(body), digest)
	my(`INSERT INTO run_dispatch_keys (project_id,dispatch_key,fingerprint,run_id,created_at)
		VALUES (?,'original-key',?,?,?),(?,'sealed-key','','',?),(?,'deleted-key',?,'run-original-deleted',?)`,
		myScyllaFixtureProject, strings.Repeat("e", 64), myScyllaFixtureRun, date, myScyllaFixtureProject, date,
		myScyllaFixtureProject, strings.Repeat("d", 64), date)

	cql := func(statement string, args ...any) {
		t.Helper()
		if err := scylla.QueryWithContext(ctx, statement, args...).Exec(); err != nil {
			t.Fatal(err)
		}
	}
	keyspace := fmt.Sprintf("%q", candidate.Administrator.Keyspace)
	for _, role := range []string{candidate.Stager, candidate.Reader} {
		cql("GRANT SELECT ON KEYSPACE " + keyspace + " TO " + fmt.Sprintf("%q", role))
	}
	for _, table := range []string{"mysql_stage_claim", "mysql_stage_rows", "run_commands", "mysql_run_aliases", "mysql_run_publications",
		"run_index", "run_index_buckets", "artifact_blobs", "artifact_chunks"} {
		cql("GRANT MODIFY ON TABLE " + keyspace + ".mantis_execution_" + table + " TO " + fmt.Sprintf("%q", candidate.Stager))
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		t.Fatal(err)
	}
	profile := fmt.Sprintf(`{"LoginName":%q,"CreatedAt":%q,"UpdatedAt":%q}`, myScyllaFixtureActor, now.Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
	cql("INSERT INTO "+keyspace+".mantis_execution_accounts "+
		"(account_id,canonical_login,account_kind,account_state,account_version,account_nonce,operation_id,profile) VALUES (?,?,'provider','active',1,?,?,?)",
		myScyllaFixtureUser, myScyllaFixtureActor, op, op, []byte(profile))
	cql("INSERT INTO "+keyspace+".mantis_execution_projects "+
		"(project_id,owner_user_id,members,roster_version,project_version,operation_id,created_at,updated_at,settings) VALUES (?,?,?,1,1,?,?,?,?)",
		myScyllaFixtureProject, myScyllaFixtureUser, []byte(fmt.Sprintf(`[{"userId":%d,"role":"member"}]`, myScyllaFixtureUser)), op, now, now, []byte(project))
	for _, row := range []struct {
		key, revision int
		payload       string
	}{{0, 2, head}, {1, 1, workflow}} {
		cql("INSERT INTO "+keyspace+".mantis_execution_workflows "+
			"(workflow_id,generic,revision_key,row_version,generation,revision,project_id,deleted,operation_id,updated_ns,payload) VALUES (?,false,?,1,1,?,?,false,?,?,?)",
			myScyllaFixtureWorkflow, row.key, row.revision, myScyllaFixtureProject, op, now.UnixNano(), []byte(row.payload))
	}
	issue := fmt.Sprintf(`{"id":%q,"projectId":%q,"number":1}`, myScyllaFixtureIssue, myScyllaFixtureProject)
	cql("INSERT INTO "+keyspace+".mantis_execution_issues "+
		"(issue_id,kind,entry_id,project_id,issue_number,revision,operation_id,payload) VALUES (?,0,'',?,1,1,?,?)",
		myScyllaFixtureIssue, myScyllaFixtureProject, op, []byte(issue))
	return body
}

func checkMySQLScyllaFixtureNormalReads(t *testing.T, session *gocql.Session, keyspace string, artifact []byte) {
	t.Helper()
	ctx := t.Context()
	core, err := openScyllaRunStores(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runs, err := scylladb.OpenExecutionRunHTTPRepo(core.runs, core.artifacts, core.tasks)
	if err != nil {
		t.Fatal(err)
	}
	run, err := runs.RunForDispatch(myScyllaFixtureProject, "original-key", strings.Repeat("e", 64))
	if err != nil || run.ID != myScyllaFixtureRun || len(run.Events) != 3 || run.Events[2].Timestamp.Nanosecond() != 654321000 ||
		run.Nodes["review"] == nil || run.Nodes["review"].Approval == nil || run.Nodes["review"].Approval.UserID != myScyllaFixtureUser {
		t.Fatalf("native reconciliation lost original Run or audit bytes: %+v %v", run, err)
	}
	for key, expected := range map[string]error{"sealed-key": runstore.ErrRunDispatchSealed, "deleted-key": runstore.ErrRunDispatchDeleted} {
		if _, err := runs.RunForDispatch(myScyllaFixtureProject, key, ""); !errors.Is(err, expected) {
			t.Fatalf("original terminal key %q changed: %v", key, err)
		}
	}
	logs, err := runs.QueryRunLogs(myScyllaFixtureRun, "review", 0, 0, false, false, 20)
	if err != nil || logs.Sequence != 31 || len(logs.Logs) != 1 || logs.Logs[0].Sequence != 3 || logs.Logs[0].Body != "frozen log body" {
		t.Fatalf("original log page or high-water mark changed: %+v %v", logs, err)
	}
	observed, err := runs.QueryRunTelemetry(myScyllaFixtureRun, "review", "runner", 0, 0, false, false, 20)
	if err != nil || observed.Sequence != 13 || len(observed.Events) != 1 || observed.Events[0].ID != "original-telemetry" {
		t.Fatalf("original telemetry page changed: %+v %v", observed, err)
	}
	for id, body := range map[string][]byte{"binary": artifact, "inline": nil} {
		meta, content, err := runs.OpenArtifactContent(ctx, myScyllaFixtureRun, id)
		if err != nil {
			t.Fatalf("original artifact %q unavailable: %v", id, err)
		}
		actual, err := io.ReadAll(content)
		closeErr := content.Close()
		if err != nil || closeErr != nil || !bytes.Equal(actual, body) || meta.ID != id || meta.RunID != myScyllaFixtureRun {
			t.Fatalf("original artifact %q changed: %v", id, errors.Join(err, closeErr))
		}
	}
}
