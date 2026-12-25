// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
)

const scyllaPostWriteAuditFixtureEnv = scyllaMigrationFixturePrefix + "POST_WRITE_AUDIT"

func (f mysqlScyllaHandoffFixture) testScyllaMySQLPostWriteAudit(t *testing.T, candidate reverseCandidateFixture,
	decision executionstorage.ScyllaMySQLReturnReceipt, terminal []byte, reader, runtime string,
	invoke func(string, bool, ...string) ([]byte, error),
) {
	t.Helper()
	ctx := t.Context()
	authorization := scyllaReverseReceiptDigest(terminal)
	flag := "-" + scyllaReturnVerifiedAuthorizationFlag + "=" + authorization
	alter := func(account, state string) {
		t.Helper()
		candidate.exec(t, "ALTER USER "+account+" ACCOUNT "+state)
	}
	freeze := func() {
		t.Helper()
		alter(runtime, "LOCK")
		alter(reader, "UNLOCK")
		candidate.exec(t, "SET PERSIST super_read_only=ON")
	}
	unfreeze := func() {
		t.Helper()
		candidate.exec(t, "RESET PERSIST IF EXISTS super_read_only")
		candidate.exec(t, "SET GLOBAL super_read_only=OFF")
		candidate.exec(t, "SET GLOBAL read_only=OFF")
	}

	alter(runtime, "LOCK")
	alter(reader, "UNLOCK")
	legacy, err := invoke(migrationScyllaReturnVerify, false)
	if decision.RuntimeWriterAuthorized {
		if err == nil || len(legacy) != 0 || !strings.Contains(err.Error(), "differs from the exact typed history") {
			t.Fatalf("legacy offline verification accepted the committed project write: %v", err)
		}
	} else if err != nil || !bytes.Equal(legacy, terminal) {
		t.Fatalf("legacy offline verification changed the immutable abort: %v", err)
	}
	candidate.exec(t, "GRANT FLUSH_TABLES ON *.* TO "+reader)
	candidate.exec(t, "GRANT SELECT ON performance_schema.persisted_variables TO "+reader)
	requireFailure := func(want string, flags ...string) {
		t.Helper()
		raw, err := invoke(migrationScyllaReturnPostWriteAudit, true, append([]string{flag}, flags...)...)
		if err == nil || len(raw) != 0 || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected readonly post-write audit to refuse %q with an empty report: %v", want, err)
		}
	}
	requireFailure("reader requires SELECT on performance_schema.replication_applier_status")
	candidate.exec(t, "GRANT SELECT ON performance_schema.replication_applier_status TO "+reader)
	requireFailure("candidate fence: migration-stage requires MySQL super_read_only")
	alter(runtime, "UNLOCK")
	requireFailure("ordinary accounts unlocked")
	freeze()
	candidate.exec(t, "SET PERSIST_ONLY super_read_only=OFF")
	requireFailure("candidate fence: migration cutover requires persisted MySQL super_read_only")
	candidate.exec(t, "SET PERSIST_ONLY super_read_only=ON")
	if !decision.RuntimeWriterAuthorized {
		requireFailure("exact committed authorized 056 receipt")
		return
	}
	requireFailure("exact committed authorized 056 receipt", "-"+scyllaReturnVerifiedAuthorizationFlag+"="+strings.Repeat("a", 64))
	var baseline sql.NullString
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT name FROM projects WHERE id=?", f.intent.Stage.ProjectID).Scan(&baseline); err != nil {
		t.Fatal(err)
	}
	read := func(expired int) ([]byte, executionstorage.ScyllaMySQLPostWriteAudit) {
		t.Helper()
		raw, err := invoke(migrationScyllaReturnPostWriteAudit, true, flag)
		var report executionstorage.ScyllaMySQLPostWriteAudit
		if err != nil || json.Unmarshal(raw, &report) != nil || report.Kind != "scylladb-mysql-post-write-audit" || report.Version != 1 ||
			report.Binding != decision.Binding || report.AuthorizationSHA256 != authorization || report.SourceBindingSHA256 != decision.SourceBindingSHA256 ||
			report.NativeSnapshotSHA256 != decision.NativeSnapshotSHA256 || report.CandidateTypedSHA256 == decision.Binding.Source.SourceSHA256 ||
			len(report.CandidateTypedSHA256) != 64 || len(report.AuditSHA256) != 64 || len(report.RunnerHistorySHA256) != 64 ||
			report.ExpiredWorkerHeartbeats != expired || len(report.ExpiredWorkerHeartbeatSHA256) != 64 ||
			!report.ProjectNameChanged || report.CandidateProjectName == nil || *report.CandidateProjectName != "Returned fixture project" ||
			(report.BaselineProjectName != nil) != baseline.Valid ||
			baseline.Valid && *report.BaselineProjectName != baseline.String {
			t.Fatalf("did not prove the exact committed project change and closed three-store state: %+v %v", report, err)
		}
		return raw, report
	}
	emptyRaw, empty := read(0) // the prior actual Worker process removed its heartbeat on SIGTERM
	if replay, _ := read(0); !bytes.Equal(replay, emptyRaw) {
		t.Fatal("after both source audits the same candidate snapshot produced a different report")
	}

	// A real change to the original persisted fence refuses a read report
	// even when the server's currently running super_read_only remains set.
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only=OFF")
	raw, err := invoke(migrationScyllaReturnPostWriteAudit, true, flag)
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only=ON")
	if err == nil || len(raw) != 0 || !strings.Contains(err.Error(), "persisted MySQL super_read_only") {
		t.Fatalf("post-write audit accepted a lost original durable MySQL fence: %v", err)
	}

	unfreeze()
	alter(reader, "LOCK")
	alter(runtime, "UNLOCK")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	store, err := repo.OpenMySQLExecutionForStartup(ctx, candidate.runtimeDSN, &executionstorage.MySQLReverseRuntimeIntent{
		ProcessRole: "worker", CandidateIdentitySHA256: decision.Binding.CandidateIdentitySHA256, AuthorizationSHA256: authorization})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	heartbeat := repo.EngineInstance{InstanceID: "worker-post-write-fixture", Role: "worker", WorkspaceHost: "post-write-fixture"}
	if err := store.HeartbeatEngineInstance(heartbeat, 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	store.Close()
	freeze()
	requireFailure("live or unsupported Worker heartbeat")

	unfreeze()
	alter(reader, "LOCK")
	alter(runtime, "UNLOCK")
	awaitReverseCandidateFixtureClients(t, candidate.admin)
	// Renew the same heartbeat with a short TTL through the normal store.
	// Leave it behind to exercise the stopped process's expired evidence.
	store, err = repo.OpenMySQLExecutionForStartup(ctx, candidate.runtimeDSN, &executionstorage.MySQLReverseRuntimeIntent{
		ProcessRole: "worker", CandidateIdentitySHA256: decision.Binding.CandidateIdentitySHA256, AuthorizationSHA256: authorization})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := store.HeartbeatEngineInstance(heartbeat, 500*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	store.Close()
	freeze()
	waitScyllaReverseRows(t, ctx, "the isolated Worker lease to expire", func() bool {
		var expired bool
		if err := candidate.admin.QueryRowContext(ctx, "SELECT lease_until <= UTC_TIMESTAMP(6) FROM engine_instances WHERE instance_id=?", heartbeat.InstanceID).
			Scan(&expired); err != nil {
			t.Fatal(err)
		}
		return expired
	})
	_, expired := read(1)
	if expired.CandidateTypedSHA256 != empty.CandidateTypedSHA256 || expired.ExpiredWorkerHeartbeatSHA256 == empty.ExpiredWorkerHeartbeatSHA256 {
		t.Fatal("expired heartbeat was discarded or misreported as a business data change")
	}

	unfreeze()
	mysqlExecFixture(t, candidate.admin, "UPDATE projects SET payload=JSON_SET(payload,'$.postWriteFixtureDrift','unsupported') WHERE id=?",
		f.intent.Stage.ProjectID)
	freeze()
	requireFailure("committed changes outside the authorized project name")
	unfreeze()
	mysqlExecFixture(t, candidate.admin, "UPDATE projects SET payload=JSON_REMOVE(payload,'$.postWriteFixtureDrift') WHERE id=?",
		f.intent.Stage.ProjectID)
	freeze()
	if _, restored := read(1); restored.AuditSHA256 != expired.AuditSHA256 {
		t.Fatal("restoring the fixture's unrelated field did not restore its exact audit")
	}
	if decision.Binding.Source.Format == executionstorage.ScyllaMySQLReverseInsightFormat {
		unfreeze()
		mysqlExecFixture(t, candidate.admin, "UPDATE insight_executions SET payload=JSON_SET(payload,'$.usage[0].inputTokens',20) WHERE source_id=?", fixtureOriginalInsightSource)
		freeze()
		requireFailure("committed changes outside the authorized project name")
		unfreeze()
		mysqlExecFixture(t, candidate.admin, "UPDATE insight_executions SET payload=JSON_SET(payload,'$.usage[0].inputTokens',19) WHERE source_id=?", fixtureOriginalInsightSource)
		freeze()
		if _, restored := read(1); restored.AuditSHA256 != expired.AuditSHA256 {
			t.Fatal("restoring the exact Insight observation did not restore the authorized audit")
		}
		t.Log("SCYLLA_REPORT_RETURN_POST_WRITE verified a fenced project change and rejected drift in the original Insight observations")
	}
}
