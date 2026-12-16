// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
	"agentflow/migrations"
)

type sqlRecoveryFixture struct{ root, proof, seed string }

func (f *sqlRecoveryFixture) witness() string {
	if f == nil {
		return strings.Repeat("c", 64)
	}
	return f.proof
}

// The three-store fixture simulates only the earlier cleanup. The real
// cleanup-to-publication boundary is exercised independently in runner.
func (f *sqlRecoveryFixture) stage(t *testing.T, task domain.RunnerTask) string {
	t.Helper()
	runs := filepath.Join(f.root, "runs")
	stage := filepath.Join(f.root, ".mantis-native-cleanup", task.ID)
	key := func(path string) string {
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		stat := reflect.Indirect(reflect.ValueOf(info.Sys()))
		return fmt.Sprintf("%v:%v", stat.FieldByName("Dev"), stat.FieldByName("Ino"))
	}
	data, err := json.Marshal(map[string]any{"Version": 1, "Base": key(f.root), "Runs": key(runs), "Stage": key(stage), "Original": "fixture-original", "Scope": map[string]any{
		"Runner": task.RunnerID, "Run": task.RunID, "Task": task.ID, "Workspace": task.Workspace, "Identity": task.ExpectedWorkspaceIdentity, "Generation": task.WorkspaceCleanupGeneration}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage, "witness.json"), data, 0600); err != nil {
		t.Fatal(err)
	}
	f.proof = scyllaReverseReceiptDigest(data)
	return f.proof
}

func (f mysqlScyllaHandoffFixture) testRecoveryCommands(t *testing.T, c reverseCandidateFixture, reader, operator, runtime, auditor, password string, run domain.Run, invoke func(string, bool, ...string) ([]byte, error)) {
	t.Helper()
	c.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	for _, stmt := range strings.Split(migrations.ExecutionMySQLScyllaRecoveryRelease, ";") {
		if strings.TrimSpace(stmt) != "" {
			c.exec(t, stmt)
		}
	}
	db := quoteReverseCandidateFixtureName(c.binding.Database)
	c.exec(t, "GRANT INSERT ON "+db+".execution_scylladb_recovery_grant TO "+operator)
	c.exec(t, "GRANT SELECT ON "+db+".* TO "+runtime)
	c.exec(t, "GRANT INSERT ON "+db+".execution_scylladb_recovery_receipt TO "+runtime)
	c.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	args := []string{"-" + recoveryRunFlag + "=" + run.ID, "-" + recoveryRunnerFlag + "=" + run.ExecutionContext.ExecutionRunnerID, fmt.Sprintf("-%s=%d", recoveryOwnerFlag, myScyllaFixtureUser), "-" + recoveryAttemptFlag + "=2"}
	replay := func(action string) []byte {
		raw, err := invoke(action, true, args...)
		if err != nil {
			t.Fatal(err)
		}
		again, err := invoke(action, true, args...)
		if err != nil || !bytes.Equal(raw, again) {
			t.Fatalf("%s lost its durable result: %v", action, err)
		}
		return raw
	}
	deny := func(action string, extra ...string) {
		if raw, err := invoke(action, true, append(append([]string{}, args...), extra...)...); err == nil || len(raw) != 0 {
			t.Fatalf("%s accepted invalid authority", action)
		}
	}
	public, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	args = append(args, "-"+recoveryPublicFlag+"="+hex.EncodeToString(public))
	verifyArgs := append([]string{}, args...)
	verifyDeny := func(sources bool, extra ...string) {
		t.Helper()
		if raw, err := invoke(migrationRecoveryVerify, sources, append(append([]string{}, verifyArgs...), extra...)...); err == nil || len(raw) != 0 {
			t.Fatal("independent SQL 061 verifier returned evidence without the exact fenced committed recovery")
		}
	}
	freeze := func() {
		t.Helper()
		c.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
		c.exec(t, "SET PERSIST super_read_only=ON")
	}
	thaw := func() {
		t.Helper()
		c.exec(t, "RESET PERSIST IF EXISTS super_read_only")
		c.exec(t, "SET GLOBAL super_read_only=OFF")
		c.exec(t, "SET GLOBAL read_only=OFF")
	}
	deny(migrationRecoveryBind, "-"+recoveryAttemptFlag+"=1")
	replay(migrationRecoveryBind)
	f.query(t, fmt.Sprintf("CREATE ROLE %q WITH LOGIN=true AND PASSWORD='%s'", auditor, password))
	f.query(t, fmt.Sprintf("GRANT SELECT ON KEYSPACE %q TO %q", f.candidate.Administrator.Keyspace, auditor))
	f.query(t, fmt.Sprintf("GRANT DESCRIBE ON ALL ROLES TO %q", auditor))
	for _, table := range []string{"config", "clients", "batchlog", "paxos"} {
		f.query(t, fmt.Sprintf("GRANT SELECT ON system.%s TO %q", table, auditor))
	}
	f.query(t, fmt.Sprintf("ALTER ROLE %q WITH LOGIN=false", f.candidate.Reader))
	c.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+operator+" ACCOUNT UNLOCK")
	args = append(args, fmt.Sprintf("-%s=%d", recoveryUntilFlag, time.Now().Add(12*time.Minute).UnixMilli()))
	deny(migrationRecoveryIssue)
	f.query(t, fmt.Sprintf("ALTER ROLE %q WITH LOGIN=false", f.candidate.Administrator.Username))
	deny(migrationRecoveryIssue)
	f.admin.Close()
	var grant scylladb.RecoveryReport
	if json.Unmarshal(replay(migrationRecoveryIssue), &grant) != nil || grant.Receipt != nil || grant.Decision.Grant.Head.CleanupWitness != f.recoveryFixture.proof {
		t.Fatal("missing recovery permission")
	}
	deny(migrationRecoveryIssue, "-"+recoveryPublicFlag+"="+strings.Repeat("e", 64))
	c.exec(t, "ALTER USER "+operator+" ACCOUNT LOCK")
	c.exec(t, "GRANT FLUSH_TABLES ON *.* TO "+reader)
	c.exec(t, "GRANT SELECT ON performance_schema.persisted_variables TO "+reader)
	c.exec(t, "GRANT SELECT ON performance_schema.replication_applier_status TO "+reader)
	freeze()
	verifyDeny(true) // A committed grant alone proves no publication.
	thaw()
	c.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+runtime+" ACCOUNT UNLOCK")
	args = append(args, "-"+recoveryRootFlag+"="+f.recoveryFixture.root)
	f.recoveryFixture.seed = strings.Repeat("a", 64)
	deny(migrationRecoveryApply)
	f.recoveryFixture.seed = hex.EncodeToString(key.Seed())
	deny(migrationRecoveryApply, "-"+recoveryRootFlag+"="+t.TempDir())
	var result scylladb.RecoveryReport
	if json.Unmarshal(replay(migrationRecoveryApply), &result) != nil || result.Decision != grant.Decision || result.Receipt == nil || !result.Receipt.ValidFor(grant.Decision.Grant) {
		t.Fatal("invalid publication receipt")
	}
	data, err := os.ReadFile(filepath.Join(f.recoveryFixture.root, "runs", run.ID, "workspace", "result.bin"))
	if err != nil || !bytes.Equal(data, reverseRowsCheckpointFile(2)) {
		t.Fatal("wrong checkpoint restored")
	}
	var count int
	if err := c.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM execution_scylladb_recovery_receipt").Scan(&count); err != nil || count != 1 {
		t.Fatal("missing immutable recovery result")
	}
	c.exec(t, "ALTER USER "+runtime+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	verifyDeny(true) // A committed result on a writable candidate is insufficient.
	freeze()
	var verified scylladb.RecoveryVerificationReport
	verifiedRaw, err := invoke(migrationRecoveryVerify, true, verifyArgs...)
	if err != nil || json.Unmarshal(verifiedRaw, &verified) != nil || verified.Kind != "scylladb-mysql-runner-recovery-verification" || verified.Version != 1 ||
		verified.Binding.Source.ProjectID != run.ExecutionContext.ProjectID || verified.Decision != result.Decision || verified.Receipt != *result.Receipt || verified.RuntimeWriterAuthorized {
		t.Fatalf("could not independently verify the committed recovery: %v", err)
	}
	verifyDeny(false)
	verifyDeny(true, "-"+recoveryAttemptFlag+"=1")
	verifyDeny(true, "-"+recoveryPublicFlag+"="+strings.Repeat("e", 64))
	c.exec(t, "SET PERSIST_ONLY super_read_only=OFF")
	verifyDeny(true)
	c.exec(t, "SET PERSIST_ONLY super_read_only=ON")
	if replay, err := invoke(migrationRecoveryVerify, true, verifyArgs...); err != nil || !bytes.Equal(replay, verifiedRaw) {
		t.Fatalf("reverification changed the independently verified result: %v", err)
	}
	thaw()
	connection := openReverseCandidateFixture(t, c.readerDSN)
	if err := executionstorage.CheckMySQLReverseRuntimeStartup(t.Context(), connection, nil); err == nil || !strings.Contains(err.Error(), "fenced for offline staging") {
		t.Fatalf("ordinary MySQL startup treated SQL 061 as a runtime authorization: %v", err)
	}
	if err := executionstorage.CheckMySQLReverseRuntimeStartup(t.Context(), connection, &executionstorage.MySQLReverseRuntimeIntent{
		CandidateIdentitySHA256: verified.Binding.CandidateIdentitySHA256, AuthorizationSHA256: scyllaReverseReceiptDigest(verifiedRaw), ProcessRole: "worker",
	}); err == nil {
		t.Fatal("guarded Worker startup treated SQL 061 as a runtime authorization")
	}
	connection.Close()
	c.exec(t, "UPDATE execution_scylladb_recovery_receipt SET receipt=JSON_SET(receipt,'$.Signature','tampered') WHERE slot=1")
	freeze()
	verifyDeny(true)
	thaw()
	if _, err := c.admin.ExecContext(t.Context(), "UPDATE execution_scylladb_recovery_receipt SET receipt=JSON_SET(receipt,'$.Signature',?) WHERE slot=1", result.Receipt.Signature); err != nil {
		t.Fatal("restore the fixture's original signature")
	}
	f.assertSourceFrozen(t)
	t.Log("SQL061 independently verified approved attempt two under frozen three-store fences and rejected tampered publication evidence")
}
