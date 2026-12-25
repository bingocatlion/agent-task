// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/migrations"
)

const scyllaRuntimeAuthorityFixtureEnv = scyllaMigrationFixturePrefix + "RUNTIME_AUTHORITY"
const scyllaRuntimeRestorePlanFixtureEnv = scyllaMigrationFixturePrefix + "RUNTIME_RESTORE_PLAN"
const scyllaRuntimeRestoreCommitFixtureEnv = scyllaMigrationFixturePrefix + "RUNTIME_RESTORE_COMMIT"
const scyllaRuntimeRestoreFixtureRole = "fixture_historical_restorer"

type scyllaRuntimeRestoreFixtureCommand func(action, file, planSHA string, extra ...string) ([]byte, error)

func (f mysqlScyllaHandoffFixture) testScyllaRuntimeAuthorityCommands(t *testing.T, c reverseCandidateFixture, reader, operator, api, worker string,
	verifiedGrant []byte, grantArgs []string, invoke func(string, bool, ...string) ([]byte, error),
) {
	markSQL065FixturePhase(t, "runtime-authority")
	const grantTable = "execution_scylladb_first_write_grants"
	const authorityTable = "execution_scylladb_runtime_authority"
	const firstDispatchTable = "execution_scylladb_runtime_first_dispatch"
	db := quoteReverseCandidateFixtureName(c.binding.Database)
	grantSHA := scyllaReverseReceiptDigest(verifiedGrant)
	tlsSHA := strings.Repeat("c", 64)
	runnerBinary := os.Getenv(scyllaRuntimeRunnerFixtureEnv)
	var workload scyllaMySQLRuntimeWorkloadFixture
	if runnerBinary != "" {
		workload = f.prepareScyllaMySQLRuntimeWorkload(t, c, api, worker, runnerBinary)
		tlsSHA = workload.tlsIdentity
	}
	grantFlag := "-" + runtimeAuthorityGrantFlag + "="
	args := append(append([]string{}, grantArgs...), grantFlag+grantSHA, "-"+runtimeAuthorityTLSFlag+"="+tlsSHA)
	deny := func(label, action string, sources bool, extra ...string) {
		t.Helper()
		out, err := invoke(action, sources, append(append([]string{}, args...), extra...)...)
		if err == nil || len(out) != 0 {
			t.Fatalf("SQL 065 accepted %s", label)
		}
	}
	c.exec(t, "SET GLOBAL super_read_only=OFF")
	c.exec(t, "SET GLOBAL read_only=OFF")
	for _, statement := range strings.Split(migrations.ExecutionMySQLScyllaRuntimeAuthorityRelease, ";") {
		if strings.TrimSpace(statement) != "" {
			c.exec(t, statement)
		}
	}
	c.exec(t, "REVOKE INSERT ON "+db+"."+grantTable+" FROM "+operator)
	c.exec(t, "GRANT INSERT ON "+db+"."+authorityTable+" TO "+operator)
	for _, account := range []string{api, worker} {
		c.exec(t, "GRANT SELECT ON "+db+"."+authorityTable+" TO "+account)
		c.exec(t, "GRANT SELECT ON "+db+"."+firstDispatchTable+" TO "+account)
		c.exec(t, "GRANT SELECT ON performance_schema.persisted_variables TO "+account)
	}
	c.exec(t, "GRANT INSERT ON "+db+"."+firstDispatchTable+" TO "+api)
	c.exec(t, "SET GLOBAL super_read_only=ON")
	deny("missing authority", migrationRuntimeAuthorityVerify, true)
	c.exec(t, "SET GLOBAL super_read_only=OFF")
	c.exec(t, "SET GLOBAL read_only=OFF")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+operator+" ACCOUNT UNLOCK")
	deny("wrong verified SQL 064 digest", migrationRuntimeAuthorityCommit, true, grantFlag+strings.Repeat("a", 64))
	deny("missing original or sealed source", migrationRuntimeAuthorityCommit, false)
	c.exec(t, "SET PERSIST_ONLY super_read_only=OFF")
	deny("lost candidate restart fence", migrationRuntimeAuthorityCommit, true)
	c.exec(t, "SET PERSIST_ONLY super_read_only=ON")
	c.exec(t, "GRANT INSERT ON "+db+"."+firstDispatchTable+" TO "+worker)
	deny("Worker can author API dispatch evidence", migrationRuntimeAuthorityCommit, true)
	c.exec(t, "REVOKE INSERT ON "+db+"."+firstDispatchTable+" FROM "+worker)
	raw, err := invoke(migrationRuntimeAuthorityCommit, true, args...)
	var authority executionstorage.ScyllaMySQLRuntimeAuthority
	if err != nil || json.Unmarshal(raw, &authority) != nil || authority.Kind != "scylladb-mysql-runtime-authority" ||
		!authority.RuntimeWriterAuthorized || authority.Binding.Source.ProjectID != f.intent.Stage.ProjectID ||
		authority.VerifiedGrantSHA256 != grantSHA || authority.TLSIdentitySHA256 != tlsSHA {
		t.Fatalf("SQL 065 did not commit exact runtime authority: %v", err)
	}
	if replay, err := invoke(migrationRuntimeAuthorityCommit, true, args...); err != nil || !bytes.Equal(raw, replay) {
		t.Fatalf("SQL 065 runtime authority replay changed: %v", err)
	}
	c.exec(t, "ALTER USER "+operator+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	deny("unfrozen verifier", migrationRuntimeAuthorityVerify, true)
	c.exec(t, "SET GLOBAL super_read_only=ON")
	if independent, err := invoke(migrationRuntimeAuthorityVerify, true, args...); err != nil || !bytes.Equal(raw, independent) {
		t.Fatalf("SQL 065 independently verified different runtime authority: %v", err)
	}
	f.assertSourceFrozen(t)
	t.Log("SQL065 independently verified source-bound runtime authority with the ordinary roles still locked")
	authoritySHA := scyllaReverseReceiptDigest(raw)
	auditCommand := func(action string, sources bool, targetSHA string, extra ...string) ([]byte, error) {
		scoped := []string{
			"-" + recoveryPublicFlag + "=", "-" + recoveryRunFlag + "=", "-" + recoveryRunnerFlag + "=",
			"-" + recoveryOwnerFlag + "=", "-" + recoveryAttemptFlag + "=",
		}
		var auditArgs []string
		for _, arg := range grantArgs {
			for _, prefix := range scoped {
				if strings.HasPrefix(arg, prefix) {
					auditArgs = append(auditArgs, arg)
					break
				}
			}
		}
		if targetSHA != "" {
			auditArgs = append(auditArgs, "-"+runtimePostWriteAuthorityFlag+"="+targetSHA)
		}
		return invoke(action, sources, append(auditArgs, extra...)...)
	}
	audit := func(sources bool, targetSHA string) ([]byte, error) {
		return auditCommand(migrationRuntimePostWriteAudit, sources, targetSHA)
	}
	if unmoved, err := audit(true, authoritySHA); err == nil || len(unmoved) != 0 {
		t.Fatal("SQL 065 post-write audit accepted authority without an ordinary first dispatch")
	}
	if runnerBinary != "" {
		var plan func(bool, string) ([]byte, error)
		var restore scyllaRuntimeRestoreFixtureCommand
		if os.Getenv(scyllaRuntimeRestorePlanFixtureEnv) == "1" {
			plan = func(sources bool, auditSHA string) ([]byte, error) {
				return auditCommand(migrationRuntimeRestorePlan, sources, authoritySHA, "-"+runtimeRestoreAuditFlag+"="+auditSHA)
			}
			restore = func(action, file, planSHA string, extra ...string) ([]byte, error) {
				flags := []string{"-" + runtimeRestorePlanFileFlag + "=" + file, "-" + runtimeRestoreVerifiedPlanFlag + "=" + planSHA,
					"-" + runtimeRestoreRestorerFlag + "=" + scyllaRuntimeRestoreFixtureRole}
				return auditCommand(action, true, "", append(flags, extra...)...)
			}
		}
		f.testScyllaMySQLRuntimeWorkload(t, c, reader, api, worker, workload, authority, authoritySHA, grantArgs, audit, plan, restore)
	}
}
