// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"
)

type mysqlNativeFamilyAPIFixture struct {
	dsn, digest string
	receipt     []byte
}

func testMySQLNativeFamilyAPIAuthority(t *testing.T, cli *mysqlMongoMigrationFixtureCLI, target reverseCandidateFixture,
	original executionmongo.MySQLMongoOfflineFamilyReturn, planSHA, stageSHA, readbackSHA string, workerReceipt []byte,
) mysqlNativeFamilyAPIFixture {
	const api = "'reverse_e2e_family_api'@'%'"
	const apiID = "reverse_e2e_family_api@%"
	const operator = "'reverse_e2e_handoff'@'%'"
	const reader = "'reverse_e2e_reader'@'%'"
	table := executionstorage.MongoMySQLNativeFamilyAPIAuthorityTable
	workerSHA := mongoReverseFixtureSHA(workerReceipt)
	target.exec(t, executionstorage.MongoMySQLNativeFamilyAPIAuthorityDDL)
	cfg, err := mysql.ParseDSN(target.runtimeDSN)
	if err != nil {
		t.Fatal("parse the fixture MySQL candidate address")
	}
	cfg.User, cfg.Passwd = "reverse_e2e_family_api", rand.Text()
	target.exec(t, "CREATE USER "+api+" IDENTIFIED BY '"+cfg.Passwd+"' ACCOUNT LOCK")
	candidate := quoteReverseCandidateFixtureName(target.binding.Database)
	for _, privilege := range []string{
		"SELECT ON " + candidate + ".*",
		"SHOW DATABASES ON *.*",
		"SELECT ON performance_schema.threads",
		"SELECT ON performance_schema.replication_connection_configuration",
		"SELECT (User, Host, account_locked, Super_priv, Create_user_priv, Grant_priv) ON mysql.user",
	} {
		target.exec(t, "GRANT "+privilege+" TO "+api)
	}
	for table, privileges := range executionstorage.MongoMySQLNativeFamilyAPIGrants() {
		target.exec(t, "GRANT "+strings.Join(privileges, ", ")+" ON "+candidate+"."+quoteReverseCandidateFixtureName(table)+" TO "+api)
	}
	target.exec(t, "GRANT INSERT ON "+quoteReverseCandidateFixtureName(target.binding.Database)+"."+table+" TO "+operator)
	t.Log("mongo_family_api_authority_phase=journal-ready")

	command := func(action, account, sha string, noSources bool) ([]byte, error) {
		return offlineFamilyReturnFixtureCLI(t, cli, original, target, action, planSHA, noSources,
			"-"+mongoReverseVerifiedStageFlag+"="+stageSHA,
			"-"+mongoReverseTargetOperatorFlag+"=reverse_e2e_handoff@%",
			"-"+mongoReverseTargetRuntimeFlag+"=reverse_e2e_runtime@%",
			"-"+mongoNativeFamilyReadbackSHAFlag+"="+readbackSHA,
			"-"+mongoNativeFamilyAPIAccountFlag+"="+account,
			"-"+mongoNativeFamilyWorkerAuthFlag+"="+sha)
	}
	checkJournal := func(want int) {
		t.Helper()
		var count int
		if err := target.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+table).Scan(&count); err != nil || count != want {
			t.Fatalf("unexpected number of API authorization records: %d, %v", count, err)
		}
		awaitReverseCandidateFixtureClients(t, target.admin)
	}
	reject := func(action, account, sha string, noSources bool) {
		t.Helper()
		if body, err := command(action, account, sha, noSources); err == nil || len(body) != 0 {
			t.Fatal("API authority accepted an invalid account, source or Worker receipt")
		}
	}
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+operator+" ACCOUNT UNLOCK")
	reject(migrationMongoReverseAuthorize, apiID, strings.Repeat("0", 64), false)
	reject(migrationMongoReverseAuthorize, "reverse_e2e_runtime@%", workerSHA, false)
	reject(migrationMongoReverseAuthorize, apiID, workerSHA, true)
	target.exec(t, "ALTER USER "+api+" ACCOUNT UNLOCK")
	reject(migrationMongoReverseAuthorize, apiID, workerSHA, false)
	target.exec(t, "ALTER USER "+api+" ACCOUNT LOCK")
	checkJournal(0)
	t.Log("mongo_family_api_authority_phase=invalid-requests-refused")

	first, err := command(migrationMongoReverseAuthorize, apiID, workerSHA, false)
	var receipt executionstorage.MongoMySQLNativeFamilyAPIAuthority
	if err != nil || json.Unmarshal(first, &receipt) != nil || receipt.Kind != "mongodb-mysql-native-family-api-authority" ||
		receipt.Version != 1 || receipt.APIAccount != apiID || receipt.WorkerAuthorizationSHA256 != workerSHA ||
		receipt.ProjectID != original.Stage.ProjectID || receipt.VerifiedStageSHA256 != stageSHA || receipt.AuthorizedAt.IsZero() {
		t.Logf("mongo_family_api_authority_failure=%s", mongoFamilyAPIAuthorityFailure(err))
		t.Fatal("did not commit the independent locked API authority")
	}
	t.Log("mongo_family_api_authority_phase=authority-written")
	if replay, err := command(migrationMongoReverseAuthorize, apiID, workerSHA, true); err != nil || !bytes.Equal(first, replay) {
		t.Logf("mongo_family_api_authority_failure=%s", mongoFamilyAPIAuthorityFailure(err))
		t.Fatal("exact API authority did not replay from the committed journal")
	}
	t.Log("mongo_family_api_authority_phase=exact-replay")
	reject(migrationMongoReverseAuthorize, "unbound_native_family_api@%", workerSHA, true)
	checkJournal(1)
	target.exec(t, "ALTER USER "+operator+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if verified, err := command(migrationMongoReverseHandoffVerify, apiID, workerSHA, true); err != nil || !bytes.Equal(verified, first) {
		t.Logf("mongo_family_api_authority_failure=%s", mongoFamilyAPIAuthorityFailure(err))
		t.Fatal("independent reader did not verify the exact API authority")
	}
	t.Log("mongo_family_api_authority_phase=independent-readback")
	var locked int
	if err := target.admin.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM mysql.user WHERE
		((User='reverse_e2e_family_api' OR User='reverse_e2e_runtime') AND Host='%') AND account_locked='Y'`).Scan(&locked); err != nil || locked != 2 {
		t.Fatalf("API authorization changed a runtime account lock: %v", err)
	}
	awaitReverseCandidateFixtureClients(t, target.admin)
	verifyWorker := func() ([]byte, error) {
		return offlineFamilyReturnFixtureCLI(t, cli, original, target, migrationMongoReverseHandoffVerify, planSHA, true,
			"-"+mongoReverseVerifiedStageFlag+"="+stageSHA,
			"-"+mongoReverseTargetOperatorFlag+"=reverse_e2e_handoff@%",
			"-"+mongoReverseTargetRuntimeFlag+"=reverse_e2e_runtime@%",
			"-"+mongoNativeFamilyReadbackSHAFlag+"="+readbackSHA)
	}
	mysqlExecFixture(t, target.admin, `UPDATE `+table+` SET receipt=JSON_SET(receipt, '$.projectId', 'unbound-api-project') WHERE slot=1`)
	awaitReverseCandidateFixtureClients(t, target.admin)
	if changed, err := verifyWorker(); err == nil || len(changed) != 0 {
		t.Fatal("Worker decision verification accepted changed API metadata")
	}
	mysqlExecFixture(t, target.admin, `UPDATE `+table+` SET receipt=CAST(? AS JSON) WHERE slot=1`, string(first))
	awaitReverseCandidateFixtureClients(t, target.admin)
	if unmodified, err := verifyWorker(); err != nil || !bytes.Equal(unmodified, workerReceipt) {
		t.Fatal("the separate API authorization changed the existing Worker decision")
	}
	t.Log("mongo_family_api_authority_phase=worker-decision-retained")
	return mysqlNativeFamilyAPIFixture{dsn: cfg.FormatDSN(), digest: mongoReverseFixtureSHA(first), receipt: first}
}

func mongoFamilyAPIAuthorityFailure(err error) string {
	if err == nil {
		return "unexpected-receipt"
	}
	message := err.Error()
	for _, outcome := range []struct{ message, name string }{
		{"API requires the exact project", "authority"},
		{"locked ordinary accounts", "candidate-maintenance"},
		{"the exact ordinary runtime account", "locked-account"},
		{"privileges outside its operation role", "operator-grants"},
		{"readback", "destination-readback"},
		{"conflicting existing rows", "destination-readback"},
		{"cannot be used with", "cli-flags"},
		{"check the original", "original-source"},
		{"execution MySQL migration lock", "migration-lock"},
		{"database connection or request failed", "database"},
		{"request failed (error", "database"},
	} {
		if strings.Contains(message, outcome.message) {
			return outcome.name
		}
	}
	return "other"
}
