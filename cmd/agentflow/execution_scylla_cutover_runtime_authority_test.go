// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"

	"github.com/go-sql-driver/mysql"
)

const scyllaFamilyRuntimeAuthorityFixtureEnv = "MANTIS_EXECUTION_TEST_SCYLLA_COMBINED_RUNTIME_AUTHORITY"

func testScyllaFamilyRuntimeAuthority(t *testing.T, target reverseCandidateFixture, intent executionstorage.ScyllaMySQLFamilyReturnStageIntent,
	stageSHA, appliedSHA string, baseline executionstorage.ScyllaMySQLRetainedExecutionHistoryReceipt,
	source, lateRefusal executionstorage.ScyllaMySQLFamilyReturnSource, refused error,
) {
	t.Helper()
	const writer, reader = "'family_authorizer'@'%'", "'family_auditor'@'%'"
	const api, worker = "'family_api'@'%'", "'reverse_e2e_runtime'@'%'"
	database := quoteReverseCandidateFixtureName(target.binding.Database)
	newOperator := func(name, account string) string {
		t.Helper()
		config, err := mysql.ParseDSN(target.writerDSN)
		if err != nil {
			t.Fatal("invalid isolated target fixture DSN")
		}
		config.User, config.Passwd = name, rand.Text()
		target.exec(t, "CREATE USER "+account+" IDENTIFIED BY '"+config.Passwd+"' ACCOUNT LOCK")
		target.exec(t, "GRANT SHOW DATABASES ON *.* TO "+account)
		for _, scope := range []string{database + ".*", "performance_schema.threads", "performance_schema.replication_connection_configuration"} {
			target.exec(t, "GRANT SELECT ON "+scope+" TO "+account)
		}
		return config.FormatDSN()
	}
	writerDSN := newOperator("family_authorizer", writer)
	readerDSN := newOperator("family_auditor", reader)
	intent.Candidate.WriterAccount, intent.Candidate.ReaderAccount = "family_authorizer@%", "family_auditor@%"
	journal := database + "." + executionstorage.ScyllaMySQLFamilyReturnRowsTable
	target.exec(t, "GRANT INSERT ON "+journal+" TO "+writer)
	grantOrdinaryReturnFixtureMetadata(t, target, true, writer, reader)
	target.exec(t, "CREATE USER "+api+" IDENTIFIED BY RANDOM PASSWORD REQUIRE SSL ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+worker+" REQUIRE SSL ACCOUNT LOCK")
	tables, err := repo.MySQLExecutionCatalogTables()
	if err != nil {
		t.Fatal(err)
	}
	baselineBytes, err := json.Marshal(baseline)
	if err != nil {
		t.Fatal(err)
	}
	runtime := executionstorage.ScyllaMySQLFamilyRuntimeIntent{RetainedHistorySHA256: scyllaReverseReceiptDigest(append(baselineBytes, '\n')),
		TLSIdentitySHA256: strings.Repeat("b", 64), APIAccount: "family_api@%", WorkerAccount: "reverse_e2e_runtime@%", CatalogTables: tables}
	grants, err := executionstorage.PlanScyllaMySQLFamilyRuntimeGrants(runtime, intent.Candidate)
	if err != nil {
		t.Fatal(err)
	}
	for _, role := range []struct {
		account string
		tables  []executionstorage.ScyllaMySQLFirstWriteTableGrant
	}{{api, grants.API.Tables}, {worker, grants.Worker.Tables}} {
		for _, grant := range role.tables {
			target.exec(t, "GRANT "+strings.Join(grant.Privileges, ", ")+" ON "+database+"."+quoteReverseCandidateFixtureName(grant.Table)+" TO "+role.account)
		}
	}
	process := func(dsn string, authorize bool, proof executionstorage.ScyllaMySQLFamilyReturnSource) (executionstorage.ScyllaMySQLFamilyRuntimeAuthority, error) {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, target.admin)
		connection := openReverseCandidateFixture(t, dsn)
		defer connection.Close()
		return executionstorage.ProcessScyllaMySQLFamilyRuntimeAuthority(t.Context(), connection, intent, stageSHA, appliedSHA, runtime, authorize, proof)
	}
	target.exec(t, "ALTER USER "+writer+" ACCOUNT UNLOCK")
	target.exec(t, "GRANT UPDATE ON "+journal+" TO "+worker)
	if _, err := process(writerDSN, true, source); err == nil || !strings.Contains(err.Error(), "exact locked API and Worker grants") {
		t.Fatalf("runtime authority did not identify the Worker's excess journal privilege: %v", err)
	}
	target.exec(t, "REVOKE UPDATE ON "+journal+" FROM "+worker)
	if _, err := process(writerDSN, true, lateRefusal); !errors.Is(err, refused) {
		t.Fatalf("late source check did not abort authority publication: %v", err)
	}
	var terminal int
	if err := target.admin.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+journal+" WHERE slot=2").Scan(&terminal); err != nil || terminal != 0 {
		t.Fatal("failed authority publication left a terminal record")
	}
	granted, err := process(writerDSN, true, source)
	if err != nil || granted.AuthorizedAt.IsZero() || granted.MaterializationSHA256 != appliedSHA || granted.RetainedHistorySHA256 != runtime.RetainedHistorySHA256 {
		t.Fatalf("could not commit verified combined runtime authority: %v", err)
	}
	if again, err := process(writerDSN, true, source); err != nil || again != granted {
		t.Fatalf("runtime authority publisher returned a different terminal record: %v", err)
	}
	target.exec(t, "ALTER USER "+writer+" ACCOUNT LOCK")
	target.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	if verified, err := process(readerDSN, false, source); err != nil || verified != granted {
		t.Fatalf("independent runtime authority verification differs: %v", err)
	}
	target.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
}
