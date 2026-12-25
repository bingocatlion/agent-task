// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/migrations"
)

const scyllaOrdinaryReturnFixtureEnv = scyllaMigrationFixturePrefix + "ORDINARY_RETURN"

func (f mysqlScyllaHandoffFixture) testScyllaOrdinaryReturnCommands(t *testing.T, c reverseCandidateFixture, reader, operator, worker string,
	verifiedBaseline []byte, scopedArgs []string, invoke func(string, bool, ...string) ([]byte, error),
) {
	markSQL065FixturePhase(t, "ordinary-return-preparation")
	const apiUser = "reverse_e2e_api"
	const api = "'" + apiUser + "'@'%'"
	const otherAPI = "'reverse_e2e_other_api'@'%'"
	const baselineTable = "execution_scylladb_activation_baseline"
	const decisionTable = "execution_scylladb_ordinary_return_decision"
	db := quoteReverseCandidateFixtureName(c.binding.Database)
	c.exec(t, "SET GLOBAL super_read_only=OFF")
	c.exec(t, "SET GLOBAL read_only=OFF")
	c.exec(t, migrations.ExecutionMySQLScyllaOrdinaryReturnRelease)
	c.exec(t, "REVOKE SELECT ON "+db+"."+baselineTable+" FROM "+worker)
	c.exec(t, "REVOKE INSERT ON "+db+"."+baselineTable+" FROM "+operator)
	c.exec(t, "GRANT INSERT ON "+db+"."+decisionTable+" TO "+operator)
	grantOrdinaryReturnFixtureMetadata(t, c, false, operator, reader)
	for _, account := range []string{api, otherAPI} {
		c.exec(t, "CREATE USER "+account+" IDENTIFIED BY '"+rand.Text()+"' ACCOUNT LOCK")
	}
	baselineFlag := "-" + ordinaryReturnBaselineFlag + "="
	apiFlag := "-" + ordinaryReturnAPIFlag + "="
	args := append(append([]string{}, scopedArgs...), baselineFlag+scyllaReverseReceiptDigest(verifiedBaseline), apiFlag+apiUser+"@%")
	deny := func(label, action string, sources bool, extra ...string) {
		t.Helper()
		raw, err := invoke(action, sources, append(append([]string{}, args...), extra...)...)
		if err == nil || len(raw) != 0 {
			t.Fatalf("SQL 063 accepted %s", label)
		}
	}

	c.exec(t, "SET GLOBAL super_read_only=ON")
	deny("missing committed decision", migrationOrdinaryReturnVerify, true)
	c.exec(t, "SET GLOBAL super_read_only=OFF")
	c.exec(t, "SET GLOBAL read_only=OFF")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+operator+" ACCOUNT UNLOCK")
	deny("missing verified baseline digest", migrationOrdinaryReturnPrepare, true, baselineFlag)
	deny("changed verified baseline digest", migrationOrdinaryReturnPrepare, true, baselineFlag+strings.Repeat("a", 64))
	deny("operator as a prospective API", migrationOrdinaryReturnPrepare, true, apiFlag+strings.ReplaceAll(operator, "'", ""))
	deny("missing original MySQL and ScyllaDB", migrationOrdinaryReturnPrepare, false)
	c.exec(t, "SET PERSIST_ONLY super_read_only=OFF")
	deny("lost candidate restart fence", migrationOrdinaryReturnPrepare, true)
	c.exec(t, "SET PERSIST_ONLY super_read_only=ON")
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only=OFF")
	deny("lost original restart fence", migrationOrdinaryReturnPrepare, true)
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only=ON")
	c.exec(t, "GRANT SELECT ON "+db+"."+baselineTable+" TO "+api)
	deny("any prospective API grant", migrationOrdinaryReturnPrepare, true)
	c.exec(t, "REVOKE SELECT ON "+db+"."+baselineTable+" FROM "+api)
	c.exec(t, "GRANT INSERT ON "+db+"."+baselineTable+" TO "+operator)
	deny("operator can also write baseline", migrationOrdinaryReturnPrepare, true)
	c.exec(t, "REVOKE INSERT ON "+db+"."+baselineTable+" FROM "+operator)

	written, err := invoke(migrationOrdinaryReturnPrepare, true, args...)
	var decision executionstorage.ScyllaMySQLOrdinaryReturnDecision
	if err != nil || json.Unmarshal(written, &decision) != nil || decision.Kind != "scylladb-mysql-ordinary-return-decision" ||
		decision.State != "prepared" || decision.RuntimeWriterAuthorized || decision.ProspectiveAPI != apiUser+"@%" ||
		decision.VerifiedBaselineSHA256 != scyllaReverseReceiptDigest(verifiedBaseline) || decision.Baseline.ProspectiveRuntime != strings.ReplaceAll(worker, "'", "") {
		t.Fatalf("could not prepare the exact offline SQL 063 decision: %v", err)
	}
	if replay, err := invoke(migrationOrdinaryReturnPrepare, true, args...); err != nil || !bytes.Equal(replay, written) {
		t.Fatalf("SQL 063 preparation replay changed: %v", err)
	}
	deny("a different otherwise eligible API account", migrationOrdinaryReturnPrepare, true, apiFlag+"reverse_e2e_other_api@%")

	c.exec(t, "ALTER USER "+operator+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	deny("writable candidate on independent readback", migrationOrdinaryReturnVerify, true)
	c.exec(t, "SET GLOBAL super_read_only=ON")
	verified, err := invoke(migrationOrdinaryReturnVerify, true, args...)
	if err != nil || !bytes.Equal(verified, written) {
		t.Fatalf("SQL 063 independent readback changed the preparation decision: %v", err)
	}
	if baseline, err := invoke(migrationActivationBaselineVerify, true, scopedArgs...); err == nil || len(baseline) != 0 {
		t.Fatal("the SQL 062 verifier accepted a reader with authority outside its own audit scope")
	}

	conn := openReverseCandidateFixture(t, c.readerDSN)
	defer conn.Close()
	for _, role := range []string{"api", "worker"} {
		if err := executionstorage.CheckMySQLReverseRuntimeStartup(t.Context(), conn, &executionstorage.MySQLReverseRuntimeIntent{
			CandidateIdentitySHA256: decision.Baseline.Binding.CandidateIdentitySHA256,
			AuthorizationSHA256:     scyllaReverseReceiptDigest(verified), ProcessRole: role,
		}); !errors.Is(err, executionstorage.ErrScyllaMySQLOrdinaryReturnFenced) {
			t.Fatalf("SQL 063 preparation did not produce the expected %s startup refusal: %v", role, err)
		}
	}
	f.assertSourceFrozen(t)
	t.Log("SQL063 independently verified the prepared ordinary MySQL return decision with inert API and Worker accounts")
	if os.Getenv(scyllaFirstWriteGrantFixtureEnv) == "1" {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		f.testScyllaFirstWriteGrantCommands(t, c, reader, operator, api, worker, verified, args, invoke)
	}
}

func grantOrdinaryReturnFixtureMetadata(t *testing.T, c reverseCandidateFixture, firstWrite bool, accounts ...string) {
	t.Helper()
	rows, err := c.admin.QueryContext(t.Context(), `SELECT COLUMN_NAME FROM information_schema.COLUMNS
		WHERE TABLE_SCHEMA='mysql' AND TABLE_NAME='user' AND RIGHT(LOWER(COLUMN_NAME), 5)='_priv' ORDER BY COLUMN_NAME`)
	if err != nil {
		t.Fatal(err)
	}
	userColumns := []string{"User", "Host", "account_locked"}
	if firstWrite {
		userColumns = append(userColumns, "ssl_type")
	}
	for rows.Next() {
		var column string
		if err := rows.Scan(&column); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		userColumns = append(userColumns, quoteReverseCandidateFixtureName(column))
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		t.Fatal(err)
	}
	rows.Close()
	for _, account := range accounts {
		c.exec(t, "GRANT SELECT ("+strings.Join(userColumns, ",")+") ON mysql.user TO "+account)
		for _, table := range []string{"db", "columns_priv", "procs_priv", "global_grants"} {
			c.exec(t, "GRANT SELECT (User) ON mysql."+table+" TO "+account)
		}
		if firstWrite {
			c.exec(t, "GRANT SELECT (User,Host,Db,Table_name,Table_priv,Column_priv) ON mysql.tables_priv TO "+account)
		} else {
			c.exec(t, "GRANT SELECT (User) ON mysql.tables_priv TO "+account)
		}
		c.exec(t, "GRANT SELECT (User,Proxied_user) ON mysql.proxies_priv TO "+account)
		c.exec(t, "GRANT SELECT (From_user,To_user) ON mysql.role_edges TO "+account)
		c.exec(t, "GRANT SELECT (User,Default_role_user) ON mysql.default_roles TO "+account)
	}
}
