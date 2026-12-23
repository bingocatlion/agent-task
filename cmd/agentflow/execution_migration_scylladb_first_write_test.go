// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"

	"agentflow/internal/executionstorage"
	"agentflow/migrations"
)

const scyllaFirstWriteGrantFixtureEnv = scyllaMigrationFixturePrefix + "FIRST_WRITE_GRANT_RELEASE"

func (f mysqlScyllaHandoffFixture) testScyllaFirstWriteGrantCommands(t *testing.T, c reverseCandidateFixture, reader, operator, api, worker string,
	verifiedDecision []byte, scopedArgs []string, invoke func(string, bool, ...string) ([]byte, error),
) {
	markSQL065FixturePhase(t, "first-write-grants")
	const table = "execution_scylladb_first_write_grants"
	const ordinaryTable = "execution_scylladb_ordinary_return_decision"
	db := quoteReverseCandidateFixtureName(c.binding.Database)
	decisionSHA := scyllaReverseReceiptDigest(verifiedDecision)
	args := append(append([]string{}, scopedArgs...), "-"+firstWriteGrantDecisionFlag+"="+decisionSHA)
	if os.Getenv(scyllaRuntimeRunnerFixtureEnv) != "" {
		args = append(args, "-"+firstWriteCheckpointFlag)
	}
	planRaw, err := invoke(migrationFirstWriteGrantPlan, true, args...)
	var plan executionstorage.ScyllaMySQLFirstWriteGrantPlan
	if err != nil || json.Unmarshal(planRaw, &plan) != nil || plan.VerifiedDecisionSHA256 != decisionSHA ||
		plan.Manifest.Database != c.binding.Database || plan.Manifest.ProjectID != f.intent.Stage.ProjectID ||
		plan.Manifest.API.Account != strings.ReplaceAll(api, "'", "") || plan.Manifest.Worker.Account != strings.ReplaceAll(worker, "'", "") {
		t.Fatalf("SQL 064 could not read the scoped grant plan from the frozen decision: %v", err)
	}
	deny := func(label, action string, sources bool, extra ...string) {
		t.Helper()
		raw, err := invoke(action, sources, append(append([]string{}, args...), extra...)...)
		if err == nil || len(raw) != 0 {
			t.Fatalf("SQL 064 accepted %s", label)
		}
	}
	c.exec(t, "SET GLOBAL super_read_only=OFF")
	c.exec(t, "SET GLOBAL read_only=OFF")
	c.exec(t, migrations.ExecutionMySQLScyllaFirstWriteGrantsRelease)
	c.exec(t, "REVOKE INSERT ON "+db+"."+ordinaryTable+" FROM "+operator)
	c.exec(t, "GRANT INSERT ON "+db+"."+table+" TO "+operator)
	grantOrdinaryReturnFixtureMetadata(t, c, true, operator, reader)
	for _, item := range []struct {
		account string
		grants  executionstorage.ScyllaMySQLFirstWriteRoleGrants
	}{{api, plan.Manifest.API}, {worker, plan.Manifest.Worker}} {
		c.exec(t, "ALTER USER "+item.account+" REQUIRE SSL ACCOUNT LOCK")
		for _, grant := range item.grants.Tables {
			for _, privilege := range grant.Privileges {
				if !slices.Contains([]string{"SELECT", "INSERT", "UPDATE", "DELETE"}, privilege) {
					t.Fatalf("unexpected fixture privilege %q", privilege)
				}
			}
			c.exec(t, "GRANT "+strings.Join(grant.Privileges, ", ")+" ON "+db+"."+quoteReverseCandidateFixtureName(grant.Table)+" TO "+item.account)
		}
	}
	c.exec(t, "ALTER USER "+reader+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+operator+" ACCOUNT UNLOCK")
	deny("mismatched verified decision", migrationFirstWriteGrantCommit, true, "-"+firstWriteGrantDecisionFlag+"="+strings.Repeat("a", 64))
	deny("missing original and sealed source", migrationFirstWriteGrantCommit, false)
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only=OFF")
	deny("lost original restart fence", migrationFirstWriteGrantCommit, true)
	mysqlExecFixture(t, f.sourceAdmin, "SET PERSIST_ONLY super_read_only=ON")
	c.exec(t, "REVOKE UPDATE ON "+db+".runs FROM "+worker)
	deny("missing Worker run result grant", migrationFirstWriteGrantCommit, true)
	c.exec(t, "GRANT UPDATE ON "+db+".runs TO "+worker)
	c.exec(t, "GRANT UPDATE ON "+db+".projects TO "+worker)
	deny("Worker can mutate API project settings", migrationFirstWriteGrantCommit, true)
	c.exec(t, "REVOKE UPDATE ON "+db+".projects FROM "+worker)
	c.exec(t, "GRANT INSERT ON "+db+".engine_instances TO "+api)
	deny("API can impersonate a Worker heartbeat", migrationFirstWriteGrantCommit, true)
	c.exec(t, "REVOKE INSERT ON "+db+".engine_instances FROM "+api)
	c.exec(t, "GRANT INSERT ON "+db+"."+table+" TO "+api)
	deny("API can write the release journal", migrationFirstWriteGrantCommit, true)
	c.exec(t, "REVOKE INSERT ON "+db+"."+table+" FROM "+api)
	c.exec(t, "ALTER USER "+worker+" REQUIRE NONE")
	deny("Worker TLS connection requirement removed", migrationFirstWriteGrantCommit, true)
	c.exec(t, "ALTER USER "+worker+" REQUIRE SSL")

	raw, err := invoke(migrationFirstWriteGrantCommit, true, args...)
	var release executionstorage.ScyllaMySQLFirstWriteGrantRelease
	if err != nil || json.Unmarshal(raw, &release) != nil || release.State != "grants-verified" || release.RuntimeWriterAuthorized ||
		release.VerifiedDecisionSHA256 != decisionSHA || release.ManifestSHA256 != plan.ManifestSHA256 {
		t.Fatalf("SQL 064 did not record the exact scoped grant release: %v", err)
	}
	if replay, err := invoke(migrationFirstWriteGrantCommit, true, args...); err != nil || !bytes.Equal(replay, raw) {
		t.Fatalf("SQL 064 exact retry changed the grant release: %v", err)
	}
	c.exec(t, "ALTER USER "+operator+" ACCOUNT LOCK")
	c.exec(t, "ALTER USER "+reader+" ACCOUNT UNLOCK")
	deny("a writable candidate", migrationFirstWriteGrantVerify, true)
	c.exec(t, "SET GLOBAL super_read_only=ON")
	verified, err := invoke(migrationFirstWriteGrantVerify, true, args...)
	if err != nil || !bytes.Equal(verified, raw) {
		t.Fatalf("SQL 064 did not independently reproduce its release: %v", err)
	}
	conn := openReverseCandidateFixture(t, c.readerDSN)
	defer conn.Close()
	for _, role := range []string{"api", "worker"} {
		if err := executionstorage.CheckMySQLReverseRuntimeStartup(t.Context(), conn, &executionstorage.MySQLReverseRuntimeIntent{
			CandidateIdentitySHA256: release.Manifest.CandidateIdentitySHA256,
			AuthorizationSHA256:     scyllaReverseReceiptDigest(verified), ProcessRole: role,
		}); !errors.Is(err, executionstorage.ErrScyllaMySQLOrdinaryReturnFenced) {
			t.Fatalf("SQL 064 grant release did not fence %s startup: %v", role, err)
		}
	}
	f.assertSourceFrozen(t)
	t.Log("SQL064 independently verified exact role-specific MySQL execution grants and kept ordinary startup fenced")
	if os.Getenv(scyllaRuntimeAuthorityFixtureEnv) == "1" {
		if err := conn.Close(); err != nil {
			t.Fatal(err)
		}
		f.testScyllaRuntimeAuthorityCommands(t, c, reader, operator, api, worker, verified, args, invoke)
	}
}
