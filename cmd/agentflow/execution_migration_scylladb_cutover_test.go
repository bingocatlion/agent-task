// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"strings"
	"testing"

	"agentflow/internal/runstore/scylladb"
)

const (
	cutoverFixtureAPIRole    = "fixture_scylla_cutover_api"
	cutoverFixtureWorkerRole = "fixture_scylla_cutover_worker"
)

func TestMySQLScyllaCutoverCommandScope(t *testing.T) {
	const api = "fixture_cutover_api"
	const worker = "fixture_cutover_worker"
	for _, cmd := range []struct {
		name, action string
		options      []string
		wantError    string
	}{
		{"plan", migrationScyllaCutoverPlan, nil, ""},
		{"ordinary startup", "", nil, "flags require a migration-scylladb action"},
		{"other migration", migrationScyllaPlanAction, nil, "cannot be used"},
		{"project override", migrationScyllaCutoverPlan, []string{"-db-project=other"}, "-db-project cannot be used"},
		{"extra positional argument", migrationScyllaCutoverPlan, []string{"unexpected"}, "does not accept positional arguments"},
	} {
		t.Run(cmd.name, func(t *testing.T) {
			fs := flag.NewFlagSet(cmd.name, flag.ContinueOnError)
			fs.String("db-project", "", "")
			settings := registerMySQLScyllaMigrationFlags(fs)
			args := append([]string{"-" + scyllaCutoverAPIRoleFlag + "=" + api, "-" + scyllaCutoverWorkerRoleFlag + "=" + worker}, cmd.options...)
			if err := fs.Parse(args); err != nil {
				t.Fatal(err)
			}
			err := validateMySQLScyllaCommandFlags(fs, cmd.action)
			if cmd.wantError == "" {
				if err != nil || settings.cutoverAPI != api || settings.cutoverWorker != worker {
					t.Fatalf("valid plan flags were not accepted: %v", err)
				}
			} else if err == nil || !strings.Contains(err.Error(), cmd.wantError) {
				t.Fatalf("unsafe plan flags were accepted: %v", err)
			}
		})
	}
	var output bytes.Buffer
	if err := writeMySQLScyllaCutoverPlan(t.Context(), "mysql", api, worker, &output); err == nil || output.Len() != 0 {
		t.Fatal("wrong database driver returned a plan")
	}
	if err := writeMySQLScyllaCutoverPlan(t.Context(), "scylladb", api, api, &output); err == nil || output.Len() != 0 {
		t.Fatal("shared API and Worker role returned a plan")
	}
}

func testScyllaCutoverPlanFixture(t *testing.T, digest, previousWorkerRole string, workload *scylladb.MySQLScyllaRecommissionWorkload,
	invoke func(authorization, apiRole, workerRole string) ([]byte, error),
) {
	t.Helper()
	if body, err := invoke(strings.Repeat("0", 64), cutoverFixtureAPIRole, cutoverFixtureWorkerRole); err == nil || len(body) != 0 {
		t.Fatal("cutover planning accepted a different v28 authorization digest")
	}
	if body, err := invoke(digest, cutoverFixtureAPIRole, previousWorkerRole); err == nil || len(body) != 0 {
		t.Fatal("cutover planning accepted the previous Worker role")
	}
	body, err := invoke(digest, cutoverFixtureAPIRole, cutoverFixtureWorkerRole)
	var plan scylladb.MySQLScyllaCutoverPlan
	if err != nil || json.Unmarshal(body, &plan) != nil || plan.Kind != "scylladb-mysql-cutover-plan" || plan.Version != 1 ||
		plan.VerifiedDecisionSHA256 != digest || plan.APIRole != cutoverFixtureAPIRole || plan.WorkerRole != cutoverFixtureWorkerRole ||
		plan.WorkloadRunID != workload.RunID || plan.WorkloadFingerprint != workload.Fingerprint || len(plan.NativeSnapshotSHA256) != 64 ||
		plan.CutoverRelease.Version != 29 || plan.CutoverRelease.Filename != "029_execution_mysql_runtime_cutover.cql" ||
		len(plan.CutoverRelease.SHA256) != 64 ||
		plan.APIGrants.SelectKeyspace != plan.Keyspace || plan.WorkerGrants.SelectKeyspace != plan.Keyspace ||
		len(plan.APIGrants.ModifyTables) != 41 || len(plan.WorkerGrants.ModifyTables) != 18 ||
		plan.RuntimeWriterAuthorized || len(plan.Tables) != 52 {
		t.Fatalf("invalid read-only ordinary runtime cutover plan: %v", err)
	}
	if replay, err := invoke(digest, cutoverFixtureAPIRole, cutoverFixtureWorkerRole); err != nil || !bytes.Equal(body, replay) {
		t.Fatalf("cutover plan replay changed for unchanged evidence: %v", err)
	}
	t.Log("RECOMMISSION_CUTOVER_PLAN verified a read-only plan, stable replay, live Worker refusal and exact authorization")
}
