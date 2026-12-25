// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/go-sql-driver/mysql"
)

const scyllaMigrationInvalidFixtureSecret = "invalid-offline-scylla-fixture-secret"
const scyllaMigrationFixturePrefix = "MANTIS_EXECUTION_TEST_MYSQL_SCYLLADB_"

func TestMySQLScyllaMigrationCLIRequiresExactScope(t *testing.T) {
	for _, test := range []struct {
		action, want string
		args         []string
	}{
		{migrationScyllaPlanAction, "remove -mysql-dsn", []string{"-mysql-dsn=" + scyllaMigrationInvalidFixtureSecret}},
		{migrationScyllaPlanAction, "-db-scylladb-candidate-identity-sha256 cannot be used", []string{"-" + scyllaCandidateIdentityFlag + "=digest"}},
		{migrationScyllaIdentityAction, "-db-scylladb-report-history cannot be used", []string{"-" + scyllaReportHistoryFlag}},
		{string(scylladb.AuthorizeMySQLScyllaHandoff), "-db-scylladb-report-history cannot be used", []string{"-" + scyllaReportHistoryFlag}},
		{migrationScyllaIdentityAction, "-db-project cannot be used", []string{"-db-project=project"}},
		{migrationScyllaVerifyAction, "-db-cutover-runtime-role cannot be used", []string{"-db-cutover-runtime-role=role"}},
		{migrationScyllaStageAction, "-db-mongodb-candidate-database cannot be used", []string{"-db-mongodb-candidate-database=other"}},
		{migrationScyllaStageAction, "-db-scylladb-frozen-insight-coverage cannot be used", []string{"-" + scyllaFrozenInsightFlag}},
		{migrationScyllaVerifyAction, "-db-scylladb-insight-coverage-file cannot be used", []string{"-" + scyllaInsightCoverageFileFlag + "=file"}},
		{migrationScyllaInsightEvidence, "-db-scylladb-runtime-role cannot be used", []string{"-" + scyllaRuntimeRoleFlag + "=role"}},
		{migrationScyllaReportPreflight, "-db-scylladb-report-cutover-preflight-sha256 cannot be used", []string{"-" + scyllaReportPreflightSHAFlag + "=digest"}},
		{migrationScyllaReportApprove, "-db-scylladb-report-cutover-approval-sha256 cannot be used", []string{"-" + scyllaReportApprovalSHAFlag + "=digest"}},
		{migrationScyllaVerifyAction, "does not accept positional arguments", []string{"extra"}},
		{"status", "-db-scylladb-* flags require", []string{"-" + scyllaSourceIdentityFlag + "=digest"}},
	} {
		fs := flag.NewFlagSet(test.action, flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		registerMySQLScyllaMigrationFlags(fs)
		for _, option := range []string{"mysql-dsn", "db-project", "db-cutover-runtime-role", "db-mongodb-candidate-database"} {
			fs.String(option, "", "")
		}
		if err := fs.Parse(test.args); err != nil {
			t.Fatal(err)
		}
		if err := validateMySQLScyllaCommandFlags(fs, test.action); err == nil || !strings.Contains(err.Error(), test.want) ||
			strings.Contains(err.Error(), scyllaMigrationInvalidFixtureSecret) {
			t.Fatalf("%s did not reject its foreign input without credentials: %v", test.action, err)
		}
	}
	for _, action := range []string{migrationScyllaPlanAction, migrationScyllaStageAction, migrationScyllaVerifyAction,
		string(scylladb.AbortMySQLScyllaHandoff), migrationScyllaHandoffVerify, migrationScyllaInsightEvidence,
		migrationScyllaReportApprove, migrationScyllaReportVerify, migrationScyllaReportAuthorize} {
		fs := flag.NewFlagSet(action, flag.ContinueOnError)
		settings := registerMySQLScyllaMigrationFlags(fs)
		if err := fs.Parse([]string{"-" + scyllaReportHistoryFlag}); err != nil {
			t.Fatal(err)
		}
		if err := validateMySQLScyllaCommandFlags(fs, action); err != nil || !settings.reportHistory {
			t.Fatalf("%s did not accept the offline history scope: %v", action, err)
		}
	}
	t.Setenv(scyllaMigrationSourceEnv, "")
	t.Setenv("AGENTFLOW_MYSQL_DSN", scyllaMigrationInvalidFixtureSecret)
	t.Setenv(scyllaOfflineStagePasswordEnv, "")
	t.Setenv(scyllaOfflineVerifyPasswordEnv, "")
	t.Setenv(executionScyllaEnv+"PORT", "invalid-fixture-port")
	ids := &mysqlScyllaMigrationFlags{sourceIdentity: strings.Repeat("a", 64), candidateIdentity: strings.Repeat("b", 64)}
	sourceSHA := strings.Repeat("c", 64)
	for _, test := range []struct {
		action, driver, project, batch, sourceSHA, want string
	}{
		{migrationScyllaPlanAction, "scylladb", "project", "", "", "requires -db-driver mysql"},
		{migrationScyllaPlanAction, "mysql", "", "", "", "requires one exact project ID"},
		{migrationScyllaPlanAction, "mysql", "project", "", "", scyllaMigrationSourceEnv},
		{migrationScyllaIdentityAction, "mysql", "", "", "", "requires -db-driver scylladb"},
		{migrationScyllaStageAction, "scylladb", "project", "", sourceSHA, "one exact project, batch"},
		{migrationScyllaStageAction, "scylladb", "project", "batch", "invalid", "approved source and candidate digests"},
		{migrationScyllaStageAction, "scylladb", "project", "batch", sourceSHA, scyllaOfflineStagePasswordEnv},
		{migrationScyllaVerifyAction, "scylladb", "project", "batch", sourceSHA, scyllaOfflineVerifyPasswordEnv},
		{migrationScyllaReportPreflight, "scylladb", "project", "batch", sourceSHA, "requires -db-scylladb-report-history"},
		{migrationScyllaInsightEvidence, "scylladb", "project", "batch", sourceSHA, "requires -db-scylladb-report-history"},
	} {
		var out bytes.Buffer
		err := writeMySQLScyllaMigration(t.Context(), test.driver, test.action, test.project, test.batch, test.sourceSHA, ids, &out)
		if err == nil || !strings.Contains(err.Error(), test.want) || strings.Contains(err.Error(), scyllaMigrationInvalidFixtureSecret) || out.Len() != 0 {
			t.Fatalf("%s did not reject invalid direction or scope before opening an endpoint: %v", test.action, err)
		}
	}
}

type mysqlScyllaFixtureCLI struct {
	binary, makeRoot, workdir, source string
	config                            map[string]string
	secrets                           []string
}

func newMySQLScyllaFixtureCLI(t *testing.T, config map[string]string) *mysqlScyllaFixtureCLI {
	t.Helper()
	binary := os.Getenv(scyllaMigrationFixturePrefix + "CLI")
	makeRoot := os.Getenv(scyllaMigrationFixturePrefix + "MAKE_ROOT")
	if binary == "" {
		if makeRoot != "" {
			t.Fatal("ScyllaDB migration Make fixture requires an absolute native execution binary")
		}
		return nil
	}
	if info, err := os.Stat(binary); !filepath.IsAbs(binary) || err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		t.Fatal("ScyllaDB migration fixture requires an absolute executable mantis-execution path")
	}
	if makeRoot != "" {
		if info, err := os.Stat(filepath.Join(makeRoot, "Makefile")); !filepath.IsAbs(makeRoot) || err != nil || !info.Mode().IsRegular() {
			t.Fatal("ScyllaDB migration Make fixture requires the absolute LoopForge worktree")
		}
	}
	source := config["SOURCE_READER_DSN"]
	dsn, err := mysql.ParseDSN(source)
	if err != nil {
		t.Fatal("invalid disposable MySQL source fixture")
	}
	return &mysqlScyllaFixtureCLI{binary: binary, makeRoot: makeRoot, workdir: t.TempDir(), source: source, config: config,
		secrets: []string{source, dsn.Passwd, config["ADMIN_PASSWORD"], config["STAGE_PASSWORD"], config["VERIFY_PASSWORD"],
			scyllaMigrationInvalidFixtureSecret}}
}

func mysqlScyllaFixtureArgs(action string, intent scylladb.MySQLScyllaProjectMigration) []string {
	args := []string{"-db-action=" + action}
	if intent.ReportHistory && action != migrationScyllaIdentityAction {
		args = append(args, "-"+scyllaReportHistoryFlag)
	}
	switch action {
	case migrationScyllaPlanAction:
		return append(args, "-db-driver=mysql", "-db-project="+intent.ProjectID)
	case migrationScyllaIdentityAction:
		return append(args, "-db-driver=scylladb")
	default:
		return append(args, "-db-driver=scylladb", "-db-project="+intent.ProjectID, "-db-migration-batch="+intent.BatchID,
			"-db-migration-source-sha256="+intent.SourceSHA256, "-"+scyllaSourceIdentityFlag+"="+intent.SourceIdentitySHA256,
			"-"+scyllaCandidateIdentityFlag+"="+intent.TargetIdentitySHA256)
	}
}

func (cli *mysqlScyllaFixtureCLI) environment(action, source string) []string {
	cfg := cli.config
	// Leave the source variable genuinely absent for the source-free replay.
	env := slices.DeleteFunc(os.Environ(), func(value string) bool {
		return strings.HasPrefix(value, scyllaMigrationSourceEnv+"=")
	})
	if source != "" {
		env = append(env, scyllaMigrationSourceEnv+"="+source)
	}
	stagePassword, verifyPassword := scyllaMigrationInvalidFixtureSecret, scyllaMigrationInvalidFixtureSecret
	switch action {
	case migrationScyllaStageAction:
		stagePassword = cfg["STAGE_PASSWORD"]
	case migrationScyllaVerifyAction, migrationScyllaReportPreflight, migrationScyllaInsightEvidence,
		migrationScyllaReportApprove, migrationScyllaReportVerify, migrationScyllaReportAuthorize:
		verifyPassword = cfg["VERIFY_PASSWORD"]
	}
	return append(env,
		"AGENTFLOW_MYSQL_DSN="+scyllaMigrationInvalidFixtureSecret,
		"MANTIS_SCYLLADB_KEYSPACE=mantis",
		executionScyllaEnv+"HOSTS="+cfg["HOST"], executionScyllaEnv+"PORT="+cfg["PORT"],
		executionScyllaEnv+"DATACENTER="+cfg["DATACENTER"], executionScyllaEnv+"KEYSPACE="+cfg["KEYSPACE"],
		executionScyllaEnv+"TLS_SERVER_NAME="+cfg["SERVER_NAME"], executionScyllaEnv+"CA_FILE="+cfg["CA_FILE"],
		executionScyllaEnv+"DEVELOPMENT=false",
		executionScyllaEnv+"MIGRATION_USERNAME=invalid_role", executionScyllaEnv+"MIGRATION_PASSWORD="+scyllaMigrationInvalidFixtureSecret,
		scyllaOfflineEnv+"ADMIN_USERNAME="+cfg["ADMIN_USERNAME"], scyllaOfflineEnv+"ADMIN_PASSWORD="+cfg["ADMIN_PASSWORD"],
		scyllaOfflineEnv+"STAGE_USERNAME="+cfg["STAGE_USERNAME"], scyllaOfflineStagePasswordEnv+"="+stagePassword,
		scyllaOfflineEnv+"VERIFY_USERNAME="+cfg["VERIFY_USERNAME"], scyllaOfflineVerifyPasswordEnv+"="+verifyPassword)
}

func (cli *mysqlScyllaFixtureCLI) run(ctx context.Context, action string, intent scylladb.MySQLScyllaProjectMigration,
	source string, options ...string,
) ([]byte, error) {
	cmd := exec.CommandContext(ctx, cli.binary, append(mysqlScyllaFixtureArgs(action, intent), options...)...)
	cmd.Dir, cmd.Env = cli.workdir, cli.environment(action, source)
	return cli.output(cmd)
}

func (cli *mysqlScyllaFixtureCLI) make(ctx context.Context, action string, intent scylladb.MySQLScyllaProjectMigration,
	source string,
) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "make", "--no-print-directory", "mantis-execution-db-"+strings.TrimPrefix(action, "migration-"))
	cmd.Dir = cli.makeRoot
	cmd.Env = append(cli.environment(action, source),
		"MANTIS_OUT="+filepath.Join(cli.workdir, "unused-build-output"),
		scyllaOfflineEnv+"BINARY="+cli.binary,
		scyllaOfflineEnv+"PROJECT_ID="+intent.ProjectID, scyllaOfflineEnv+"BATCH_ID="+intent.BatchID,
		scyllaOfflineEnv+"SOURCE_SHA256="+intent.SourceSHA256, scyllaOfflineEnv+"SOURCE_IDENTITY_SHA256="+intent.SourceIdentitySHA256,
		scyllaOfflineEnv+"CANDIDATE_IDENTITY_SHA256="+intent.TargetIdentitySHA256,
		scyllaOfflineEnv+"REPORT_HISTORY="+strconv.FormatBool(intent.ReportHistory))
	return cli.output(cmd)
}

func (cli *mysqlScyllaFixtureCLI) output(cmd *exec.Cmd) ([]byte, error) {
	for _, secret := range cli.secrets {
		for _, arg := range cmd.Args {
			if secret != "" && strings.Contains(arg, secret) {
				return nil, errors.New("ScyllaDB migration process received a fixture credential in argv")
			}
		}
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	for _, secret := range cli.secrets {
		if secret != "" && (bytes.Contains(out, []byte(secret)) || bytes.Contains(stderr.Bytes(), []byte(secret))) {
			return nil, errors.New("ScyllaDB migration command printed a fixture credential")
		}
	}
	if err != nil {
		if len(out) != 0 {
			return nil, errors.New("ScyllaDB migration command printed a receipt on failure")
		}
		return nil, fmt.Errorf("ScyllaDB migration command failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	if len(out) == 0 || out[len(out)-1] != '\n' || bytes.Count(out, []byte("\n")) != 1 || !json.Valid(out) {
		return nil, errors.New("ScyllaDB migration command stdout must contain one JSON receipt")
	}
	return out, nil
}

func (cli *mysqlScyllaFixtureCLI) receipt(ctx context.Context, action string, intent scylladb.MySQLScyllaProjectMigration,
	source string,
) (scylladb.MySQLScyllaProjectReceipt, []byte, error) {
	out, err := cli.run(ctx, action, intent, source)
	var receipt scylladb.MySQLScyllaProjectReceipt
	if err != nil {
		return receipt, nil, err
	}
	err = json.Unmarshal(out, &receipt)
	return receipt, out, err
}

func (cli *mysqlScyllaFixtureCLI) assertPlanAndIdentity(t *testing.T, plan executionstorage.MySQLMongoProjectExportPlan,
	intent scylladb.MySQLScyllaProjectMigration,
) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	plan.Kind = "mysql-scylladb-project-export"
	planBytes, err := cli.run(ctx, migrationScyllaPlanAction, intent, cli.source)
	var reportedPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(planBytes, &reportedPlan) != nil || reportedPlan != plan {
		t.Fatalf("native CLI changed the exact read-only source plan: %v", err)
	}
	identityBytes, err := cli.run(ctx, migrationScyllaIdentityAction, intent, scyllaMigrationInvalidFixtureSecret)
	var identity mysqlScyllaCandidateIdentityReport
	if err != nil || json.Unmarshal(identityBytes, &identity) != nil || identity.Kind != "mysql-scylladb-candidate-identity" ||
		identity.Version != 1 || identity.Keyspace != cli.config["KEYSPACE"] || identity.CandidateIdentitySHA256 != intent.TargetIdentitySHA256 {
		t.Fatalf("native CLI changed the exact candidate identity: %v", err)
	}
	if cli.makeRoot != "" {
		cli.assertMakeBytes(t, ctx, migrationScyllaPlanAction, intent, cli.source, planBytes)
		cli.assertMakeBytes(t, ctx, migrationScyllaIdentityAction, intent, scyllaMigrationInvalidFixtureSecret, identityBytes)
		missingScope := intent
		missingScope.ProjectID = ""
		if _, err := cli.make(ctx, migrationScyllaPlanAction, missingScope, ""); err == nil || !strings.Contains(err.Error(), "requires one exact project") {
			t.Fatalf("Make source planning accepted missing project scope: %v", err)
		}
	}
}

func (cli *mysqlScyllaFixtureCLI) assertExactReplay(t *testing.T, intent scylladb.MySQLScyllaProjectMigration, expected []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if len(expected) == 0 {
		t.Fatal("native stage returned no original receipt bytes")
	}
	for _, source := range []string{"", scyllaMigrationInvalidFixtureSecret} {
		out, err := cli.run(ctx, migrationScyllaStageAction, intent, source)
		if err != nil || !bytes.Equal(out, expected) {
			t.Fatalf("native stage did not replay the exact receipt with unset or invalid MySQL credentials: %v", err)
		}
	}
	out, err := cli.run(ctx, migrationScyllaVerifyAction, intent, scyllaMigrationInvalidFixtureSecret)
	if err != nil || !bytes.Equal(out, expected) {
		t.Fatalf("native verifier did not emit the exact receipt using its independent reader: %v", err)
	}
	if cli.makeRoot != "" {
		cli.assertMakeBytes(t, ctx, migrationScyllaStageAction, intent, "", expected)
		cli.assertMakeBytes(t, ctx, migrationScyllaVerifyAction, intent, scyllaMigrationInvalidFixtureSecret, expected)
		if _, err := os.Stat(filepath.Join(cli.workdir, "unused-build-output")); !os.IsNotExist(err) {
			t.Fatal("ScyllaDB migration Make rebuilt despite receiving a packaged binary")
		}
	}
}

func (cli *mysqlScyllaFixtureCLI) assertMakeBytes(t *testing.T, ctx context.Context, action string,
	intent scylladb.MySQLScyllaProjectMigration, source string, expected []byte,
) {
	t.Helper()
	out, err := cli.make(ctx, action, intent, source)
	if err != nil || !bytes.Equal(out, expected) {
		t.Fatalf("Make %s did not emit the exact native CLI JSON bytes: %v", action, err)
	}
}

func (cli *mysqlScyllaFixtureCLI) assertRuntimeBlocked(t *testing.T) {
	t.Helper()
	for _, role := range []string{"api", "worker"} {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		cmd := exec.CommandContext(ctx, cli.binary, "-db-driver=scylladb", "-role="+role, "-addr=127.0.0.1:0")
		cmd.Dir = cli.workdir
		cmd.Env = append(cli.environment("", ""),
			executionScyllaEnv+"USERNAME="+cli.config["ADMIN_USERNAME"], executionScyllaEnv+"PASSWORD="+cli.config["ADMIN_PASSWORD"],
			"AGENTFLOW_SESSION_SECRET="+scyllaMigrationInvalidFixtureSecret, "AGENTFLOW_HTTP_PORT=8080",
			"WORKER_LEASE_TTL=30s", "WORKER_POLL_INTERVAL=500ms")
		out, err := cli.output(cmd)
		cancel()
		if err == nil || len(out) != 0 || !strings.Contains(err.Error(), "execution candidate is reserved for offline MySQL import") ||
			strings.Contains(err.Error(), " ready ") {
			t.Fatalf("native %s process crossed the offline candidate startup fence: %v", role, err)
		}
	}
}
