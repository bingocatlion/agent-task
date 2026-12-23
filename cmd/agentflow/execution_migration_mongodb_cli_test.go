// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"
)

const mongoMigrationInvalidFixtureSecret = "offline-fixture-invalid-secret"

const mongoMigrationFixtureArgs = "MANTIS_TEST_MYSQL_MONGODB_CLI_ARGS"

func TestMySQLMongoMigrationCLIProcess(t *testing.T) {
	raw := os.Getenv(mongoMigrationFixtureArgs)
	if raw == "" {
		t.Skip("MongoDB migration command child")
	}
	var args []string
	if err := json.Unmarshal([]byte(raw), &args); err != nil {
		t.Fatal(err)
	}
	os.Args = append([]string{os.Args[0]}, args...)
	flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	main()
	os.Exit(0)
}

func mysqlMongoMigrationCLIProcess(t *testing.T, ctx context.Context, env []string, args []string) *exec.Cmd {
	t.Helper()
	encoded, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestMySQLMongoMigrationCLIProcess$")
	cmd.Dir = t.TempDir()
	cmd.Env = append(os.Environ(), mongoMigrationFixtureArgs+"="+string(encoded))
	cmd.Env = append(cmd.Env, env...)
	return cmd
}

func TestMySQLMongoMigrationCLIRequiresExactScope(t *testing.T) {
	candidate := executionmongo.MySQLMongoCandidate{
		Database: "candidate", JournalDatabase: "journal", IdentitySHA256: strings.Repeat("a", 64),
		Administrator: executionmongo.MongoMigrationAccount{User: "admin", Database: "admin"},
		Stager:        executionmongo.MongoMigrationAccount{User: "stage", Database: "admin"},
		Reader:        executionmongo.MongoMigrationAccount{User: "reader", Database: "admin"},
	}
	intent := executionmongo.MySQLMongoProjectMigration{ProjectID: "project", BatchID: "batch",
		SourceIdentitySHA256: strings.Repeat("b", 64), SourceSHA256: strings.Repeat("c", 64), TargetIdentitySHA256: candidate.IdentitySHA256}
	for _, test := range []struct {
		name, action, want string
		extra, env         []string
	}{
		{"wrong source driver", migrationMongoPlanAction, "requires -db-driver mysql", []string{"-db-driver=mongodb"}, nil},
		{"wrong target driver", migrationMongoStageAction, "requires -db-driver mongodb", []string{"-db-driver=mysql"}, nil},
		{"MR history flag rejected by verify", migrationMongoVerifyAction, "-" + mongoMRHistoryFlag + " cannot be used", []string{"-" + mongoMRHistoryFlag}, nil},
		{"Insight history flag rejected by verify", migrationMongoVerifyAction, "-" + mongoInsightHistoryFlag + " cannot be used", []string{"-" + mongoInsightHistoryFlag}, nil},
		{"MR history flag rejected by startup", "status", "-db-mongodb-* flags require", []string{"-" + mongoMRHistoryFlag}, nil},
		{"reverse catalog needs dedicated credentials", migrationMongoReverseCandidateInit, mongoReverseMySQLCandidateAdminEnv, nil, nil},
		{"reverse catalog rejects source options", migrationMongoReverseCandidateInit, "-db-project cannot be used", []string{"-db-project=foreign"}, nil},
		{"missing project", migrationMongoPlanAction, "requires one exact project ID", []string{"-db-project="}, nil},
		{"missing batch", migrationMongoStageAction, "one exact project, batch", []string{"-db-migration-batch="}, nil},
		{"invalid source SHA", migrationMongoStageAction, "one exact project, batch", []string{"-db-migration-source-sha256=invalid"}, nil},
		{"invalid source identity", migrationMongoVerifyAction, "one exact project, batch", []string{"-" + mongoSourceIdentityFlag + "=invalid"}, nil},
		{"invalid candidate identity", migrationMongoVerifyAction, "exact candidate and journal database identities", []string{"-" + mongoCandidateIdentityFlag + "=invalid"}, nil},
		{"shared journal", migrationMongoIdentityAction, "two distinct exact database names", []string{"-" + mongoJournalDatabaseFlag + "=candidate"}, nil},
		{"malformed account", migrationMongoVerifyAction, "user@authenticationDatabase", []string{"-" + mongoReaderAccountFlag + "=anonymous"}, nil},
		{"same roles", migrationMongoStageAction, "distinct DBA, staging and verification accounts", []string{"-" + mongoReaderAccountFlag + "=stage@admin"}, nil},
		{"generic DSN flag", migrationMongoStageAction, "remove -mysql-dsn", []string{"-mysql-dsn=" + mongoMigrationInvalidFixtureSecret}, nil},
		{"generic source environment is ignored", migrationMongoPlanAction, mongoMigrationSourceEnv, nil, nil},
		{"invalid source does not leak", migrationMongoPlanAction, "could not connect to the original MySQL", nil, []string{mongoMigrationSourceEnv + "=" + mongoMigrationInvalidFixtureSecret}},
		{"stage requires correct URI setting", migrationMongoStageAction, mongoMigrationStagerEnv, nil, []string{mongoMigrationReaderEnv + "=" + mongoMigrationInvalidFixtureSecret}},
		{"verification ignores source and stager", migrationMongoVerifyAction, mongoMigrationReaderEnv, nil, []string{
			mongoMigrationSourceEnv + "=" + mongoMigrationInvalidFixtureSecret, mongoMigrationStagerEnv + "=" + mongoMigrationInvalidFixtureSecret}},
		{"identity uses verifier setting", migrationMongoIdentityAction, mongoMigrationReaderEnv, nil, []string{mongoMigrationStagerEnv + "=" + mongoMigrationInvalidFixtureSecret}},
		{"invalid verifier URI does not leak", migrationMongoVerifyAction, "invalid MongoDB execution URI", nil, []string{mongoMigrationReaderEnv + "=" + mongoMigrationInvalidFixtureSecret}},
		{"foreign cutover flag", migrationMongoStageAction, "-db-cutover-runtime-role cannot be used", []string{"-db-cutover-runtime-role=role"}, nil},
		{"positional argument", migrationMongoVerifyAction, "does not accept positional arguments", []string{"extra"}, nil},
		{"batch flag forbidden for identity", migrationMongoIdentityAction, "-db-migration-batch cannot be used", []string{"-db-migration-batch="}, nil},
		{"candidate flag forbidden for plan", migrationMongoPlanAction, "-" + mongoCandidateDatabaseFlag + " cannot be used", []string{"-" + mongoCandidateDatabaseFlag + "="}, nil},
		{"candidate flag forbidden for other paths", "status", "-db-mongodb-* flags require", []string{"-" + mongoCandidateDatabaseFlag + "="}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := append([]string{
				"AGENTFLOW_MYSQL_DSN=" + mongoMigrationInvalidFixtureSecret, "MANTIS_EXECUTION_MONGODB_URI=" + mongoMigrationInvalidFixtureSecret,
				mongoMigrationSourceEnv + "=", mongoMigrationStagerEnv + "=", mongoMigrationReaderEnv + "=", mongoReverseMySQLCandidateAdminEnv + "=",
			}, test.env...)
			args := append(mysqlMongoMigrationCLIArgs(test.action, candidate, intent), test.extra...)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			cmd := mysqlMongoMigrationCLIProcess(t, ctx, env, args)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err == nil || len(out) != 0 || !strings.Contains(stderr.String(), test.want) || strings.Contains(stderr.String(), mongoMigrationInvalidFixtureSecret) {
				t.Fatalf("expected %q without receipt or exposed credentials: %v %q", test.want, err, stderr.String())
			}
		})
	}
}

func mysqlMongoMigrationCLIArgs(action string, candidate executionmongo.MySQLMongoCandidate, intent executionmongo.MySQLMongoProjectMigration) []string {
	switch action {
	case migrationMongoReverseCandidateInit:
		return []string{"-db-action=" + action, "-db-driver=mongodb",
			"-" + mongoReverseTargetUUIDFlag + "=aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee", "-" + mongoReverseTargetDBFlag + "=candidate"}
	case migrationMongoPlanAction:
		return []string{"-db-action=" + action, "-db-driver=mysql", "-db-project=" + intent.ProjectID}
	case migrationMongoIdentityAction:
		return []string{"-db-action=" + action, "-db-driver=mongodb", "-" + mongoCandidateDatabaseFlag + "=" + candidate.Database,
			"-" + mongoJournalDatabaseFlag + "=" + candidate.JournalDatabase}
	case migrationMongoStageAction, migrationMongoVerifyAction, migrationMongoHandoffVerify,
		string(executionmongo.AuthorizeMySQLMongoHandoff), string(executionmongo.AbortMySQLMongoHandoff),
		migrationMongoProvisionInsight, migrationMongoVerifyInsightProvision, migrationMongoFamilyHandoffPreflight,
		migrationMongoApproveInsightAliases, migrationMongoVerifyInsightAliasApproval:
		return []string{"-db-action=" + action, "-db-driver=mongodb",
			"-db-project=" + intent.ProjectID, "-db-migration-batch=" + intent.BatchID, "-db-migration-source-sha256=" + intent.SourceSHA256,
			"-" + mongoSourceIdentityFlag + "=" + intent.SourceIdentitySHA256, "-" + mongoCandidateIdentityFlag + "=" + intent.TargetIdentitySHA256,
			"-" + mongoCandidateDatabaseFlag + "=" + candidate.Database, "-" + mongoJournalDatabaseFlag + "=" + candidate.JournalDatabase,
			"-" + mongoAdminAccountFlag + "=" + mongoMigrationFixtureAccount(candidate.Administrator),
			"-" + mongoStagerAccountFlag + "=" + mongoMigrationFixtureAccount(candidate.Stager),
			"-" + mongoReaderAccountFlag + "=" + mongoMigrationFixtureAccount(candidate.Reader),
		}
	default:
		return []string{"-db-action=" + action}
	}
}

func mongoMigrationFixtureAccount(account executionmongo.MongoMigrationAccount) string {
	return account.User + "@" + account.Database
}

type mysqlMongoMigrationFixtureCLI struct {
	binary, workdir, source, stager, reader string
	candidate                               executionmongo.MySQLMongoCandidate
}

func newMySQLMongoMigrationFixtureCLI(t *testing.T, config map[string]string, candidate executionmongo.MySQLMongoCandidate) *mysqlMongoMigrationFixtureCLI {
	t.Helper()
	binary := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_CLI")
	if binary == "" {
		if os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MAKE_ROOT") != "" {
			t.Fatal("Make fixture requires the separately linked MongoDB migration CLI binary")
		}
		return nil
	}
	if info, err := os.Stat(binary); !filepath.IsAbs(binary) || err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		t.Fatal("MongoDB migration fixture requires an absolute executable mantis-execution path")
	}
	return &mysqlMongoMigrationFixtureCLI{binary: binary, workdir: t.TempDir(), source: config["SOURCE_READER_DSN"],
		stager: config["MONGO_STAGER_URI"], reader: config["MONGO_READER_URI"], candidate: candidate}
}

func (cli *mysqlMongoMigrationFixtureCLI) environment(action, source string) []string {
	stager, reader := mongoMigrationInvalidFixtureSecret, mongoMigrationInvalidFixtureSecret
	switch action {
	case migrationMongoStageAction:
		stager = cli.stager
	case migrationMongoVerifyAction, migrationMongoIdentityAction, migrationMongoFamilyHandoffPreflight:
		reader = cli.reader
	}
	env := []string{
		"AGENTFLOW_MYSQL_DSN=" + mongoMigrationInvalidFixtureSecret, "MANTIS_EXECUTION_MONGODB_URI=" + mongoMigrationInvalidFixtureSecret,
		"MANTIS_EXECUTION_MONGODB_MIGRATION_URI=" + mongoMigrationInvalidFixtureSecret, "MANTIS_MONGODB_URI=", "MANTIS_MONGODB_DATABASE=",
		mongoMigrationSourceEnv + "=" + source, mongoMigrationStagerEnv + "=" + stager, mongoMigrationReaderEnv + "=" + reader,
	}
	if action == migrationMongoFamilyHandoffPreflight {
		env = append(env, mongoMigrationHandoffEnv+"="+cli.stager)
	}
	return env
}

func (cli *mysqlMongoMigrationFixtureCLI) run(ctx context.Context, action string, intent executionmongo.MySQLMongoProjectMigration,
	source string, extra ...string,
) ([]byte, error) {
	args := append(mysqlMongoMigrationCLIArgs(action, cli.candidate, intent), extra...)
	cmd := exec.CommandContext(ctx, cli.binary, args...)
	cmd.Dir = cli.workdir
	cmd.Env = append(os.Environ(), cli.environment(action, source)...)
	return cli.output(cmd)
}

func (cli *mysqlMongoMigrationFixtureCLI) output(cmd *exec.Cmd) ([]byte, error) {
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	for _, secret := range []string{cli.source, cli.stager, cli.reader, mongoMigrationInvalidFixtureSecret} {
		if secret != "" && (bytes.Contains(out, []byte(secret)) || bytes.Contains(stderr.Bytes(), []byte(secret))) {
			return nil, errors.New("MongoDB migration command printed a fixture credential")
		}
	}
	if err != nil {
		if len(out) != 0 {
			return nil, errors.New("MongoDB migration command printed a receipt on failure")
		}
		return nil, fmt.Errorf("MongoDB migration command failed: %w (%s)", err, strings.TrimSpace(stderr.String()))
	}
	if len(out) == 0 || out[len(out)-1] != '\n' || bytes.Count(out, []byte("\n")) != 1 || !json.Valid(out) {
		return nil, errors.New("MongoDB migration command stdout must contain one JSON receipt")
	}
	return out, nil
}

func (cli *mysqlMongoMigrationFixtureCLI) planAndIdentity(t *testing.T, plan executionstorage.MySQLMongoProjectExportPlan, intent executionmongo.MySQLMongoProjectMigration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	out, err := cli.run(ctx, migrationMongoPlanAction, intent, cli.source)
	var reportedPlan executionstorage.MySQLMongoProjectExportPlan
	if err != nil || json.Unmarshal(out, &reportedPlan) != nil || reportedPlan != plan {
		t.Fatalf("production CLI did not reproduce the exact read-only source plan: %v", err)
	}
	out, err = cli.run(ctx, migrationMongoIdentityAction, intent, mongoMigrationInvalidFixtureSecret)
	var identity mysqlMongoCandidateIdentityReport
	if err != nil || json.Unmarshal(out, &identity) != nil || identity.Kind != "mysql-mongodb-candidate-identity" ||
		identity.Version != 1 || identity.Database != cli.candidate.Database || identity.JournalDatabase != cli.candidate.JournalDatabase ||
		identity.CandidateIdentitySHA256 != cli.candidate.IdentitySHA256 {
		t.Fatalf("production CLI did not reproduce the exact candidate identity: %v", err)
	}
}

func (cli *mysqlMongoMigrationFixtureCLI) receipt(ctx context.Context, action string, intent executionmongo.MySQLMongoProjectMigration,
	source string,
) (executionmongo.MySQLMongoProjectReceipt, error) {
	out, err := cli.run(ctx, action, intent, source)
	var receipt executionmongo.MySQLMongoProjectReceipt
	if err != nil {
		return receipt, err
	}
	err = json.Unmarshal(out, &receipt)
	return receipt, err
}

func (cli *mysqlMongoMigrationFixtureCLI) assertExactReplay(t *testing.T, intent executionmongo.MySQLMongoProjectMigration,
	receipt executionmongo.MySQLMongoProjectReceipt,
) {
	t.Helper()
	if cli == nil {
		return
	}
	expected, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal(err)
	}
	expected = append(expected, '\n')
	for _, source := range []string{"", mongoMigrationInvalidFixtureSecret} {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		out, err := cli.run(ctx, migrationMongoStageAction, intent, source)
		cancel()
		if err != nil || !bytes.Equal(out, expected) {
			t.Fatalf("production CLI did not replay the exact bytes without its MySQL source: %v", err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	out, err := cli.run(ctx, migrationMongoVerifyAction, intent, mongoMigrationInvalidFixtureSecret)
	cancel()
	if err != nil || !bytes.Equal(out, expected) {
		t.Fatalf("production verification CLI did not read the exact bytes with only its independent reader: %v", err)
	}
	cli.assertMakeReplay(t, intent, expected)
}

func (cli *mysqlMongoMigrationFixtureCLI) assertMakeReplay(t *testing.T, intent executionmongo.MySQLMongoProjectMigration, expected []byte) {
	t.Helper()
	root := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_MONGODB_MAKE_ROOT")
	if root == "" {
		return
	}
	if info, err := os.Stat(filepath.Join(root, "Makefile")); !filepath.IsAbs(root) || err != nil || !info.Mode().IsRegular() {
		t.Fatal("MongoDB migration Make fixture requires the absolute LoopForge worktree")
	}
	outDir := t.TempDir()
	for _, action := range []string{migrationMongoStageAction, migrationMongoVerifyAction} {
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
		cmd := exec.CommandContext(ctx, "make", "--no-print-directory", "mantis-execution-db-"+strings.TrimPrefix(action, "migration-"))
		cmd.Dir = root
		cmd.Env = append(os.Environ(), cli.environment(action, mongoMigrationInvalidFixtureSecret)...)
		cmd.Env = append(cmd.Env, "MANTIS_OUT="+outDir)
		for _, value := range []string{
			"PROJECT_ID=" + intent.ProjectID, "BATCH_ID=" + intent.BatchID,
			"SOURCE_SHA256=" + intent.SourceSHA256, "SOURCE_IDENTITY_SHA256=" + intent.SourceIdentitySHA256,
			"CANDIDATE_DATABASE=" + cli.candidate.Database, "JOURNAL_DATABASE=" + cli.candidate.JournalDatabase,
			"CANDIDATE_IDENTITY_SHA256=" + cli.candidate.IdentitySHA256,
			"ADMIN_ACCOUNT=" + mongoMigrationFixtureAccount(cli.candidate.Administrator),
			"STAGE_ACCOUNT=" + mongoMigrationFixtureAccount(cli.candidate.Stager),
			"READER_ACCOUNT=" + mongoMigrationFixtureAccount(cli.candidate.Reader),
		} {
			cmd.Env = append(cmd.Env, "MANTIS_EXECUTION_MONGODB_OFFLINE_"+value)
		}
		out, err := cli.output(cmd)
		cancel()
		if err != nil || !bytes.Equal(out, expected) {
			t.Fatalf("linked Make %s did not emit the exact receipt bytes: %v", action, err)
		}
	}
}
