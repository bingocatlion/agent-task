// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"agentflow/internal/executionstorage"
)

func TestMigrationReverseCandidateCLIRequiresExactScope(t *testing.T) {
	intent := executionstorage.MySQLReverseCandidateIntent{
		Candidate: executionstorage.MySQLReverseCandidate{
			ServerUUID: "00000000-0000-0000-0000-000000000001", Database: "fixture",
			WriterAccount: "writer@%", ReaderAccount: "reader@%",
		},
		Forward: executionstorage.MySQLPostgresCutover{
			MySQLPostgresMigrationBatch: executionstorage.MySQLPostgresMigrationBatch{
				ProjectID: "project", BatchID: "batch", SourceSHA256: strings.Repeat("a", 64),
			},
			RuntimeRole: "postgres_runtime",
		},
		ReverseSHA256: strings.Repeat("b", 64),
	}
	const invalidDSN = "fixture-secret-invalid-dsn"
	for _, tc := range []struct {
		name, action, want string
		extra, environment []string
	}{
		{"wrong direction", migrationReverseStageAction, "requires -db-driver postgres", []string{"-db-driver=mysql"}, nil},
		{"incorrect batch", migrationReverseStageAction, "migration batch requires", []string{"-db-migration-batch=invalid batch"}, nil},
		{"missing current source digest", migrationReverseStageAction, "exact SHA-256 from migration-reverse-plan", []string{"-db-reverse-source-sha256="}, nil},
		{"invalid candidate UUID", migrationReverseStageAction, "exact server UUID", []string{"-db-reverse-candidate-server-uuid=wrong"}, nil},
		{"same accounts", migrationReverseVerifyAction, "separate writer and verifier accounts", []string{"-db-reverse-candidate-reader-account=writer@%"}, nil},
		{"generic credential flag", migrationReverseStageAction, "remove -mysql-dsn", []string{"-mysql-dsn=" + invalidDSN}, nil},
		{"stage credentials missing", migrationReverseStageAction, reverseMySQLWriterEnv, nil, []string{reverseMySQLReaderEnv + "=" + invalidDSN}},
		{"verify credentials missing", migrationReverseVerifyAction, reverseMySQLReaderEnv, nil, []string{reverseMySQLWriterEnv + "=" + invalidDSN}},
		{"invalid candidate connection", migrationReverseStageAction, "could not connect to MySQL", nil, []string{reverseMySQLWriterEnv + "=" + invalidDSN}},
		{"positional argument", migrationReverseVerifyAction, "does not accept positional arguments", []string{"unexpected"}, nil},
		{"candidate flags on reverse plan", migrationReversePlanAction, "require migration-reverse-stage or migration-reverse-verify", nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := []string{
				"AGENTFLOW_MYSQL_DSN=" + invalidDSN, "MANTIS_EXECUTION_POSTGRES_DSN=" + invalidDSN,
				reverseMySQLWriterEnv + "=", reverseMySQLReaderEnv + "=", reverseMySQLSourceEnv + "=" + invalidDSN,
				"MANTIS_EXECUTION_POSTGRES_REVERSE_DSN=" + invalidDSN,
			}
			args := append(reverseCandidateCLIFlags(tc.action, intent), tc.extra...)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			cmd := cutoverProcess(t, ctx, append(env, tc.environment...), args...)
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			out, err := cmd.Output()
			if err == nil || len(out) != 0 || !strings.Contains(stderr.String(), tc.want) || strings.Contains(stderr.String(), invalidDSN) {
				t.Fatalf("wanted %q without receipt or exposed credentials: %v %q", tc.want, err, stderr.String())
			}
		})
	}
}

func reverseCandidateCLIFlags(action string, intent executionstorage.MySQLReverseCandidateIntent) []string {
	return []string{
		"-db-driver=postgres", "-db-action=" + action,
		"-db-project=" + intent.Forward.ProjectID, "-db-migration-batch=" + intent.Forward.BatchID,
		"-db-migration-source-sha256=" + intent.Forward.SourceSHA256, "-db-cutover-runtime-role=" + intent.Forward.RuntimeRole,
		"-db-reverse-source-sha256=" + intent.ReverseSHA256, "-db-reverse-candidate-server-uuid=" + intent.Candidate.ServerUUID,
		"-db-reverse-candidate-database=" + intent.Candidate.Database, "-db-reverse-candidate-writer-account=" + intent.Candidate.WriterAccount,
		"-db-reverse-candidate-reader-account=" + intent.Candidate.ReaderAccount,
	}
}
