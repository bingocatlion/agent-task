// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/hex"
	"errors"
	"flag"
	"io"
	"os"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runner"
	"agentflow/internal/runstore/scylladb"
)

const (
	migrationRecoveryBind   = "migration-scylladb-recovery-bind"
	migrationRecoveryIssue  = "migration-scylladb-recovery-issue"
	migrationRecoveryApply  = "migration-scylladb-recovery-apply"
	migrationRecoveryVerify = "migration-scylladb-recovery-verify"
	recoveryRunFlag         = "db-recovery-run"
	recoveryRunnerFlag      = "db-recovery-runner"
	recoveryOwnerFlag       = "db-recovery-owner"
	recoveryAttemptFlag     = "db-recovery-attempt"
	recoveryPublicFlag      = "db-recovery-public-key"
	recoveryUntilFlag       = "db-recovery-until-ms"
	recoveryRootFlag        = "db-recovery-root"
	recoveryRuntimeEnv      = "MANTIS_EXECUTION_RECOVERY_RUNTIME_DSN"
	recoverySeedEnv         = "MANTIS_EXECUTION_RECOVERY_ED25519_SEED"
)

type recoveryFlags struct {
	scope        scylladb.ScyllaMySQLCheckpointScope
	public, root string
	until        int64
}

func (f *recoveryFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.scope.RunID, recoveryRunFlag, "", "exact approved Run")
	fs.StringVar(&f.scope.RunnerID, recoveryRunnerFlag, "", "original Runner")
	fs.Int64Var(&f.scope.RunnerOwnerID, recoveryOwnerFlag, 0, "Runner owner and responsible project user")
	fs.IntVar(&f.scope.NodeAttempt, recoveryAttemptFlag, 0, "approved attempt")
	fs.StringVar(&f.public, recoveryPublicFlag, "", "independently registered one-time Ed25519 public key (hex)")
	fs.Int64Var(&f.until, recoveryUntilFlag, 0, "fixed Unix millisecond recovery deadline")
	fs.StringVar(&f.root, recoveryRootFlag, "", "absolute original Runner workspace root")
}

func isScyllaRecoveryAction(action string) bool {
	switch action {
	case migrationRecoveryBind, migrationRecoveryIssue, migrationRecoveryApply, migrationRecoveryVerify:
		return true
	default:
		return false
	}
}

func (f recoveryFlags) run(ctx context.Context, action string, target *sql.DB, handoff scylladb.MySQLScyllaHandoffIntent, i executionstorage.ScyllaMySQLReturnIntent, out io.Writer) error {
	f.scope.ProjectID = i.Stage.Source.ProjectID
	f.scope.ResponsibleUserID = f.scope.RunnerOwnerID
	public, err := hex.DecodeString(f.public)
	if err != nil || len(public) != ed25519.PublicKeySize {
		return errors.New("SQL 061 requires the exact independently registered Runner public key")
	}
	if (action == migrationRecoveryIssue || action == migrationRecoveryApply) && f.until <= 0 {
		return errors.New("SQL 061 requires the exact recovery deadline")
	}
	session := domain.RecoverySession(public)
	registration := scylladb.RecoveryRegistration{Scope: f.scope, SessionSHA256: session}
	if action == migrationRecoveryBind {
		cfg, err := executionScyllaConfig(true)
		if err != nil {
			return err
		}
		original, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return err
		}
		defer original.Close()
		bound, err := scylladb.BindRecoveryDestination(ctx, mysqlScyllaCandidateConfig(cfg), os.Getenv(scyllaOfflineVerifyPasswordEnv), original, target, handoff, i, registration)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, bound)
	}
	source := func(ctx context.Context, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, string, func(context.Context) error) error) error {
		cfg, err := executionScyllaConfig(true)
		if err != nil {
			return err
		}
		original, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return err
		}
		defer original.Close()
		return registration.WithSource(ctx, mysqlScyllaCandidateConfig(cfg), os.Getenv(scyllaReturnAuditorPasswordEnv), original, handoff, i, consume)
	}
	if action == migrationRecoveryVerify {
		report, err := scylladb.VerifyCommittedMySQLCheckpoint(ctx, target, i, source, f.scope, session)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, report)
	}
	var host scylladb.HostRecovery
	if action == migrationRecoveryApply {
		seed, err := hex.DecodeString(os.Getenv(recoverySeedEnv))
		if err != nil || len(seed) != ed25519.SeedSize || !ed25519.NewKeyFromSeed(seed).Public().(ed25519.PublicKey).Equal(ed25519.PublicKey(public)) {
			return errors.New("SQL 061 Runner registration mismatch")
		}
		defer clear(seed)
		host = func(ctx context.Context, g domain.RunnerRecoveryGrant, t *executionstorage.RecoveryTransaction, src io.Reader) (domain.SignedRunnerRecovery, error) {
			return runner.RecoverOnHost(ctx, f.root, seed, g, t, src)
		}
	}
	report, err := scylladb.RecoverMySQLCheckpoint(ctx, target, i, source, f.scope, session, f.until, action == migrationRecoveryIssue, host)
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, report)
}
