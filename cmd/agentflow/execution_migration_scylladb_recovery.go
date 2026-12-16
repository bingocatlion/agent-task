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
	"agentflow/internal/repo"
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

	migrationActivationBaselineCommit = "migration-scylladb-activation-baseline-commit"
	migrationActivationBaselineVerify = "migration-scylladb-activation-baseline-verify"
	activationBaselineRecoveryFlag    = "db-scylladb-activation-verified-recovery-sha256"
	activationBaselineRuntimeFlag     = "db-scylladb-activation-prospective-runtime-account"
	migrationOrdinaryReturnPrepare    = "migration-scylladb-ordinary-return-prepare"
	migrationOrdinaryReturnVerify     = "migration-scylladb-ordinary-return-verify"
	ordinaryReturnBaselineFlag        = "db-scylladb-ordinary-return-verified-baseline-sha256"
	ordinaryReturnAPIFlag             = "db-scylladb-ordinary-return-prospective-api-account"
	migrationFirstWriteGrantPlan      = "migration-scylladb-first-write-grants-plan"
	migrationFirstWriteGrantCommit    = "migration-scylladb-first-write-grants-commit"
	migrationFirstWriteGrantVerify    = "migration-scylladb-first-write-grants-verify"
	firstWriteGrantDecisionFlag       = "db-scylladb-first-write-verified-decision-sha256"
	firstWriteCheckpointFlag          = "db-scylladb-first-write-workspace-checkpoints"
	migrationRuntimeAuthorityCommit   = "migration-scylladb-runtime-authorize"
	migrationRuntimeAuthorityVerify   = "migration-scylladb-runtime-verify"
	migrationRuntimePostWriteAudit    = "migration-scylladb-runtime-post-write-audit"
	migrationRuntimeRestorePlan       = "migration-scylladb-runtime-restore-plan"
	migrationRuntimeRestoreApply      = "migration-scylladb-runtime-restore-apply"
	migrationRuntimeRestoreVerify     = "migration-scylladb-runtime-restore-verify"
	migrationRuntimeRestorePublish    = "migration-scylladb-runtime-restore-publish"
	migrationRuntimePublicationVerify = "migration-scylladb-runtime-publication-verify"
	runtimeRestoreAuditFlag           = "db-scylladb-runtime-verified-post-write-audit-sha256"
	runtimePostWriteAuthorityFlag     = "db-scylladb-runtime-verified-authority-sha256"
	runtimeAuthorityGrantFlag         = "db-scylladb-runtime-verified-grant-sha256"
	runtimeAuthorityTLSFlag           = "db-scylladb-runtime-tls-identity-sha256"
)

type recoveryFlags struct {
	scope                                   scylladb.ScyllaMySQLCheckpointScope
	public, root                            string
	verifiedRecovery, prospectiveRuntime    string
	verifiedBaseline, prospectiveAPI        string
	verifiedDecision                        string
	verifiedGrant, runtimeTLS               string
	verifiedAuthority, verifiedRuntimeAudit string
	workspaceCheckpoints                    bool
	runtimeRestore                          scyllaRuntimeRestoreFlags
	until                                   int64
}

func (f *recoveryFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.scope.RunID, recoveryRunFlag, "", "exact approved Run")
	fs.StringVar(&f.scope.RunnerID, recoveryRunnerFlag, "", "original Runner")
	fs.Int64Var(&f.scope.RunnerOwnerID, recoveryOwnerFlag, 0, "Runner owner and responsible project user")
	fs.IntVar(&f.scope.NodeAttempt, recoveryAttemptFlag, 0, "approved attempt")
	fs.StringVar(&f.public, recoveryPublicFlag, "", "independently registered one-time Ed25519 public key (hex)")
	fs.Int64Var(&f.until, recoveryUntilFlag, 0, "fixed Unix millisecond recovery deadline")
	fs.StringVar(&f.root, recoveryRootFlag, "", "absolute original Runner workspace root")
	fs.StringVar(&f.verifiedRecovery, activationBaselineRecoveryFlag, "", "independently verified SQL 061 recovery report SHA-256 including newline")
	fs.StringVar(&f.prospectiveRuntime, activationBaselineRuntimeFlag, "", "distinct locked prospective ordinary MySQL Worker CURRENT_USER()")
	fs.StringVar(&f.verifiedBaseline, ordinaryReturnBaselineFlag, "", "independently verified SQL 062 baseline SHA-256 including newline")
	fs.StringVar(&f.prospectiveAPI, ordinaryReturnAPIFlag, "", "distinct locked prospective ordinary MySQL API CURRENT_USER()")
	fs.StringVar(&f.verifiedDecision, firstWriteGrantDecisionFlag, "", "independently verified SQL 063 preparation decision SHA-256 including newline")
	fs.BoolVar(&f.workspaceCheckpoints, firstWriteCheckpointFlag, false, "bind checkpoint save and reclaim privileges to the ordinary MySQL Worker grant manifest")
	fs.StringVar(&f.verifiedGrant, runtimeAuthorityGrantFlag, "", "independently verified SQL 064 grant receipt SHA-256 including newline")
	fs.StringVar(&f.runtimeTLS, runtimeAuthorityTLSFlag, "", "runtime MySQL TLS server name and CA identity SHA-256")
	fs.StringVar(&f.verifiedAuthority, runtimePostWriteAuthorityFlag, "", "verified SQL 065 authority receipt SHA-256 including newline")
	fs.StringVar(&f.verifiedRuntimeAudit, runtimeRestoreAuditFlag, "", "independently verified SQL 065 post-write audit SHA-256 including newline")
	f.runtimeRestore.register(fs)
}

func isScyllaOrdinaryReturnAction(action string) bool {
	return action == migrationOrdinaryReturnPrepare || action == migrationOrdinaryReturnVerify
}

func isScyllaFirstWriteGrantAction(action string) bool {
	return action == migrationFirstWriteGrantPlan || action == migrationFirstWriteGrantCommit || action == migrationFirstWriteGrantVerify
}

func isScyllaRuntimeAuthorityAction(action string) bool {
	return action == migrationRuntimeAuthorityCommit || action == migrationRuntimeAuthorityVerify
}

func isScyllaRecoveryAction(action string) bool {
	switch action {
	case migrationRecoveryBind, migrationRecoveryIssue, migrationRecoveryApply, migrationRecoveryVerify,
		migrationActivationBaselineCommit, migrationActivationBaselineVerify, migrationOrdinaryReturnPrepare, migrationOrdinaryReturnVerify,
		migrationRuntimePostWriteAudit, migrationRuntimeRestorePlan, migrationRuntimeRestoreApply, migrationRuntimeRestoreVerify,
		migrationRuntimeRestorePublish, migrationRuntimePublicationVerify:
		return true
	default:
		return isScyllaFirstWriteGrantAction(action) || isScyllaRuntimeAuthorityAction(action)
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
	if isScyllaRuntimeRestoreExecutionAction(action) {
		return f.runtimeRestore.run(ctx, action, target, handoff, i, registration, out)
	}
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
	if action == migrationRuntimeRestorePlan {
		report, err := scylladb.PlanMySQLScyllaRuntimeRestore(ctx, target, scylladb.MySQLScyllaRuntimeRestoreIntent{
			Return: i, AuthoritySHA256: f.verifiedAuthority, AuditSHA256: f.verifiedRuntimeAudit,
		}, source)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, report)
	}
	if action == migrationRuntimePostWriteAudit {
		report, err := executionstorage.AuditScyllaMySQLRuntimePostWrite(ctx, target, i, f.verifiedAuthority, source)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, report)
	}
	if action == migrationActivationBaselineCommit || action == migrationActivationBaselineVerify {
		intent := executionstorage.ScyllaMySQLActivationBaselineIntent{
			Return: i, VerifiedRecoverySHA256: f.verifiedRecovery, ProspectiveRuntime: f.prospectiveRuntime,
		}
		report, err := scylladb.CommitOrVerifyMySQLActivationBaseline(ctx, target, intent, action == migrationActivationBaselineCommit, source, f.scope, session)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, report)
	}
	if isScyllaOrdinaryReturnAction(action) || isScyllaFirstWriteGrantAction(action) || isScyllaRuntimeAuthorityAction(action) {
		intent := executionstorage.ScyllaMySQLOrdinaryReturnIntent{
			Baseline: executionstorage.ScyllaMySQLActivationBaselineIntent{
				Return: i, VerifiedRecoverySHA256: f.verifiedRecovery, ProspectiveRuntime: f.prospectiveRuntime,
			},
			VerifiedBaselineSHA256: f.verifiedBaseline, ProspectiveAPI: f.prospectiveAPI,
		}
		if isScyllaFirstWriteGrantAction(action) || isScyllaRuntimeAuthorityAction(action) {
			return f.runFirstWriteGrantAction(ctx, action, target, intent, source, session, out)
		}
		report, err := scylladb.CommitOrVerifyMySQLOrdinaryReturnDecision(ctx, target, intent, action == migrationOrdinaryReturnPrepare, source, f.scope, session)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, report)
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

func (f recoveryFlags) runFirstWriteGrantAction(ctx context.Context, action string, target *sql.DB,
	ordinary executionstorage.ScyllaMySQLOrdinaryReturnIntent, source executionstorage.ScyllaMySQLReturnSource, session string, out io.Writer,
) error {
	tables, err := repo.MySQLExecutionCatalogTables()
	if err != nil {
		return err
	}
	intent := executionstorage.ScyllaMySQLFirstWriteGrantIntent{
		Ordinary: ordinary, VerifiedDecisionSHA256: f.verifiedDecision, CatalogTables: tables, WorkspaceCheckpoints: f.workspaceCheckpoints,
	}
	if isScyllaRuntimeAuthorityAction(action) {
		authority := executionstorage.ScyllaMySQLRuntimeAuthorityIntent{
			Grants: intent, VerifiedGrantSHA256: f.verifiedGrant, TLSIdentitySHA256: f.runtimeTLS,
		}
		receipt, err := scylladb.CommitOrVerifyMySQLRuntimeAuthority(ctx, target, authority, action == migrationRuntimeAuthorityCommit, source, f.scope, session)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	if action == migrationFirstWriteGrantPlan {
		decision, err := scylladb.CommitOrVerifyMySQLOrdinaryReturnDecision(ctx, target, ordinary, false, source, f.scope, session)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		plan, err := executionstorage.PlanScyllaMySQLFirstWriteGrants(intent, decision)
		if err != nil {
			return err
		}
		return writeExecutionMigrationReport(out, action, plan)
	}
	report, err := scylladb.CommitOrVerifyMySQLFirstWriteGrantRelease(ctx, target, intent, action == migrationFirstWriteGrantCommit, source, f.scope, session)
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, report)
}
