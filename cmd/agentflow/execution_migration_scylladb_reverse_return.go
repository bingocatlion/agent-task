// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"
)

const (
	migrationScyllaReturnInit           = "migration-scylladb-return-init"
	migrationScyllaReturnBind           = "migration-scylladb-return-bind"
	migrationScyllaReturnAuthorize      = "migration-scylladb-return-authorize"
	migrationScyllaReturnAbort          = "migration-scylladb-return-abort"
	migrationScyllaReturnVerify         = "migration-scylladb-return-verify"
	migrationScyllaReturnPostWriteAudit = "migration-scylladb-return-post-write-audit"

	scyllaReturnOperatorFlag              = "db-scylladb-return-operator-account"
	scyllaReturnRuntimeFlag               = "db-scylladb-return-runtime-account"
	scyllaReturnVerifiedHistoryFlag       = "db-scylladb-return-verified-reconciliation-sha256"
	scyllaReturnVerifiedAuthorizationFlag = "db-scylladb-return-verified-authorization-sha256"
	scyllaReturnAuditorFlag               = "db-scylladb-return-source-auditor"
	scyllaReturnAuditorPasswordEnv        = "MANTIS_EXECUTION_SCYLLADB_RETURN_AUDITOR_PASSWORD"
)

type scyllaReturnFlags struct {
	recovery                                           recoveryFlags
	operator, runtime, history, authorization, auditor string
	restoreAudit, restorer                             string
	recommissionRole, verifiedRestore                  string
	verifiedRecommissionPlan, decisionRole             string
	verifiedRecommissionDecision                       string
}

func registerScyllaReturnFlags(fs *flag.FlagSet, settings *scyllaReturnFlags) {
	settings.recovery.register(fs)
	fs.StringVar(&settings.operator, scyllaReturnOperatorFlag, "", "exact candidate handoff operator CURRENT_USER()")
	fs.StringVar(&settings.runtime, scyllaReturnRuntimeFlag, "", "exact candidate Worker runtime CURRENT_USER()")
	fs.StringVar(&settings.history, scyllaReturnVerifiedHistoryFlag, "", "independently verified candidate reconciliation receipt SHA-256 including newline")
	fs.StringVar(&settings.authorization, scyllaReturnVerifiedAuthorizationFlag, "", "independently verified 056 authorization receipt SHA-256 including newline")
	fs.StringVar(&settings.auditor, scyllaReturnAuditorFlag, "", "exact dedicated ScyllaDB source read-only auditor")
	fs.StringVar(&settings.restoreAudit, scyllaRestoreAuditFlag, "", "exact auditSha256 from the independently verified frozen MySQL post-write report")
	fs.StringVar(&settings.restorer, scyllaRestoreRoleFlag, "", "exact dedicated ScyllaDB project restore login")
	fs.StringVar(&settings.recommissionRole, scyllaRecommissionRoleFlag, "", "proposed new ScyllaDB Worker role for recommission")
	fs.StringVar(&settings.verifiedRestore, scyllaVerifiedRestoreFlag, "", "independently verified project restore receipt SHA-256 including newline")
	fs.StringVar(&settings.verifiedRecommissionPlan, scyllaVerifiedRecommissionPlanFlag, "", "independently verified Worker recommission plan SHA-256 including newline")
	fs.StringVar(&settings.verifiedRecommissionDecision, scyllaVerifiedRecommissionDecisionFlag, "", "independently verified Worker recommission decision SHA-256 including newline")
	fs.StringVar(&settings.decisionRole, scyllaRecommissionDecisionRoleFlag, "", "exact dedicated ScyllaDB Worker recommission decision role")
}

func isScyllaReturnAction(action string) bool {
	switch action {
	case migrationScyllaReturnInit, migrationScyllaReturnBind, migrationScyllaReturnAuthorize, migrationScyllaReturnAbort, migrationScyllaReturnVerify,
		migrationScyllaReturnPostWriteAudit:
		return true
	default:
		return isScyllaRecoveryAction(action) || isScyllaRestoreAction(action)
	}
}

func isScyllaReportReturnAction(action string) bool {
	switch action {
	case migrationScyllaReturnInit, migrationScyllaReturnBind, migrationScyllaReturnAuthorize, migrationScyllaReturnAbort, migrationScyllaReturnVerify,
		migrationScyllaReturnPostWriteAudit, migrationScyllaRestoreCatalog, migrationScyllaRestoreApply, migrationScyllaRestoreVerify:
		return true
	default:
		return false
	}
}

func writeScyllaReturn(ctx context.Context, action string, handoff scylladb.MySQLScyllaHandoffIntent,
	stage executionstorage.ScyllaMySQLReverseCandidateIntent, verifiedStage string, settings scyllaReturnFlags, out io.Writer,
) error {
	intent := executionstorage.ScyllaMySQLReturnIntent{Stage: stage, VerifiedStageSHA256: verifiedStage,
		VerifiedReconciliationSHA256: settings.history, OperatorAccount: settings.operator, RuntimeAccount: settings.runtime, ScyllaAuditor: settings.auditor}
	if err := intent.Validate(); err != nil {
		return err
	}
	recommissionPassword, err := settings.validateRecommission(action)
	if err != nil {
		return err
	}
	credential := reverseMySQLReaderEnv
	switch action {
	case migrationScyllaReturnInit:
		credential = scyllaReverseMySQLCandidateAdminEnv
	case migrationRecoveryApply:
		credential = recoveryRuntimeEnv
	case migrationRecoveryIssue, migrationActivationBaselineCommit, migrationOrdinaryReturnPrepare, migrationFirstWriteGrantCommit, migrationRuntimeAuthorityCommit,
		migrationScyllaReturnAuthorize, migrationScyllaReturnAbort:
		credential = reverseMySQLHandoffEnv
	}
	target, err := connectReverseMySQL(ctx, action, credential, strings.TrimSpace(os.Getenv(credential)))
	if err != nil {
		return err
	}
	defer target.Close()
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
		return scylladb.WithMySQLScyllaReturnSource(ctx, mysqlScyllaCandidateConfig(cfg),
			os.Getenv(scyllaReturnAuditorPasswordEnv), original, handoff, intent, consume)
	}

	if isScyllaRecoveryAction(action) {
		return settings.recovery.run(ctx, action, target, handoff, intent, out)
	}
	if isScyllaRestoreAction(action) {
		return writeScyllaRestore(ctx, action, handoff, intent, settings, recommissionPassword, target, out)
	}
	switch action {
	case migrationScyllaReturnInit:
		release, err := executionstorage.ApplyScyllaMySQLReturnCatalog(ctx, target, intent)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, struct {
			Kind          string `json:"kind"`
			Version       int    `json:"version"`
			ReleaseSHA256 string `json:"releaseSha256"`
		}{Kind: "scylladb-mysql-return-catalog", Version: 56, ReleaseSHA256: release})
	case migrationScyllaReturnBind:
		cfg, err := executionScyllaConfig(true)
		if err != nil {
			return err
		}
		original, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return err
		}
		defer original.Close()
		binding, err := scylladb.BindMySQLScyllaReturn(ctx, mysqlScyllaCandidateConfig(cfg),
			os.Getenv(scyllaOfflineVerifyPasswordEnv), original, target, handoff, intent)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, binding)
	case migrationScyllaReturnVerify:
		receipt, err := executionstorage.VerifyScyllaMySQLReturn(ctx, target, intent)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	case migrationScyllaReturnPostWriteAudit:
		report, err := executionstorage.AuditScyllaMySQLPostWrite(ctx, target, intent, settings.authorization, source)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, report)
	case migrationScyllaReturnAuthorize, migrationScyllaReturnAbort:
		receipt, err := executionstorage.DecideScyllaMySQLReturn(ctx, target, intent, action == migrationScyllaReturnAuthorize, source)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	default:
		return fmt.Errorf("unsupported ScyllaDB return action %q", action)
	}
}
