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
	migrationScyllaReverseCandidateInit   = "migration-scylladb-reverse-candidate-init"
	migrationScyllaReverseCandidateStage  = "migration-scylladb-reverse-stage"
	migrationScyllaReverseCandidateVerify = "migration-scylladb-reverse-candidate-verify"
	migrationScyllaReconciliationPlan     = "migration-scylladb-reconcile-plan"
	migrationScyllaRunnerHistoryCatalog   = "migration-scylladb-reconcile-catalog"
	migrationScyllaReconciliationInit     = "migration-scylladb-reconcile-init"
	migrationScyllaReconciliationStage    = "migration-scylladb-reconcile-stage"
	migrationScyllaReconciliationVerify   = "migration-scylladb-reconcile-verify"
	scyllaReconcileVerifiedCandidateFlag  = "db-scylladb-reverse-verified-candidate-sha256"
	scyllaReverseMySQLCandidateAdminEnv   = "MANTIS_EXECUTION_MYSQL_SCYLLADB_REVERSE_CANDIDATE_ADMIN_DSN"
	scyllaReverseCandidateUUIDFlag        = "db-scylladb-reverse-candidate-server-uuid"
	scyllaReverseCandidateDBFlag          = "db-scylladb-reverse-candidate-database"
	scyllaReverseCandidateWriterFlag      = "db-scylladb-reverse-candidate-writer-account"
	scyllaReverseCandidateReaderFlag      = "db-scylladb-reverse-candidate-reader-account"
	scyllaReverseKeyspaceFlag             = "db-scylladb-reverse-source-keyspace"
	scyllaReverseTypedSHAFlag             = "db-scylladb-reverse-source-sha256"
	scyllaReverseArchiveSHAFlag           = "db-scylladb-reverse-native-evidence-sha256"
	scyllaReverseFormatFlag               = "db-scylladb-reverse-format"
)

type mysqlScyllaReverseCandidateFlags struct {
	target                                           executionstorage.MySQLReverseCandidate
	keyspace, typedSHA, nativeSHA, verifiedCandidate string
	format                                           int
	returnHandoff                                    scyllaReturnFlags
}

func registerScyllaReverseCandidateFlags(fs *flag.FlagSet, settings *mysqlScyllaReverseCandidateFlags) {
	fs.StringVar(&settings.target.ServerUUID, scyllaReverseCandidateUUIDFlag, "", "exact offline MySQL reverse candidate server UUID")
	fs.StringVar(&settings.target.Database, scyllaReverseCandidateDBFlag, "", "exact offline MySQL reverse candidate database")
	fs.StringVar(&settings.target.WriterAccount, scyllaReverseCandidateWriterFlag, "", "exact staging account from CURRENT_USER()")
	fs.StringVar(&settings.target.ReaderAccount, scyllaReverseCandidateReaderFlag, "", "exact verification account from CURRENT_USER()")
	fs.StringVar(&settings.keyspace, scyllaReverseKeyspaceFlag, "", "exact ScyllaDB execution source keyspace from the reverse plan")
	fs.StringVar(&settings.typedSHA, scyllaReverseTypedSHAFlag, "", "typed source SHA-256 from migration-scylladb-reverse-plan")
	fs.StringVar(&settings.nativeSHA, scyllaReverseArchiveSHAFlag, "", "required native evidence SHA-256 from migration-scylladb-reverse-plan")
	fs.IntVar(&settings.format, scyllaReverseFormatFlag, 0, "return format 2 for original Issue dispatch, 3 for native Issue dispatch, 4 for report history or 5 for report and Insight history")
	fs.StringVar(&settings.verifiedCandidate, scyllaReconcileVerifiedCandidateFlag, "", "independently verified MySQL offline candidate stage receipt SHA-256 including newline")
	registerScyllaReturnFlags(fs, &settings.returnHandoff)
}

func isScyllaReverseCandidateAction(action string) bool {
	switch action {
	case migrationScyllaReverseCandidateInit, migrationScyllaReverseCandidateStage, migrationScyllaReverseCandidateVerify,
		migrationScyllaReconciliationPlan, migrationScyllaRunnerHistoryCatalog, migrationScyllaReconciliationInit,
		migrationScyllaReconciliationStage, migrationScyllaReconciliationVerify:
		return true
	default:
		return isScyllaReturnAction(action)
	}
}

func isScyllaReverseCandidateFlag(name, action string) bool {
	switch name {
	case recoveryPublicFlag, recoveryRunFlag, recoveryRunnerFlag, recoveryOwnerFlag, recoveryAttemptFlag:
		return isScyllaRecoveryAction(action)
	case activationBaselineRecoveryFlag, activationBaselineRuntimeFlag:
		return action == migrationActivationBaselineCommit || action == migrationActivationBaselineVerify || isScyllaOrdinaryReturnAction(action) ||
			(isScyllaFirstWriteGrantAction(action) || isScyllaRuntimeAuthorityAction(action))
	case ordinaryReturnBaselineFlag, ordinaryReturnAPIFlag:
		return isScyllaOrdinaryReturnAction(action) || (isScyllaFirstWriteGrantAction(action) || isScyllaRuntimeAuthorityAction(action))
	case firstWriteGrantDecisionFlag, firstWriteCheckpointFlag:
		return (isScyllaFirstWriteGrantAction(action) || isScyllaRuntimeAuthorityAction(action))
	case runtimeAuthorityGrantFlag, runtimeAuthorityTLSFlag:
		return isScyllaRuntimeAuthorityAction(action)
	case runtimePostWriteAuthorityFlag:
		return action == migrationRuntimePostWriteAudit || action == migrationRuntimeRestorePlan
	case runtimeRestoreAuditFlag:
		return action == migrationRuntimeRestorePlan
	case runtimeRestorePlanFileFlag, runtimeRestoreVerifiedPlanFlag, runtimeRestoreRestorerFlag:
		return isScyllaRuntimeRestoreExecutionAction(action)
	case runtimeRestoreReadbackFileFlag, runtimeRestoreVerifiedReadbackFlag:
		return isScyllaRuntimeRestorePublicationAction(action)
	case recoveryUntilFlag:
		return action == migrationRecoveryIssue || action == migrationRecoveryApply
	case recoveryRootFlag:
		return action == migrationRecoveryApply
	case "db-driver", "db-action", scyllaReverseCandidateUUIDFlag, scyllaReverseCandidateDBFlag:
		return true
	case scyllaReportHistoryFlag:
		return action != migrationScyllaReverseCandidateInit && (!isScyllaReturnAction(action) || isScyllaReportReturnAction(action))
	case scyllaReverseFormatFlag:
		switch action {
		case migrationScyllaReverseCandidateInit, migrationScyllaReverseCandidateStage, migrationScyllaReverseCandidateVerify,
			migrationScyllaReconciliationPlan, migrationScyllaRunnerHistoryCatalog, migrationScyllaReconciliationInit,
			migrationScyllaReconciliationStage, migrationScyllaReconciliationVerify:
			return true
		default:
			return isScyllaReturnAction(action)
		}
	case scyllaReconcileVerifiedCandidateFlag:
		return action == migrationScyllaReconciliationPlan || action == migrationScyllaRunnerHistoryCatalog ||
			action == migrationScyllaReconciliationInit || action == migrationScyllaReconciliationStage ||
			action == migrationScyllaReconciliationVerify || isScyllaReturnAction(action)
	case scyllaReturnOperatorFlag, scyllaReturnRuntimeFlag, scyllaReturnVerifiedHistoryFlag, scyllaReturnAuditorFlag:
		return isScyllaReturnAction(action)
	case scyllaReturnVerifiedAuthorizationFlag:
		return action == migrationScyllaReturnPostWriteAudit || isScyllaRestoreAction(action)
	case scyllaRecommissionRoleFlag, scyllaVerifiedRestoreFlag:
		return isScyllaRecommissionAction(action)
	case scyllaVerifiedRecommissionPlanFlag:
		return isScyllaRecommissionAction(action) && action != migrationScyllaRecommissionPlan
	case scyllaRecommissionDecisionRoleFlag:
		return action == migrationScyllaRecommissionAuthorize || action == migrationScyllaRecommissionVerify || action == migrationScyllaRecommissionWorkerCheck
	case scyllaVerifiedRecommissionDecisionFlag:
		return action == migrationScyllaRecommissionWorkerCheck
	case scyllaRestoreAuditFlag, scyllaRestoreRoleFlag:
		return isScyllaRestoreAction(action)
	case "db-project", "db-migration-batch", "db-migration-source-sha256", scyllaSourceIdentityFlag, scyllaCandidateIdentityFlag,
		scyllaVerifiedStageFlag, scyllaRuntimeRoleFlag, scyllaAuthorizationFlag, scyllaReverseFenceFlag,
		scyllaReverseCandidateWriterFlag, scyllaReverseCandidateReaderFlag, scyllaReverseKeyspaceFlag,
		scyllaReverseTypedSHAFlag, scyllaReverseArchiveSHAFlag:
		return action != migrationScyllaReverseCandidateInit
	default:
		return false
	}
}

func writeScyllaReverseCandidate(ctx context.Context, driver, action, project, batch, sourceSHA string, settings *mysqlScyllaMigrationFlags, out io.Writer) error {
	if driver != "mysql" {
		return fmt.Errorf("%s requires -db-driver mysql", action)
	}
	cfg := settings.reverseCandidate
	if action == migrationScyllaReverseCandidateInit {
		return writeScyllaReverseCandidateCatalog(ctx, cfg.target, cfg.format, out)
	}
	if executionstorage.IsScyllaMySQLReverseReportFormat(cfg.format) && isScyllaReturnAction(action) &&
		(cfg.format != executionstorage.ScyllaMySQLReverseInsightFormat || !isScyllaReportReturnAction(action)) {
		return fmt.Errorf("%s is unavailable for the ScyllaDB report reverse format", action)
	}
	handoff := scylladb.MySQLScyllaHandoffIntent{Stage: scylladb.MySQLScyllaProjectMigration{BatchID: batch, ProjectID: project,
		SourceIdentitySHA256: settings.sourceIdentity, SourceSHA256: sourceSHA, TargetIdentitySHA256: settings.candidateIdentity, ReportHistory: settings.reportHistory},
		VerifiedStageSHA256: settings.verifiedStage, RuntimeRole: settings.runtimeRole}
	intent, err := handoff.ReverseCandidateIntentForFormat(cfg.target, cfg.keyspace, settings.authorization, settings.reverseFence, cfg.typedSHA, cfg.nativeSHA, cfg.format)
	if err != nil {
		return err
	}
	if isScyllaReturnAction(action) {
		return writeScyllaReturn(ctx, action, handoff, intent, cfg.verifiedCandidate, cfg.returnHandoff, out)
	}
	if action == migrationScyllaRunnerHistoryCatalog || action == migrationScyllaReconciliationInit {
		db, err := connectReverseMySQL(ctx, action, scyllaReverseMySQLCandidateAdminEnv,
			strings.TrimSpace(os.Getenv(scyllaReverseMySQLCandidateAdminEnv)))
		if err != nil {
			return err
		}
		defer db.Close()
		if action == migrationScyllaReconciliationInit {
			receipt, err := executionstorage.ApplyScyllaMySQLReconciliationCatalog(ctx, db, intent, cfg.verifiedCandidate)
			if err != nil {
				return sanitizeMySQLScyllaError(action, err)
			}
			return writeExecutionMigrationReport(out, action, receipt)
		}
		receipt, err := executionstorage.ApplyScyllaMySQLRunnerHistoryCatalog(ctx, db, intent, cfg.verifiedCandidate)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	credential := reverseMySQLReaderEnv
	if action == migrationScyllaReverseCandidateStage || action == migrationScyllaReconciliationStage {
		credential = reverseMySQLWriterEnv
	}
	target, err := connectReverseMySQL(ctx, action, credential, strings.TrimSpace(os.Getenv(credential)))
	if err != nil {
		return err
	}
	defer target.Close()
	if action == migrationScyllaReconciliationPlan {
		plan, err := scylladb.PlanScyllaMySQLReconciliation(ctx, target, intent, cfg.verifiedCandidate)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, plan)
	}
	source := func(ctx context.Context, consume func(executionstorage.ScyllaMySQLReverseCandidateInput, func(context.Context) error) error) error {
		sourceConfig, err := executionScyllaConfig(true)
		if err != nil {
			return err
		}
		password := os.Getenv(scyllaOfflineVerifyPasswordEnv)
		if password == "" {
			return fmt.Errorf("%s requires %s for a new stage", action, scyllaOfflineVerifyPasswordEnv)
		}
		original, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return err
		}
		defer original.Close()
		return scylladb.WithScyllaMySQLReverseCandidateSource(ctx, mysqlScyllaCandidateConfig(sourceConfig), password, original, handoff, intent.Source, consume)
	}
	if action == migrationScyllaReconciliationStage || action == migrationScyllaReconciliationVerify {
		receipt, err := scylladb.MaterializeScyllaMySQLRunnerHistory(ctx, target, intent, cfg.verifiedCandidate, action == migrationScyllaReconciliationStage, source)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	var receipt executionstorage.ScyllaMySQLReverseCandidateReceipt
	if action == migrationScyllaReverseCandidateVerify {
		receipt, err = executionstorage.VerifyScyllaMySQLReverseCandidate(ctx, target, intent)
	} else {
		receipt, err = executionstorage.StageScyllaMySQLReverseCandidate(ctx, target, intent, source)
	}
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func writeScyllaReverseCandidateCatalog(ctx context.Context, candidate executionstorage.MySQLReverseCandidate, format int, out io.Writer) error {
	const action = migrationScyllaReverseCandidateInit
	if format != 0 && format != executionstorage.ScyllaMySQLReverseIssueDispatchFormat &&
		format != executionstorage.ScyllaMySQLReverseNativeIssueFormat && !executionstorage.IsScyllaMySQLReverseReportFormat(format) {
		return fmt.Errorf("unsupported ScyllaDB reverse candidate catalog format %d", format)
	}
	db, err := connectReverseMySQL(ctx, action, scyllaReverseMySQLCandidateAdminEnv, strings.TrimSpace(os.Getenv(scyllaReverseMySQLCandidateAdminEnv)))
	if err != nil {
		return err
	}
	defer db.Close()
	var digest string
	version := 1
	if format == executionstorage.ScyllaMySQLReverseNativeIssueFormat || executionstorage.IsScyllaMySQLReverseReportFormat(format) {
		digest, err = executionstorage.ApplyScyllaMySQLNativeIssueReverseCatalog(ctx, db, candidate.ServerUUID, candidate.Database)
		version = executionstorage.ScyllaMySQLNativeIssueCatalogVersion
	} else {
		digest, err = executionstorage.ApplyScyllaMySQLReverseCatalog(ctx, db, candidate.ServerUUID, candidate.Database)
	}
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, struct {
		Kind          string `json:"kind"`
		Version       int    `json:"version"`
		ServerUUID    string `json:"serverUuid"`
		Database      string `json:"database"`
		ReleaseSHA256 string `json:"releaseSha256"`
	}{Kind: "scylladb-mysql-reverse-candidate-catalog", Version: version, ServerUUID: candidate.ServerUUID, Database: candidate.Database, ReleaseSHA256: digest})
}
