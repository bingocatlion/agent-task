// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"
)

const (
	installScyllaCutoverBusinessDomains  = "install-scylladb-cutover-business-domains"
	verifyScyllaCutoverBusinessDomains   = "verify-scylladb-cutover-business-domains"
	installScyllaCutoverBusinessScope    = "install-scylladb-cutover-business-scope"
	verifyScyllaCutoverBusinessScope     = "verify-scylladb-cutover-business-scope"
	installScyllaCutoverInsight          = "install-scylladb-cutover-insight"
	verifyScyllaCutoverInsight           = "verify-scylladb-cutover-insight"
	installScyllaCutoverNativeReport     = "install-scylladb-cutover-native-report"
	verifyScyllaCutoverNativeReport      = "verify-scylladb-cutover-native-report"
	installScyllaCutoverRunFamily        = "install-scylladb-cutover-run-family"
	verifyScyllaCutoverRunFamily         = "verify-scylladb-cutover-run-family"
	planScyllaCutoverFamilyReturn        = "plan-scylladb-cutover-family-return"
	planScyllaCutoverExecutionReturn     = "plan-scylladb-cutover-execution-return"
	archiveScyllaCutoverFamilyReturn     = "archive-scylladb-cutover-family-return"
	archiveScyllaCutoverExecutionReturn  = "archive-scylladb-cutover-execution-return"
	sealScyllaCutoverFamilyReturn        = "seal-scylladb-cutover-family-return"
	verifyScyllaCutoverFamilyFence       = "verify-scylladb-cutover-family-fence"
	verifyScyllaCutoverFamilyArchive     = "verify-scylladb-cutover-family-archive"
	planScyllaCutoverFamilyMySQL         = "plan-scylladb-cutover-family-mysql"
	planScyllaCutoverOrdinaryMySQL       = "plan-scylladb-cutover-ordinary-mysql"
	planScyllaCutoverExecutionMySQL      = "plan-scylladb-cutover-execution-mysql"
	verifyScyllaCutoverFamilyMySQLACL    = "verify-scylladb-cutover-family-mysql-authority"
	verifyScyllaCutoverExecutionMySQLACL = "verify-scylladb-cutover-execution-mysql-authority"
	stageScyllaCutoverFamilyMySQL        = "stage-scylladb-cutover-family-mysql"
	verifyScyllaCutoverFamilyMySQLStage  = "verify-scylladb-cutover-family-mysql-stage"
	abortScyllaCutoverFamilyMySQLStage   = "abort-scylladb-cutover-family-mysql-stage"
	applyScyllaCutoverFamilyRows         = "apply-scylladb-cutover-family-mysql-rows"
	verifyScyllaCutoverFamilyRows        = "verify-scylladb-cutover-family-mysql-rows"
	readScyllaCutoverFamilyMySQLRepo     = "verify-scylladb-cutover-family-mysql-repository"
	verifyScyllaCutoverRetainedHistory   = "verify-scylladb-cutover-execution-mysql-history"
	authorizeScyllaCutoverMySQLRuntime   = "authorize-scylladb-cutover-execution-mysql-runtime"
	verifyScyllaCutoverMySQLRuntime      = "verify-scylladb-cutover-execution-mysql-runtime"
	rollbackScyllaCutoverFamilyRows      = "rollback-scylladb-cutover-family-mysql-rows"
	scyllaCutoverFamilyAppliedDigest     = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_APPLIED_SHA256"
	scyllaCutoverFamilyTargetWriterEnv   = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_WRITER_DSN"
	scyllaCutoverFamilyTargetReaderEnv   = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_READER_DSN"
	scyllaCutoverFamilyAuthorityDigest   = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_AUTHORITY_SHA256"
	scyllaCutoverFamilyStageDigest       = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_STAGE_SHA256"
	scyllaCutoverFamilyReturnDigest      = scyllaCutoverRuntimeEnv + "FAMILY_CATALOG_SHA256"
	scyllaCutoverFamilyPlanDigest        = scyllaCutoverRuntimeEnv + "FAMILY_RETURN_PLAN_SHA256"
	scyllaCutoverFamilyArchivePath       = scyllaCutoverRuntimeEnv + "FAMILY_RETURN_ARCHIVE"
	scyllaCutoverFamilyArchiveDigest     = scyllaCutoverRuntimeEnv + "FAMILY_RETURN_ARCHIVE_SHA256"
	scyllaCutoverFamilyProjectionDigest  = scyllaCutoverRuntimeEnv + "FAMILY_RETURN_PROJECTION_SHA256"
	scyllaCutoverFamilyFenceDigest       = scyllaCutoverRuntimeEnv + "FAMILY_RETURN_FENCE_SHA256"
	scyllaCutoverRetainedHistoryDigest   = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_HISTORY_SHA256"
	scyllaCutoverPreservePredecessor     = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_PRESERVE_PREDECESSOR"
	scyllaCutoverMySQLRuntimeTLS         = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_RUNTIME_TLS_SHA256"
	scyllaCutoverMySQLRuntimeAPI         = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_API_ACCOUNT"
	scyllaCutoverMySQLRuntimeWorker      = scyllaCutoverRuntimeEnv + "FAMILY_TARGET_WORKER_ACCOUNT"
)

func (db executionDatabase) writeScyllaCutoverBusinessDomains(ctx context.Context, action string, out io.Writer) error {
	if db.driver != "scylladb" {
		return fmt.Errorf("%s requires -db-driver scylladb", action)
	}
	cfg, err := executionScyllaConfig(false)
	if err != nil {
		return err
	}
	const adminEnv = scyllaOfflineEnv + "ADMIN_PASSWORD"
	adminPassword := os.Getenv(adminEnv)
	install := action == installScyllaCutoverBusinessDomains || action == installScyllaCutoverBusinessScope ||
		action == installScyllaCutoverInsight || action == installScyllaCutoverNativeReport || action == installScyllaCutoverRunFamily || action == sealScyllaCutoverFamilyReturn
	if install != (adminPassword != "") {
		return fmt.Errorf("%s requires separate offline writer credentials via %s for write actions and forbids them for verification", action, adminEnv)
	}
	if cfg.Username != "" || cfg.Password != "" || os.Getenv(scyllaCutoverRuntimeEnv+"PASSWORD") != "" ||
		os.Getenv(executionScyllaEnv+"MIGRATION_PASSWORD") != "" || os.Getenv(scyllaCutoverDecisionPasswordEnv) != "" {
		return fmt.Errorf("%s requires a dedicated offline ScyllaDB configuration", action)
	}
	original, err := openMySQLScyllaSource(ctx)
	if err != nil {
		return err
	}
	defer original.Close()
	returned, err := connectReverseMySQL(ctx, action, reverseMySQLReaderEnv, strings.TrimSpace(os.Getenv(reverseMySQLReaderEnv)))
	if err != nil {
		return err
	}
	defer returned.Close()
	candidate := mysqlScyllaCandidateWithoutPassword(cfg)
	candidate.Administrator.Password = adminPassword
	auditor, auditorPassword := os.Getenv(scyllaCutoverRuntimeEnv+"AUDITOR_USERNAME"), os.Getenv(scyllaReturnAuditorPasswordEnv)
	api, cutoverSHA256 := os.Getenv(scyllaCutoverRuntimeEnv+"USERNAME"), os.Getenv(scyllaCutoverRuntimeEnv+"AUTHORIZATION_SHA256")
	predecessor := os.Getenv(scyllaCutoverBusinessDigest)
	var receipt any
	switch action {
	case sealScyllaCutoverFamilyReturn, verifyScyllaCutoverFamilyFence:
		path, plan := os.Getenv(scyllaCutoverFamilyArchivePath), os.Getenv(scyllaCutoverFamilyPlanDigest)
		if strings.TrimSpace(path) == "" {
			return fmt.Errorf("%s requires an explicit private archive path via %s", action, scyllaCutoverFamilyArchivePath)
		}
		archiveSHA := os.Getenv(scyllaCutoverFamilyArchiveDigest)
		err = visitApprovedScyllaFamilyArchive(path, plan, archiveSHA, func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
			var fenceErr error
			receipt, fenceErr = scylladb.CheckMySQLScyllaCutoverFamilyFence(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256,
				predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), plan, archiveSHA, os.Getenv(scyllaCutoverFamilyProjectionDigest),
				os.Getenv(scyllaCutoverFamilyFenceDigest), archive, original, returned)
			return fenceErr
		})
	case stageScyllaCutoverFamilyMySQL, verifyScyllaCutoverFamilyMySQLStage, abortScyllaCutoverFamilyMySQLStage,
		applyScyllaCutoverFamilyRows, verifyScyllaCutoverFamilyRows, rollbackScyllaCutoverFamilyRows, readScyllaCutoverFamilyMySQLRepo,
		verifyScyllaCutoverRetainedHistory, authorizeScyllaCutoverMySQLRuntime, verifyScyllaCutoverMySQLRuntime:
		path, plan, archiveSHA := os.Getenv(scyllaCutoverFamilyArchivePath), os.Getenv(scyllaCutoverFamilyPlanDigest), os.Getenv(scyllaCutoverFamilyArchiveDigest)
		write := !isScyllaCutoverFamilyMySQLReaderAction(action)
		chosen, excluded := scyllaCutoverFamilyTargetReaderEnv, scyllaCutoverFamilyTargetWriterEnv
		if write {
			chosen, excluded = excluded, chosen
		}
		if os.Getenv(excluded) != "" {
			return fmt.Errorf("%s requires only the selected isolated target credentials via %s", action, chosen)
		}
		target, connectErr := connectReverseMySQL(ctx, action, chosen, strings.TrimSpace(os.Getenv(chosen)))
		if connectErr != nil {
			return connectErr
		}
		defer target.Close()
		intent := executionstorage.ScyllaMySQLFamilyReturnStageIntent{Candidate: db.reverseCandidate,
			FenceSHA256: os.Getenv(scyllaCutoverFamilyFenceDigest), PlanSHA256: plan, ArchiveSHA256: archiveSHA,
			ProjectionSHA256: os.Getenv(scyllaCutoverFamilyProjectionDigest), AuthoritySHA256: os.Getenv(scyllaCutoverFamilyAuthorityDigest),
			PreservePredecessor: os.Getenv(scyllaCutoverPreservePredecessor) == "1"}
		err = visitApprovedScyllaFamilyArchive(path, plan, archiveSHA, func(archive scylladb.MySQLScyllaCutoverFamilyArchive) error {
			if action == authorizeScyllaCutoverMySQLRuntime || action == verifyScyllaCutoverMySQLRuntime {
				tables, err := repo.MySQLExecutionCatalogTables()
				if err != nil {
					return err
				}
				runtime := executionstorage.ScyllaMySQLFamilyRuntimeIntent{
					RetainedHistorySHA256: os.Getenv(scyllaCutoverRetainedHistoryDigest), TLSIdentitySHA256: os.Getenv(scyllaCutoverMySQLRuntimeTLS),
					APIAccount: os.Getenv(scyllaCutoverMySQLRuntimeAPI), WorkerAccount: os.Getenv(scyllaCutoverMySQLRuntimeWorker), CatalogTables: tables,
				}
				receipt, err = scylladb.ProcessMySQLScyllaCutoverFamilyRuntimeAuthority(ctx, candidate, auditor, auditorPassword, api,
					cutoverSHA256, predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), archive, original, returned, target, intent,
					os.Getenv(scyllaCutoverFamilyStageDigest), os.Getenv(scyllaCutoverFamilyAppliedDigest), runtime, action == authorizeScyllaCutoverMySQLRuntime)
				return err
			}
			if action == verifyScyllaCutoverRetainedHistory {
				var historyErr error
				receipt, historyErr = scylladb.VerifyMySQLScyllaCutoverRetainedExecutionHistory(ctx, candidate, auditor, auditorPassword, api,
					cutoverSHA256, predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), archive, original, returned, target, intent,
					os.Getenv(scyllaCutoverFamilyStageDigest), os.Getenv(scyllaCutoverFamilyAppliedDigest))
				return historyErr
			}
			if action == readScyllaCutoverFamilyMySQLRepo {
				return scylladb.ReadMySQLScyllaCutoverFamilyMaterialization(ctx, candidate, auditor, auditorPassword, api,
					cutoverSHA256, predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), archive, original, returned, target, intent,
					os.Getenv(scyllaCutoverFamilyStageDigest), os.Getenv(scyllaCutoverFamilyAppliedDigest),
					func(ctx context.Context, tx *sql.Tx, applied executionstorage.ScyllaMySQLFamilyMaterializationReceipt, rows []executionstorage.MySQLReverseStageRow) error {
						observed, err := repo.ReadMySQLScyllaFamily(ctx, tx, applied, rows)
						receipt = observed
						return err
					})
			}
			if materialize, ok := scyllaFamilyMaterializationAction(action); ok {
				var materializeErr error
				receipt, materializeErr = scylladb.ProcessMySQLScyllaCutoverFamilyMaterialization(ctx, candidate, auditor, auditorPassword, api,
					cutoverSHA256, predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), archive, original, returned, target, intent,
					os.Getenv(scyllaCutoverFamilyStageDigest), os.Getenv(scyllaCutoverFamilyAppliedDigest), materialize)
				return materializeErr
			}
			var input io.Reader
			if action == stageScyllaCutoverFamilyMySQL {
				file, _, err := openPrivateScyllaFamilyArchive(path)
				if err != nil {
					return err
				}
				defer file.Close()
				input = file
			}
			var stageErr error
			receipt, stageErr = scylladb.ProcessMySQLScyllaCutoverFamilyStage(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256,
				predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), archive, original, returned, target, intent, input,
				os.Getenv(scyllaCutoverFamilyStageDigest), action == abortScyllaCutoverFamilyMySQLStage)
			return stageErr
		})
	case archiveScyllaCutoverFamilyReturn, archiveScyllaCutoverExecutionReturn:
		path, plan := os.Getenv(scyllaCutoverFamilyArchivePath), os.Getenv(scyllaCutoverFamilyPlanDigest)
		if strings.TrimSpace(path) == "" {
			return fmt.Errorf("%s requires an explicit private output path via %s", action, scyllaCutoverFamilyArchivePath)
		}
		var archive scylladb.MySQLScyllaCutoverFamilyArchive
		archive, err = scylladb.ArchiveMySQLScyllaCutoverFamilyReturn(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256,
			predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), plan, original, returned, action == archiveScyllaCutoverExecutionReturn)
		if err == nil {
			receipt, err = writeScyllaCutoverFamilyArchive(path, plan, archive)
		}
	case planScyllaCutoverFamilyReturn, planScyllaCutoverExecutionReturn:
		receipt, err = scylladb.PlanMySQLScyllaCutoverFamilyReturn(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256,
			predecessor, os.Getenv(scyllaCutoverFamilyReturnDigest), original, returned, action == planScyllaCutoverExecutionReturn)
	case installScyllaCutoverRunFamily, verifyScyllaCutoverRunFamily:
		receipt, err = scylladb.MaintainMySQLScyllaCutoverRunFamily(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256, predecessor, original, returned)
	case installScyllaCutoverNativeReport, verifyScyllaCutoverNativeReport:
		receipt, err = scylladb.MaintainMySQLScyllaCutoverNativeReport(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256, predecessor, original, returned)
	case installScyllaCutoverInsight, verifyScyllaCutoverInsight:
		receipt, err = scylladb.MaintainMySQLScyllaCutoverInsight(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256, predecessor, original, returned)
	case installScyllaCutoverBusinessScope, verifyScyllaCutoverBusinessScope:
		receipt, err = scylladb.MaintainMySQLScyllaCutoverBusinessScope(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256, predecessor, original, returned)
	default:
		receipt, err = scylladb.MaintainMySQLScyllaCutoverBusinessDomains(ctx, candidate, auditor, auditorPassword, api, cutoverSHA256, original, returned)
	}
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func isScyllaCutoverFamilyMySQLTargetAction(action string) bool {
	switch action {
	case stageScyllaCutoverFamilyMySQL, verifyScyllaCutoverFamilyMySQLStage, abortScyllaCutoverFamilyMySQLStage,
		applyScyllaCutoverFamilyRows, verifyScyllaCutoverFamilyRows, rollbackScyllaCutoverFamilyRows, readScyllaCutoverFamilyMySQLRepo,
		verifyScyllaCutoverRetainedHistory, authorizeScyllaCutoverMySQLRuntime, verifyScyllaCutoverMySQLRuntime:
		return true
	default:
		return false
	}
}

func isScyllaCutoverFamilyMySQLReaderAction(action string) bool {
	return action == verifyScyllaCutoverFamilyMySQLStage || action == verifyScyllaCutoverFamilyRows ||
		action == readScyllaCutoverFamilyMySQLRepo || action == verifyScyllaCutoverRetainedHistory || action == verifyScyllaCutoverMySQLRuntime
}

func scyllaFamilyMaterializationAction(action string) (executionstorage.ScyllaMySQLFamilyMaterializationAction, bool) {
	switch action {
	case applyScyllaCutoverFamilyRows:
		return executionstorage.ScyllaMySQLFamilyApply, true
	case verifyScyllaCutoverFamilyRows:
		return executionstorage.ScyllaMySQLFamilyVerify, true
	case rollbackScyllaCutoverFamilyRows:
		return executionstorage.ScyllaMySQLFamilyRollback, true
	default:
		return "", false
	}
}
