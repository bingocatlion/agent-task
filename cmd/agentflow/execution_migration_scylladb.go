// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/go-sql-driver/mysql"
)

const (
	migrationScyllaPlanAction      = "migration-scylladb-plan"
	migrationScyllaIdentityAction  = "migration-scylladb-identity"
	migrationScyllaStageAction     = "migration-scylladb-stage"
	migrationScyllaVerifyAction    = "migration-scylladb-verify"
	migrationScyllaHandoffVerify   = "migration-scylladb-handoff-verify"
	migrationScyllaReportPreflight = "migration-scylladb-report-cutover-preflight"
	migrationScyllaReportApprove   = "migration-scylladb-report-cutover-approve"
	migrationScyllaReportVerify    = "migration-scylladb-report-cutover-approval-verify"
	migrationScyllaReportAuthorize = "migration-scylladb-report-cutover-authorize"
	migrationScyllaInsightEvidence = "migration-scylladb-insight-replay-evidence"
	migrationScyllaReverseSeal     = "migration-scylladb-reverse-seal"
	migrationScyllaReverseVerify   = "migration-scylladb-reverse-verify"
	migrationScyllaReversePlan     = "migration-scylladb-reverse-plan"
	scyllaMigrationSourceEnv       = "MANTIS_EXECUTION_MYSQL_SCYLLADB_SOURCE_DSN"
	scyllaOfflineEnv               = "MANTIS_EXECUTION_SCYLLADB_OFFLINE_"
	scyllaSourceIdentityFlag       = "db-scylladb-source-identity-sha256"
	scyllaCandidateIdentityFlag    = "db-scylladb-candidate-identity-sha256"
	scyllaReportHistoryFlag        = "db-scylladb-report-history"
	scyllaFrozenInsightFlag        = "db-scylladb-frozen-insight-coverage"
	scyllaInsightCoverageFileFlag  = "db-scylladb-insight-coverage-file"
	scyllaInsightCoverageSHAFlag   = "db-scylladb-insight-coverage-sha256"
	scyllaReportPreflightSHAFlag   = "db-scylladb-report-cutover-preflight-sha256"
	scyllaReportApprovalSHAFlag    = "db-scylladb-report-cutover-approval-sha256"
	scyllaVerifiedStageFlag        = "db-scylladb-verified-stage-sha256"
	scyllaRuntimeRoleFlag          = "db-scylladb-runtime-role"
	scyllaAuthorizationFlag        = "db-scylladb-authorization-sha256"
	scyllaReverseFenceFlag         = "db-scylladb-reverse-fence-sha256"
	scyllaOfflineStagePasswordEnv  = scyllaOfflineEnv + "STAGE_PASSWORD"
	scyllaOfflineVerifyPasswordEnv = scyllaOfflineEnv + "VERIFY_PASSWORD"
)

type mysqlScyllaMigrationFlags struct {
	sourceIdentity, candidateIdentity       string
	verifiedStage, runtimeRole              string
	authorization, reverseFence             string
	cutoverAPI, cutoverWorker               string
	cutoverPlan, cutoverInstalled           string
	cutoverDecisionRole                     string
	reverseCandidate                        mysqlScyllaReverseCandidateFlags
	reportHistory                           bool
	frozenInsightCoverage                   bool
	insightCoverageFile, insightCoverageSHA string
	reportPreflightSHA, reportApprovalSHA   string
}

func registerMySQLScyllaMigrationFlags(fs *flag.FlagSet) *mysqlScyllaMigrationFlags {
	var settings mysqlScyllaMigrationFlags
	fs.StringVar(&settings.sourceIdentity, scyllaSourceIdentityFlag, "", "original MySQL identity SHA-256 from migration-scylladb-plan")
	fs.StringVar(&settings.candidateIdentity, scyllaCandidateIdentityFlag, "", "candidate identity SHA-256 from migration-scylladb-identity")
	fs.BoolVar(&settings.reportHistory, scyllaReportHistoryFlag, false, "archive MySQL Issue, MR and Insight history for offline verification")
	fs.BoolVar(&settings.frozenInsightCoverage, scyllaFrozenInsightFlag, false, "verify the complete original Insight roster for frozen historical reports")
	fs.StringVar(&settings.insightCoverageFile, scyllaInsightCoverageFileFlag, "", "approved frozen Insight coverage receipt file")
	fs.StringVar(&settings.insightCoverageSHA, scyllaInsightCoverageSHAFlag, "", "approved frozen Insight coverage receipt SHA-256")
	fs.StringVar(&settings.reportPreflightSHA, scyllaReportPreflightSHAFlag, "", "exact approved report cutover preflight SHA-256 including newline")
	fs.StringVar(&settings.reportApprovalSHA, scyllaReportApprovalSHAFlag, "", "exact independently verified report cutover approval SHA-256 including newline")
	fs.StringVar(&settings.verifiedStage, scyllaVerifiedStageFlag, "", "independently verified ScyllaDB stage receipt SHA-256")
	fs.StringVar(&settings.runtimeRole, scyllaRuntimeRoleFlag, "", "exact dedicated ScyllaDB handoff Worker role")
	fs.StringVar(&settings.authorization, scyllaAuthorizationFlag, "", "exact ScyllaDB handoff authorization receipt SHA-256 including newline")
	fs.StringVar(&settings.reverseFence, scyllaReverseFenceFlag, "", "exact ScyllaDB reverse source fence receipt SHA-256 including newline")
	fs.StringVar(&settings.cutoverAPI, scyllaCutoverAPIRoleFlag, "", "prospective distinct ScyllaDB execution API role for the offline cutover plan")
	fs.StringVar(&settings.cutoverWorker, scyllaCutoverWorkerRoleFlag, "", "prospective distinct ScyllaDB execution Worker role for the offline cutover plan")
	fs.StringVar(&settings.cutoverPlan, scyllaCutoverPlanFlag, "", "independently verified ScyllaDB cutover plan SHA-256 including newline")
	fs.StringVar(&settings.cutoverInstalled, scyllaCutoverInstalledFlag, "", "independently verified v29 installation receipt SHA-256 including newline")
	fs.StringVar(&settings.cutoverDecisionRole, scyllaCutoverDecisionRoleFlag, "", "dedicated ScyllaDB runtime cutover decision writer")
	registerScyllaReverseCandidateFlags(fs, &settings.reverseCandidate)
	return &settings
}

func isMySQLScyllaMigrationAction(action string) bool {
	switch action {
	case migrationScyllaPlanAction, migrationScyllaIdentityAction, migrationScyllaStageAction, migrationScyllaVerifyAction,
		migrationScyllaInsightEvidence:
		return true
	default:
		return isMySQLScyllaHandoffAction(action) || isMySQLScyllaReportCutoverAction(action) ||
			isMySQLScyllaReverseSourceAction(action) || isScyllaReverseCandidateAction(action) || isScyllaCutoverAction(action)
	}
}

func isMySQLScyllaReportCutoverAction(action string) bool {
	return action == migrationScyllaReportPreflight || action == migrationScyllaReportApprove ||
		action == migrationScyllaReportVerify || action == migrationScyllaReportAuthorize
}

func isMySQLScyllaHandoffAction(action string) bool {
	return action == migrationScyllaHandoffVerify ||
		action == string(scylladb.AuthorizeMySQLScyllaHandoff) || action == string(scylladb.AbortMySQLScyllaHandoff)
}

func isMySQLScyllaReverseSourceAction(action string) bool {
	return action == migrationScyllaReverseSeal || action == migrationScyllaReverseVerify || action == migrationScyllaReversePlan
}

func validateMySQLScyllaCommandFlags(fs *flag.FlagSet, action string) error {
	migration := isMySQLScyllaMigrationAction(action)
	if migration && fs.NArg() != 0 {
		return fmt.Errorf("%s does not accept positional arguments", action)
	}
	var err error
	fs.Visit(func(option *flag.Flag) {
		if err != nil {
			return
		}
		if !migration {
			if strings.HasPrefix(option.Name, "db-recovery-") {
				err = errors.New("-db-recovery-* flags require a recovery action")
				return
			}
			if strings.HasPrefix(option.Name, "db-scylladb-") {
				err = errors.New("-db-scylladb-* flags require a migration-scylladb action")
			}
			return
		}
		if isScyllaCutoverAction(action) {
			if !isScyllaCutoverFlag(action, option.Name) {
				err = fmt.Errorf("-%s cannot be used with %s", option.Name, action)
			}
			return
		}
		if isScyllaReverseCandidateAction(action) {
			if !isScyllaReverseCandidateFlag(option.Name, action) {
				err = fmt.Errorf("-%s cannot be used with %s", option.Name, action)
			}
			return
		}
		switch option.Name {
		case "db-driver", "db-action":
			return
		case "mysql-dsn":
			err = fmt.Errorf("%s uses role-specific environment credentials; remove -mysql-dsn", action)
			return
		case "db-project":
			if action != migrationScyllaIdentityAction {
				return
			}
		case "db-migration-batch", "db-migration-source-sha256", scyllaSourceIdentityFlag, scyllaCandidateIdentityFlag:
			if action == migrationScyllaStageAction || action == migrationScyllaVerifyAction || isMySQLScyllaReportCutoverAction(action) ||
				action == migrationScyllaInsightEvidence || isMySQLScyllaHandoffAction(action) || isMySQLScyllaReverseSourceAction(action) {
				return
			}
		case scyllaReportHistoryFlag:
			if action == migrationScyllaPlanAction || action == migrationScyllaStageAction || action == migrationScyllaVerifyAction ||
				action == string(scylladb.AbortMySQLScyllaHandoff) || action == migrationScyllaHandoffVerify ||
				isMySQLScyllaReportCutoverAction(action) || action == migrationScyllaInsightEvidence || isMySQLScyllaReverseSourceAction(action) {
				return
			}
		case scyllaFrozenInsightFlag:
			if action == migrationScyllaVerifyAction {
				return
			}
		case scyllaInsightCoverageFileFlag, scyllaInsightCoverageSHAFlag:
			if isMySQLScyllaReportCutoverAction(action) || action == migrationScyllaInsightEvidence {
				return
			}
		case scyllaReportPreflightSHAFlag:
			if action == migrationScyllaReportApprove || action == migrationScyllaReportVerify {
				return
			}
		case scyllaReportApprovalSHAFlag:
			if action == migrationScyllaReportAuthorize {
				return
			}
		case scyllaVerifiedStageFlag, scyllaRuntimeRoleFlag:
			if isMySQLScyllaReportCutoverAction(action) || isMySQLScyllaHandoffAction(action) || isMySQLScyllaReverseSourceAction(action) {
				return
			}
		case scyllaAuthorizationFlag:
			if isMySQLScyllaReverseSourceAction(action) {
				return
			}
		case scyllaReverseFenceFlag:
			if action == migrationScyllaReverseVerify || action == migrationScyllaReversePlan {
				return
			}
		case scyllaReverseFormatFlag:
			if action == migrationScyllaReverseSeal || action == migrationScyllaReversePlan {
				return
			}
		}
		err = fmt.Errorf("-%s cannot be used with %s", option.Name, action)
	})
	return err
}

type mysqlScyllaCandidateIdentityReport struct {
	Kind                    string `json:"kind"`
	Version                 int    `json:"version"`
	Keyspace                string `json:"keyspace"`
	CandidateIdentitySHA256 string `json:"candidateIdentitySha256"`
}

func writeMySQLScyllaMigration(ctx context.Context, driver, action string, sourceProject, batch, sourceSHA string,
	settings *mysqlScyllaMigrationFlags, out io.Writer,
) error {
	if action == migrationScyllaCutoverPlan {
		return writeMySQLScyllaCutoverPlan(ctx, driver, settings.cutoverAPI, settings.cutoverWorker, out)
	}
	if isScyllaCutoverAction(action) {
		return writeMySQLScyllaCutoverMaintenance(ctx, driver, action, settings, out)
	}
	if isScyllaReverseCandidateAction(action) {
		return writeScyllaReverseCandidate(ctx, driver, action, sourceProject, batch, sourceSHA, settings, out)
	}
	if action == migrationScyllaPlanAction {
		if err := (executionDatabase{driver: driver, migrationProject: sourceProject}).validateMySQLMigrationProject(action); err != nil {
			return err
		}
		source, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return err
		}
		defer source.Close()
		plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, source, sourceProject,
			scylladb.MySQLScyllaReportExportHistory(settings.reportHistory))
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		plan.Kind = "mysql-scylladb-project-export"
		return writeExecutionMigrationReport(out, action, plan)
	}
	if driver != "scylladb" {
		return fmt.Errorf("%s requires -db-driver scylladb", action)
	}
	if settings.frozenInsightCoverage && !settings.reportHistory {
		return errors.New("-db-scylladb-frozen-insight-coverage requires -db-scylladb-report-history")
	}
	if (isMySQLScyllaReportCutoverAction(action) || action == migrationScyllaInsightEvidence) && !settings.reportHistory {
		return fmt.Errorf("%s requires -%s", action, scyllaReportHistoryFlag)
	}
	if action == migrationScyllaReverseSeal {
		format := settings.reverseCandidate.format
		if settings.reportHistory != (format == executionstorage.ScyllaMySQLReverseReportFormat) {
			return errors.New("ScyllaDB reverse source format 4 requires -db-scylladb-report-history and vice versa")
		}
		if format != 0 && format != executionstorage.ScyllaMySQLReverseIssueDispatchFormat &&
			format != executionstorage.ScyllaMySQLReverseNativeIssueFormat && format != executionstorage.ScyllaMySQLReverseReportFormat {
			return fmt.Errorf("unsupported ScyllaDB reverse source format %d", format)
		}
	}
	if action == migrationScyllaReversePlan && settings.reverseCandidate.format != 0 &&
		(!settings.reportHistory || !executionstorage.IsScyllaMySQLReverseReportFormat(settings.reverseCandidate.format)) {
		return errors.New("an explicit ScyllaDB reverse plan format requires report history and format 4 or 5")
	}
	intent := scylladb.MySQLScyllaProjectMigration{BatchID: batch, ProjectID: sourceProject, SourceIdentitySHA256: settings.sourceIdentity,
		SourceSHA256: sourceSHA, TargetIdentitySHA256: settings.candidateIdentity, ReportHistory: settings.reportHistory}
	var password string
	if action != migrationScyllaIdentityAction {
		if err := intent.Validate(); err != nil {
			return err
		}
		credential := scyllaOfflineVerifyPasswordEnv
		if action == migrationScyllaStageAction {
			credential = scyllaOfflineStagePasswordEnv
		}
		password = os.Getenv(credential)
		if password == "" {
			return fmt.Errorf("%s requires %s", action, credential)
		}
	}
	cfg, err := executionScyllaConfig(true)
	if err != nil {
		return err
	}
	candidate := mysqlScyllaCandidateConfig(cfg)
	if action == migrationScyllaIdentityAction {
		identity, err := scylladb.IdentifyMySQLScyllaCandidate(ctx, candidate)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, mysqlScyllaCandidateIdentityReport{
			Kind: "mysql-scylladb-candidate-identity", Version: 1, Keyspace: cfg.Keyspace, CandidateIdentitySHA256: identity,
		})
	}
	handoff := scylladb.MySQLScyllaHandoffIntent{Stage: intent, VerifiedStageSHA256: settings.verifiedStage, RuntimeRole: settings.runtimeRole}
	if isMySQLScyllaReportCutoverAction(action) || action == migrationScyllaInsightEvidence {
		_, approved, err := readScyllaHistoricalReportStage(settings.insightCoverageFile, settings.insightCoverageSHA)
		if err != nil {
			return err
		}
		if approved == nil {
			return fmt.Errorf("%s requires the approved frozen Insight coverage receipt", action)
		}
		if action == migrationScyllaInsightEvidence {
			evidence, err := scylladb.ExportMySQLScyllaFrozenInsightReplayEvidence(ctx, candidate, password, intent,
				*approved, settings.insightCoverageSHA, openMySQLScyllaSource)
			if err != nil {
				return sanitizeMySQLScyllaError(action, err)
			}
			return writeExecutionMigrationReport(out, action, evidence)
		}
		var receipt any
		switch action {
		case migrationScyllaReportApprove:
			receipt, err = scylladb.ApproveMySQLScyllaReportCutover(ctx, candidate, password, handoff,
				*approved, settings.reportPreflightSHA, openMySQLScyllaSource)
		case migrationScyllaReportVerify:
			receipt, err = scylladb.VerifyMySQLScyllaReportCutoverApproval(ctx, candidate, password, handoff,
				*approved, settings.reportPreflightSHA, openMySQLScyllaSource)
		case migrationScyllaReportAuthorize:
			receipt, err = scylladb.AuthorizeMySQLScyllaReportHandoff(ctx, candidate, password, handoff,
				*approved, settings.reportApprovalSHA, openMySQLScyllaSource)
		default:
			receipt, err = scylladb.VerifyMySQLScyllaReportCutoverPreflight(ctx, candidate, password, handoff, *approved, openMySQLScyllaSource)
		}
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	if isMySQLScyllaReverseSourceAction(action) {
		source, err := openMySQLScyllaSource(ctx)
		if err != nil {
			return err
		}
		defer source.Close()
		if action == migrationScyllaReversePlan {
			var plan scylladb.ScyllaMySQLReversePlan
			if intent.ReportHistory {
				format := settings.reverseCandidate.format
				if format == 0 {
					format = executionstorage.ScyllaMySQLReverseReportFormat
				}
				plan, err = scylladb.PlanScyllaMySQLReportReverseForFormat(ctx, candidate, password, source, handoff, settings.authorization, settings.reverseFence, format)
			} else {
				plan, err = scylladb.PlanScyllaMySQLReverse(ctx, candidate, password, source, handoff, settings.authorization, settings.reverseFence)
			}
			if err != nil {
				return sanitizeMySQLScyllaError(action, err)
			}
			return writeExecutionMigrationReport(out, action, plan)
		}
		var receipt scylladb.MySQLScyllaReverseSourceReceipt
		if action == migrationScyllaReverseSeal {
			switch settings.reverseCandidate.format {
			case executionstorage.ScyllaMySQLReverseReportFormat:
				receipt, err = scylladb.SealMySQLScyllaReportReverseSource(ctx, candidate, password, source, handoff, settings.authorization)
			case executionstorage.ScyllaMySQLReverseNativeIssueFormat:
				receipt, err = scylladb.SealMySQLScyllaNativeIssueReverseSource(ctx, candidate, password, source, handoff, settings.authorization)
			case executionstorage.ScyllaMySQLReverseIssueDispatchFormat:
				receipt, err = scylladb.SealMySQLScyllaIssueDispatchReverseSource(ctx, candidate, password, source, handoff, settings.authorization)
			default:
				receipt, err = scylladb.SealMySQLScyllaReverseSource(ctx, candidate, password, source, handoff, settings.authorization)
			}
		} else if intent.ReportHistory {
			receipt, err = scylladb.VerifyMySQLScyllaReportReverseSource(ctx, candidate, password, source, handoff, settings.authorization, settings.reverseFence)
		} else {
			receipt, err = scylladb.VerifyMySQLScyllaReverseSource(ctx, candidate, password, source, handoff, settings.authorization, settings.reverseFence)
		}
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	if isMySQLScyllaHandoffAction(action) {
		var receipt scylladb.MySQLScyllaHandoffReceipt
		if action == migrationScyllaHandoffVerify {
			receipt, err = scylladb.VerifyMySQLScyllaHandoff(ctx, candidate, password, handoff)
		} else {
			receipt, err = scylladb.ApplyMySQLScyllaHandoff(ctx, candidate, password, scylladb.MySQLScyllaHandoffAction(action), handoff, openMySQLScyllaSource)
		}
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	if settings.frozenInsightCoverage {
		receipt, err := scylladb.VerifyMySQLScyllaFrozenInsightCoverage(ctx, candidate, password, intent, openMySQLScyllaSource)
		if err != nil {
			return sanitizeMySQLScyllaError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	var receipt scylladb.MySQLScyllaProjectReceipt
	if action == migrationScyllaStageAction {
		receipt, err = scylladb.StageMySQLScyllaProject(ctx, candidate, password, intent, openMySQLScyllaSource)
	} else {
		receipt, err = scylladb.VerifyMySQLScyllaProject(ctx, candidate, password, intent)
	}
	if err != nil {
		return sanitizeMySQLScyllaError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func mysqlScyllaCandidateConfig(cfg scylladb.ConnectionConfig) scylladb.MySQLScyllaCandidate {
	candidate := mysqlScyllaCandidateWithoutPassword(cfg)
	candidate.Administrator.Password = os.Getenv(scyllaOfflineEnv + "ADMIN_PASSWORD")
	return candidate
}

func mysqlScyllaCandidateWithoutPassword(cfg scylladb.ConnectionConfig) scylladb.MySQLScyllaCandidate {
	cfg.Username = strings.TrimSpace(os.Getenv(scyllaOfflineEnv + "ADMIN_USERNAME"))
	cfg.Password = ""
	return scylladb.MySQLScyllaCandidate{Administrator: cfg,
		Stager: strings.TrimSpace(os.Getenv(scyllaOfflineEnv + "STAGE_USERNAME")),
		Reader: strings.TrimSpace(os.Getenv(scyllaOfflineEnv + "VERIFY_USERNAME"))}
}

func openMySQLScyllaSource(ctx context.Context) (*sql.DB, error) {
	dsn := strings.TrimSpace(os.Getenv(scyllaMigrationSourceEnv))
	if dsn == "" {
		return nil, fmt.Errorf("a MySQL export, new ScyllaDB stage, guarded handoff or reverse source fence requires %s", scyllaMigrationSourceEnv)
	}
	source, err := executionstorage.ConnectMySQL(ctx, dsn, false)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("could not connect to original MySQL; check %s and the source account", scyllaMigrationSourceEnv)
	}
	return source, nil
}

func sanitizeMySQLScyllaError(action string, err error) error {
	var mysqlErr *mysql.MySQLError
	var networkErr net.Error
	switch {
	case errors.As(err, &mysqlErr):
		return fmt.Errorf("%s original MySQL request failed (error %d)", action, mysqlErr.Number)
	case errors.As(err, &networkErr):
		return fmt.Errorf("%s database request failed; check the operation endpoint and account", action)
	default:
		return err
	}
}
