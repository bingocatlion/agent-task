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
	"unicode"

	"agentflow/internal/executionstorage"
	executionmongo "agentflow/internal/runstore/mongodb"

	"github.com/go-sql-driver/mysql"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

const (
	migrationMongoPlanAction           = "migration-mongodb-plan"
	migrationMongoIdentityAction       = "migration-mongodb-identity"
	migrationMongoStageAction          = "migration-mongodb-stage"
	migrationMongoVerifyAction         = "migration-mongodb-verify"
	migrationMongoHandoffVerify        = "migration-mongodb-handoff-verify"
	migrationMongoReverseAuthorize     = "migration-mongodb-reverse-authorize"
	migrationMongoReverseAbort         = "migration-mongodb-reverse-abort"
	migrationMongoReverseHandoffVerify = "migration-mongodb-reverse-handoff-verify"
	migrationMongoReverseCandidateInit = "migration-mongodb-reverse-candidate-init"
	migrationMongoReverseStage         = "migration-mongodb-reverse-stage"
	migrationMongoReverseVerify        = "migration-mongodb-reverse-verify"
	migrationMongoReversePlan          = "migration-mongodb-reverse-plan"
	migrationMongoReverseFence         = "migration-mongodb-reverse-fence"
	migrationMongoReverseFenceVerify   = "migration-mongodb-reverse-fence-verify"
	mongoMigrationSourceEnv            = "MANTIS_EXECUTION_MYSQL_MONGODB_SOURCE_DSN"
	mongoMigrationStagerEnv            = "MANTIS_EXECUTION_MONGODB_OFFLINE_STAGING_URI"
	mongoMigrationReaderEnv            = "MANTIS_EXECUTION_MONGODB_OFFLINE_VERIFY_URI"
	mongoMigrationHandoffEnv           = "MANTIS_EXECUTION_MONGODB_HANDOFF_URI"
	mongoMigrationFenceEnv             = "MANTIS_EXECUTION_MONGODB_REVERSE_FENCE_URI"
	mongoReverseMySQLCandidateAdminEnv = "MANTIS_EXECUTION_MYSQL_MONGODB_REVERSE_CANDIDATE_ADMIN_DSN"
)

const (
	mongoCandidateDatabaseFlag       = "db-mongodb-candidate-database"
	mongoJournalDatabaseFlag         = "db-mongodb-journal-database"
	mongoMRHistoryFlag               = "db-mongodb-include-mr-history"
	mongoMRLineageFlag               = "db-mongodb-include-mr-lineage"
	mongoMRRepositoryAnchorsFlag     = "db-mongodb-include-mr-repository-anchors"
	mongoInsightHistoryFlag          = "db-mongodb-include-insight-history"
	mongoVerifyFrozenSourceFlag      = "db-mongodb-verify-frozen-source"
	mongoFrozenInsightCoverageFlag   = "db-mongodb-verify-frozen-insight-coverage"
	mongoHistoricalMRMetricsFlag     = "db-mongodb-historical-mr-metrics"
	mongoIssueRosterFlag             = "db-mongodb-include-issue-roster"
	mongoIssueReportHistoryFlag      = "db-mongodb-include-issue-report-history"
	mongoSettledFamiliesFlag         = "db-mongodb-include-settled-families"
	mongoVerifyFamilyLineageFlag     = "db-mongodb-verify-settled-family-lineage"
	mongoOfflineFamilyReturnFlag     = "db-mongodb-offline-settled-family-return"
	mongoVerifyFamilySQLReadbackFlag = "db-mongodb-verify-family-mysql-readback"
	mongoSourceIdentityFlag          = "db-mongodb-source-identity-sha256"
	mongoCandidateIdentityFlag       = "db-mongodb-candidate-identity-sha256"
	mongoAdminAccountFlag            = "db-mongodb-candidate-admin-account"
	mongoStagerAccountFlag           = "db-mongodb-candidate-stage-account"
	mongoReaderAccountFlag           = "db-mongodb-candidate-reader-account"
	mongoRuntimeAccountFlag          = "db-mongodb-candidate-runtime-account"
	mongoVerifiedStageFlag           = "db-mongodb-verified-receipt-sha256"
	mongoReverseAuthorizationFlag    = "db-mongodb-reverse-authorization-sha256"
	mongoReverseReplicaSetFlag       = "db-mongodb-reverse-replica-set-id"
	mongoReverseFenceProofFlag       = "db-mongodb-reverse-fence-sha256"
	mongoReverseStageSourceFlag      = "db-mongodb-reverse-source-sha256"
	mongoReverseTargetUUIDFlag       = "db-mongodb-reverse-mysql-server-uuid"
	mongoReverseTargetDBFlag         = "db-mongodb-reverse-mysql-database"
	mongoReverseTargetWriterFlag     = "db-mongodb-reverse-mysql-writer-account"
	mongoReverseTargetReaderFlag     = "db-mongodb-reverse-mysql-reader-account"
	mongoReverseTargetOperatorFlag   = "db-mongodb-reverse-mysql-operator-account"
	mongoReverseTargetRuntimeFlag    = "db-mongodb-reverse-mysql-runtime-account"
	mongoReverseVerifiedStageFlag    = "db-mongodb-reverse-verified-stage-sha256"
	mongoNativeFamilyReadbackSHAFlag = "db-mongodb-native-family-run-readback-sha256"
	mongoNativeFamilyAPIAccountFlag  = "db-mongodb-native-family-api-account"
	mongoNativeFamilyWorkerAuthFlag  = "db-mongodb-native-family-worker-authorization-sha256"
)

type mysqlMongoMigrationFlags struct {
	includeMRHistory                                           bool
	includeMRLineage                                           bool
	includeMRRepositoryAnchors                                 bool
	includeInsightHistory                                      bool
	verifyFrozenSource                                         bool
	verifyFrozenInsightCoverage                                bool
	frozenInsightExportFile, frozenInsightExportSHA            string
	frozenInsightReplayEvidence                                bool
	handoffInsightFile, handoffInsightSHA                      string
	insightProvision                                           mysqlMongoInsightProvisionFlags
	insightAlias                                               mysqlMongoInsightAliasFlags
	historicalMRMetricsWindow                                  *executionmongo.MySQLMongoHistoricalMRWindow
	includeIssueRoster                                         bool
	includeIssueReportHistory                                  bool
	includeSettledFamilies                                     bool
	verifyFamilyLineage                                        bool
	familyHandoffSourceReader, familyHandoffVerifiedLineage    string
	offlineFamilyReturn                                        bool
	verifyFamilySQLReadback                                    bool
	database, journal, sourceIdentity, candidateIdentity       string
	adminAccount, stagerAccount, readerAccount                 string
	runtimeAccount, verifiedStage                              string
	reverseAuthorization, reverseReplicaSet, reverseFenceProof string
	reverseStageSource                                         string
	reverseTarget                                              executionstorage.MySQLReverseCandidate
	reverseOperator, reverseRuntime, reverseVerifiedStage      string
	nativeFamilyRunReadbackSHA                                 string
	nativeFamilyAPIAccount, nativeFamilyWorkerAuthSHA          string
}

func registerMySQLMongoMigrationFlags(fs *flag.FlagSet) *mysqlMongoMigrationFlags {
	var settings mysqlMongoMigrationFlags
	fs.BoolVar(&settings.includeMRHistory, mongoMRHistoryFlag, false, "include scoped raw MySQL MR history in the offline plan and stage proof")
	fs.BoolVar(&settings.includeMRLineage, mongoMRLineageFlag, false, "include MySQL MR history with explicit Issue repository references in the offline plan and stage proof")
	fs.BoolVar(&settings.includeMRRepositoryAnchors, mongoMRRepositoryAnchorsFlag, false, "verify the complete original MR ledger and repository coordinates against the isolated candidate")
	fs.BoolVar(&settings.includeInsightHistory, mongoInsightHistoryFlag, false, "include credential-free scoped MySQL Insight history in the offline plan and stage proof")
	fs.BoolVar(&settings.verifyFrozenSource, mongoVerifyFrozenSourceFlag, false, "compare the locked original MySQL source with the exact staged proof (migration-mongodb-verify only)")
	fs.BoolVar(&settings.verifyFrozenInsightCoverage, mongoFrozenInsightCoverageFlag, false, "verify complete frozen Insight source and execution coverage (migration-mongodb-verify only)")
	fs.StringVar(&settings.frozenInsightExportFile, mongoFrozenInsightExportFlag, "", "approved frozen Insight coverage receipt file for exporting original identities (migration-mongodb-verify only)")
	fs.StringVar(&settings.frozenInsightExportSHA, mongoFrozenInsightExportSHAFlag, "", "SHA-256 of the approved frozen Insight coverage receipt including its newline")
	fs.BoolVar(&settings.frozenInsightReplayEvidence, mongoFrozenInsightReplayEvidenceFlag, false, "include versioned replay facts in the independently approved frozen Insight identities export")
	fs.Func(mongoHistoricalMRMetricsFlag, "read verified historical MR ledger metrics for FROM,TO,GRAIN,TIMEZONE (migration-mongodb-verify only)", func(value string) error {
		if settings.historicalMRMetricsWindow != nil {
			return errors.New("historical MR metrics window can be specified only once")
		}
		window, err := parseMySQLMongoHistoricalMRWindow(value)
		if err == nil {
			settings.historicalMRMetricsWindow = &window
		}
		return err
	})
	fs.StringVar(&settings.handoffInsightFile, mongoHandoffInsightFileFlag, "", "exact independently approved frozen Insight coverage receipt for authorization or source provisioning")
	fs.StringVar(&settings.handoffInsightSHA, mongoHandoffInsightSHAFlag, "", "approved frozen Insight coverage receipt SHA-256 including its trailing newline")
	fs.StringVar(&settings.insightProvision.approval, mongoInsightProvisionApprovalFlag, "", "exact owner-approved original-to-target Insight source mapping file")
	fs.StringVar(&settings.insightProvision.approvalSHA, mongoInsightProvisionApprovalSHAFlag, "", "SHA-256 of the exact owner-approved Insight mapping file including its newline")
	fs.StringVar(&settings.insightProvision.handoff, mongoInsightProvisionHandoffFlag, "", "exact authorized handoff output from the independent verifier")
	fs.StringVar(&settings.insightProvision.handoffSHA, mongoInsightProvisionHandoffSHAFlag, "", "independently approved SHA-256 of the handoff output including its newline")
	fs.StringVar(&settings.insightAlias.proposal, mongoInsightAliasProposalFlag, "", "exact source-pair proposal for read-only handoff alias verification")
	fs.StringVar(&settings.insightAlias.evidence, mongoInsightAliasEvidenceFlag, "", "exact bundle of independent Insight receipts for the proposed source pairs")
	fs.StringVar(&settings.insightAlias.evidenceSHA, mongoInsightAliasEvidenceSHAFlag, "", "independently approved SHA-256 of the Insight alias evidence including its newline")
	fs.BoolVar(&settings.insightAlias.reconcile, mongoInsightReconcileFlag, false, "verify deduplicated historical and native Insight totals in the authenticated alias snapshot")
	fs.BoolVar(&settings.insightAlias.qualify, mongoInsightReconcileProofFlag, false, "include the exact snapshot proof required for independent Insight alias approval")
	fs.StringVar(&settings.insightAlias.approval, mongoInsightAliasApprovalFlag, "", "exact detached owner approval and independent Insight alias qualification")
	fs.StringVar(&settings.insightAlias.approvalSHA, mongoInsightAliasApprovalSHAFlag, "", "independently approved SHA-256 of the exact Insight alias approval JSON line")
	fs.BoolVar(&settings.includeIssueRoster, mongoIssueRosterFlag, false, "include the complete scoped MySQL Issue address roster in the offline plan and stage proof")
	fs.BoolVar(&settings.includeIssueReportHistory, mongoIssueReportHistoryFlag, false, "include the complete scoped MySQL Issue roster and frozen report facts in the offline plan and stage proof")
	fs.BoolVar(&settings.includeSettledFamilies, mongoSettledFamiliesFlag, false, "plan or stage a closed settled MySQL Run family for verified offline MongoDB reads")
	fs.BoolVar(&settings.verifyFamilyLineage, mongoVerifyFamilyLineageFlag, false, "verify original v3 archives and native child attempt lineage in the isolated candidate")
	fs.StringVar(&settings.familyHandoffSourceReader, mongoFamilyHandoffSourceReaderFlag, "", "exact original MySQL source reader CURRENT_USER() account")
	fs.StringVar(&settings.familyHandoffVerifiedLineage, mongoFamilyHandoffLineageFlag, "", "SHA-256 of the independent v3 family lineage receipt including its newline")
	fs.BoolVar(&settings.offlineFamilyReturn, mongoOfflineFamilyReturnFlag, false, "return an independently verified, unactivated settled MongoDB Run family to isolated MySQL")
	fs.BoolVar(&settings.verifyFamilySQLReadback, mongoVerifyFamilySQLReadbackFlag, false, "verify ordinary MySQL family reads from an exact fenced v6 stage")
	fs.StringVar(&settings.database, mongoCandidateDatabaseFlag, "", "exact offline MongoDB candidate execution database")
	fs.StringVar(&settings.journal, mongoJournalDatabaseFlag, "", "separate MongoDB migration journal database on the candidate replica set")
	fs.StringVar(&settings.sourceIdentity, mongoSourceIdentityFlag, "", "original MySQL identity SHA-256 from migration-mongodb-plan")
	fs.StringVar(&settings.candidateIdentity, mongoCandidateIdentityFlag, "", "candidate identity SHA-256 from migration-mongodb-identity")
	fs.StringVar(&settings.adminAccount, mongoAdminAccountFlag, "", "declared MongoDB candidate administrator as user@authenticationDatabase")
	fs.StringVar(&settings.stagerAccount, mongoStagerAccountFlag, "", "exact MongoDB candidate stager as user@authenticationDatabase")
	fs.StringVar(&settings.readerAccount, mongoReaderAccountFlag, "", "exact MongoDB candidate verifier as user@authenticationDatabase")
	fs.StringVar(&settings.runtimeAccount, mongoRuntimeAccountFlag, "", "exact separate MongoDB candidate runtime account as user@authenticationDatabase")
	fs.StringVar(&settings.verifiedStage, mongoVerifiedStageFlag, "", "SHA-256 of exact migration-mongodb-verify output including its trailing newline")
	fs.StringVar(&settings.reverseAuthorization, mongoReverseAuthorizationFlag, "", "SHA-256 of the exact MongoDB authorization receipt with its trailing newline")
	fs.StringVar(&settings.reverseReplicaSet, mongoReverseReplicaSetFlag, "", "exact replica-set ID independently observed on the authorized MongoDB candidate")
	fs.StringVar(&settings.reverseFenceProof, mongoReverseFenceProofFlag, "", "SHA-256 of the exact MongoDB reverse source fence receipt with its trailing newline")
	fs.StringVar(&settings.reverseStageSource, mongoReverseStageSourceFlag, "", "exact MongoDB typed source SHA-256 from migration-mongodb-reverse-plan")
	fs.StringVar(&settings.reverseTarget.ServerUUID, mongoReverseTargetUUIDFlag, "", "exact isolated MySQL candidate server UUID")
	fs.StringVar(&settings.reverseTarget.Database, mongoReverseTargetDBFlag, "", "exact isolated MySQL candidate database")
	fs.StringVar(&settings.reverseTarget.WriterAccount, mongoReverseTargetWriterFlag, "", "exact MySQL staging CURRENT_USER() account")
	fs.StringVar(&settings.reverseTarget.ReaderAccount, mongoReverseTargetReaderFlag, "", "exact MySQL verification CURRENT_USER() account")
	fs.StringVar(&settings.reverseOperator, mongoReverseTargetOperatorFlag, "", "exact MySQL reverse handoff operator CURRENT_USER() account")
	fs.StringVar(&settings.reverseRuntime, mongoReverseTargetRuntimeFlag, "", "exact dedicated MySQL reverse Worker runtime account")
	fs.StringVar(&settings.reverseVerifiedStage, mongoReverseVerifiedStageFlag, "", "SHA-256 of the exact migration-mongodb-reverse-verify output including trailing newline")
	fs.StringVar(&settings.nativeFamilyRunReadbackSHA, mongoNativeFamilyReadbackSHAFlag, "", "runReadbackSha256 from the independently verified native family SQL readback")
	fs.StringVar(&settings.nativeFamilyAPIAccount, mongoNativeFamilyAPIAccountFlag, "", "separate locked MySQL API account for a verified native-family handoff")
	fs.StringVar(&settings.nativeFamilyWorkerAuthSHA, mongoNativeFamilyWorkerAuthFlag, "", "exact previously authorized native-family Worker receipt SHA-256")
	return &settings
}

func isMySQLMongoMigrationAction(action string) bool {
	switch action {
	case migrationMongoPlanAction, migrationMongoIdentityAction, migrationMongoStageAction, migrationMongoVerifyAction,
		migrationMongoReverseCandidateInit, migrationMongoFamilyHandoffPreflight:
		return true
	default:
		return isMySQLMongoHandoffAction(action)
	}
}

func isMySQLMongoHandoffAction(action string) bool {
	return action == migrationMongoHandoffVerify || action == string(executionmongo.AuthorizeMySQLMongoHandoff) ||
		action == string(executionmongo.AbortMySQLMongoHandoff) || isMySQLMongoReverseFenceAction(action) ||
		isMySQLMongoInsightProvisionAction(action) || isMySQLMongoInsightAliasApprovalAction(action)
}

func isMySQLMongoReverseFenceAction(action string) bool {
	return action == migrationMongoReverseFence || action == migrationMongoReverseFenceVerify || action == migrationMongoReversePlan ||
		isMySQLMongoReverseCandidateAction(action) || isMySQLMongoReverseHandoffAction(action)
}

func isMySQLMongoReverseHandoffAction(action string) bool {
	return action == migrationMongoReverseAuthorize || action == migrationMongoReverseAbort || action == migrationMongoReverseHandoffVerify
}

func isMySQLMongoReverseCandidateAction(action string) bool {
	return action == migrationMongoReverseStage || action == migrationMongoReverseVerify
}

func validateMySQLMongoCommandFlags(fs *flag.FlagSet, action string) error {
	migration := isMySQLMongoMigrationAction(action)
	lineage := fs.Lookup(mongoVerifyFamilyLineageFlag)
	verifyLineage := lineage != nil && lineage.Value.String() == "true"
	familyReturn, familySQLReadback := fs.Lookup(mongoOfflineFamilyReturnFlag), fs.Lookup(mongoVerifyFamilySQLReadbackFlag)
	familySQLVerify := action == migrationMongoReverseVerify && familyReturn != nil && familyReturn.Value.String() == "true"
	familySQLHandoff := isMySQLMongoReverseHandoffAction(action) && familyReturn != nil && familyReturn.Value.String() == "true"
	if migration && fs.NArg() != 0 {
		return fmt.Errorf("%s does not accept positional arguments", action)
	}
	if isMySQLMongoInsightAliasApprovalAction(action) {
		if err := validateMySQLMongoInsightAliasApprovalFlags(fs); err != nil {
			return err
		}
	}
	var result error
	fs.Visit(func(option *flag.Flag) {
		if result != nil {
			return
		}
		if !migration {
			if strings.HasPrefix(option.Name, "db-mongodb-") {
				result = errors.New("-db-mongodb-* flags require a migration-mongodb action")
			}
			return
		}
		if action == migrationMongoReverseCandidateInit {
			switch option.Name {
			case "db-driver", "db-action", mongoReverseTargetUUIDFlag, mongoReverseTargetDBFlag:
				return
			default:
				result = fmt.Errorf("-%s cannot be used with %s", option.Name, action)
				return
			}
		}
		if verifyLineage {
			switch option.Name {
			case mongoVerifyFrozenSourceFlag, mongoFrozenInsightCoverageFlag, mongoFrozenInsightExportFlag, mongoFrozenInsightExportSHAFlag,
				mongoFrozenInsightReplayEvidenceFlag, mongoHistoricalMRMetricsFlag:
				result = fmt.Errorf("-%s cannot be used with -%s", option.Name, mongoVerifyFamilyLineageFlag)
				return
			}
		}
		switch option.Name {
		case "db-driver", "db-action":
			return
		case "db-project":
			if action != migrationMongoIdentityAction {
				return
			}
		case mongoMRHistoryFlag, mongoMRLineageFlag, mongoMRRepositoryAnchorsFlag, mongoInsightHistoryFlag, mongoIssueRosterFlag, mongoIssueReportHistoryFlag,
			mongoSettledFamiliesFlag:
			if action == migrationMongoPlanAction || action == migrationMongoStageAction {
				return
			}
		case mongoVerifyFrozenSourceFlag:
			if action == migrationMongoVerifyAction {
				return
			}
		case mongoVerifyFamilyLineageFlag:
			if action == migrationMongoVerifyAction {
				return
			}
		case mongoFrozenInsightCoverageFlag:
			if action == migrationMongoVerifyAction {
				if frozen := fs.Lookup(mongoVerifyFrozenSourceFlag); frozen != nil && option.Value.String() == "true" && frozen.Value.String() == "true" {
					result = fmt.Errorf("-%s cannot be used with -%s", option.Name, mongoVerifyFrozenSourceFlag)
				}
				return
			}
		case mongoFrozenInsightExportFlag, mongoFrozenInsightExportSHAFlag, mongoFrozenInsightReplayEvidenceFlag:
			if action == migrationMongoVerifyAction {
				result = validateMySQLMongoFrozenInsightExportFlags(fs)
				return
			}
		case mongoInsightAliasProposalFlag, mongoInsightAliasEvidenceFlag, mongoInsightAliasEvidenceSHAFlag:
			if action == migrationMongoHandoffVerify || isMySQLMongoInsightAliasApprovalAction(action) {
				result = validateMySQLMongoInsightAliasFlags(fs)
				return
			}
		case mongoInsightReconcileFlag, mongoInsightReconcileProofFlag:
			if action == migrationMongoHandoffVerify {
				result = validateMySQLMongoInsightAliasFlags(fs)
				return
			}
		case mongoInsightAliasApprovalFlag, mongoInsightAliasApprovalSHAFlag:
			if isMySQLMongoInsightAliasApprovalAction(action) {
				return
			}
		case mongoHandoffInsightFileFlag, mongoHandoffInsightSHAFlag, mongoInsightProvisionApprovalFlag, mongoInsightProvisionApprovalSHAFlag,
			mongoInsightProvisionHandoffFlag, mongoInsightProvisionHandoffSHAFlag:
			if isMySQLMongoInsightProvisionAction(action) {
				result = validateMySQLMongoInsightProvisionFlags(fs)
				return
			}
			if option.Name == mongoHandoffInsightFileFlag && action == string(executionmongo.AuthorizeMySQLMongoHandoff) {
				result = validateMySQLMongoHandoffInsightFlags(fs, action)
				return
			}
			if option.Name == mongoHandoffInsightSHAFlag &&
				(action == string(executionmongo.AuthorizeMySQLMongoHandoff) || action == migrationMongoHandoffVerify || isMySQLMongoInsightAliasApprovalAction(action)) {
				result = validateMySQLMongoHandoffInsightFlags(fs, action)
				return
			}
		case mongoHistoricalMRMetricsFlag:
			if action == migrationMongoVerifyAction {
				for _, incompatible := range []string{mongoVerifyFrozenSourceFlag, mongoFrozenInsightCoverageFlag} {
					if other := fs.Lookup(incompatible); other != nil && other.Value.String() == "true" {
						result = fmt.Errorf("-%s cannot be used with -%s", option.Name, incompatible)
						break
					}
				}
				return
			}
		case mongoCandidateDatabaseFlag, mongoJournalDatabaseFlag:
			if action != migrationMongoPlanAction {
				return
			}
		case "db-migration-batch", "db-migration-source-sha256", mongoSourceIdentityFlag,
			mongoCandidateIdentityFlag, mongoAdminAccountFlag, mongoStagerAccountFlag, mongoReaderAccountFlag:
			if action == migrationMongoStageAction || action == migrationMongoVerifyAction || action == migrationMongoFamilyHandoffPreflight || isMySQLMongoHandoffAction(action) {
				return
			}
		case mongoVerifiedStageFlag:
			if isMySQLMongoHandoffAction(action) || action == migrationMongoFamilyHandoffPreflight || (action == migrationMongoVerifyAction && verifyLineage) {
				return
			}
		case mongoRuntimeAccountFlag:
			if isMySQLMongoHandoffAction(action) || action == migrationMongoFamilyHandoffPreflight {
				return
			}
		case mongoFamilyHandoffSourceReaderFlag:
			if action == migrationMongoFamilyHandoffPreflight {
				return
			}
		case mongoFamilyHandoffLineageFlag:
			offline := fs.Lookup(mongoOfflineFamilyReturnFlag)
			if action == migrationMongoFamilyHandoffPreflight || familySQLHandoff ||
				offline != nil && offline.Value.String() == "true" && (action == migrationMongoReversePlan || isMySQLMongoReverseCandidateAction(action)) {
				return
			}
		case mongoOfflineFamilyReturnFlag:
			if action == migrationMongoReversePlan || isMySQLMongoReverseCandidateAction(action) || familySQLHandoff {
				return
			}
		case mongoNativeFamilyAPIAccountFlag, mongoNativeFamilyWorkerAuthFlag:
			if familySQLHandoff && action != migrationMongoReverseAbort {
				return
			}
		case mongoNativeFamilyReadbackSHAFlag:
			if familySQLHandoff {
				return
			}
		case mongoVerifyFamilySQLReadbackFlag:
			if familySQLVerify {
				return
			}
		case mongoReverseAuthorizationFlag, mongoReverseReplicaSetFlag:
			if isMySQLMongoReverseFenceAction(action) {
				return
			}
		case mongoReverseFenceProofFlag:
			if action == migrationMongoReverseFenceVerify || action == migrationMongoReversePlan || isMySQLMongoReverseCandidateAction(action) ||
				isMySQLMongoReverseHandoffAction(action) {
				return
			}
		case mongoReverseStageSourceFlag, mongoReverseTargetUUIDFlag, mongoReverseTargetDBFlag, mongoReverseTargetWriterFlag, mongoReverseTargetReaderFlag:
			if isMySQLMongoReverseCandidateAction(action) || isMySQLMongoReverseHandoffAction(action) {
				return
			}
		case mongoReverseVerifiedStageFlag:
			if isMySQLMongoReverseHandoffAction(action) || familySQLVerify && familySQLReadback != nil && familySQLReadback.Value.String() == "true" {
				return
			}
		case mongoReverseTargetOperatorFlag, mongoReverseTargetRuntimeFlag:
			if isMySQLMongoReverseHandoffAction(action) {
				return
			}
		case "mysql-dsn":
			result = fmt.Errorf("%s uses role-specific environment credentials; remove -mysql-dsn", action)
			return
		}
		result = fmt.Errorf("-%s cannot be used with %s", option.Name, action)
	})
	return result
}

type mysqlMongoCandidateIdentityReport struct {
	Kind                    string `json:"kind"`
	Version                 int    `json:"version"`
	Database                string `json:"database"`
	JournalDatabase         string `json:"journalDatabase"`
	CandidateIdentitySHA256 string `json:"candidateIdentitySha256"`
}

func (db executionDatabase) writeMySQLMongoMigration(ctx context.Context, action string, out io.Writer) error {
	if action == migrationMongoPlanAction {
		return db.writeMySQLMongoMigrationPlan(ctx, out)
	}
	if db.driver != "mongodb" {
		return fmt.Errorf("%s requires -db-driver mongodb", action)
	}
	settings := db.mongoOfflineMigration
	if action == migrationMongoReverseCandidateInit {
		return writeMongoReverseCandidateCatalog(ctx, settings.reverseTarget, out)
	}
	if validateExecutionMongoDatabase(settings.database) != nil || validateExecutionMongoDatabase(settings.journal) != nil ||
		settings.database == settings.journal {
		return fmt.Errorf("%s requires two distinct exact database names via -%s and -%s", action, mongoCandidateDatabaseFlag, mongoJournalDatabaseFlag)
	}
	db.mongoDatabase = settings.database
	if action == migrationMongoFamilyHandoffPreflight {
		return db.writeMySQLMongoFamilyHandoffPreflight(ctx, out)
	}
	targetEnv := mongoMigrationReaderEnv
	if action == migrationMongoStageAction {
		targetEnv = mongoMigrationStagerEnv
	}
	if isMySQLMongoReverseHandoffAction(action) {
		return db.writeMySQLMongoReverseHandoff(ctx, action, out)
	}
	if isMySQLMongoReverseCandidateAction(action) {
		return db.writeMySQLMongoReverseCandidate(ctx, action, out)
	}
	if isMySQLMongoReverseFenceAction(action) {
		return db.writeMySQLMongoReverseFence(ctx, action, out)
	}
	if isMySQLMongoInsightProvisionAction(action) {
		return db.writeMySQLMongoInsightProvision(ctx, action, out)
	}
	if isMySQLMongoInsightAliasApprovalAction(action) {
		return db.writeMySQLMongoInsightAliasApproval(ctx, action, out)
	}
	if isMySQLMongoHandoffAction(action) {
		return db.writeMySQLMongoHandoff(ctx, action, out)
	}
	var intent executionmongo.MySQLMongoProjectMigration
	var candidate executionmongo.MySQLMongoCandidate
	var approvedInsight executionmongo.MySQLMongoFrozenInsightVerification
	if action != migrationMongoIdentityAction {
		var err error
		intent, candidate, err = db.mysqlMongoCandidateIntent()
		if err != nil {
			return fmt.Errorf("%s: %w", action, err)
		}
	}
	if settings.frozenInsightExportFile != "" {
		var err error
		approvedInsight, err = readInsightReportPreflight(settings.frozenInsightExportFile, settings.frozenInsightExportSHA)
		if err != nil {
			return fmt.Errorf("%s: %w", action, err)
		}
	}

	target, closeTarget, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(targetEnv)), targetEnv, action, "mantis-execution-mongodb-migration")
	if err != nil {
		return err
	}
	defer closeTarget()
	if action == migrationMongoIdentityAction {
		identity, err := executionmongo.IdentifyMySQLMongoCandidate(ctx, target, settings.journal)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, mysqlMongoCandidateIdentityReport{
			Kind: "mysql-mongodb-candidate-identity", Version: 1, Database: settings.database, JournalDatabase: settings.journal,
			CandidateIdentitySHA256: identity,
		})
	}
	if action == migrationMongoVerifyAction && settings.verifyFamilyLineage {
		receipt, err := executionmongo.VerifyMySQLMongoFamilyLineage(ctx, target, candidate, intent, settings.verifiedStage)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	if action == migrationMongoVerifyAction && settings.verifyFrozenInsightCoverage {
		receipt, err := executionmongo.VerifyMySQLMongoFrozenInsightCoverage(ctx, target, candidate, intent, openMySQLMongoExportSource)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	if action == migrationMongoVerifyAction && settings.frozenInsightExportFile != "" {
		export := executionmongo.ExportMySQLMongoFrozenInsightIdentities
		if settings.frozenInsightReplayEvidence {
			export = executionmongo.ExportMySQLMongoFrozenInsightReplayEvidence
		}
		report, err := export(ctx, target, candidate, intent,
			approvedInsight, settings.frozenInsightExportSHA, openMySQLMongoExportSource)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, report)
	}
	if action == migrationMongoVerifyAction && settings.verifyFrozenSource {
		receipt, err := executionmongo.VerifyMySQLMongoFrozenSource(ctx, target, candidate, intent, openMySQLMongoExportSource)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, receipt)
	}
	if action == migrationMongoVerifyAction && settings.historicalMRMetricsWindow != nil {
		metrics, err := executionmongo.ReadMySQLMongoHistoricalMRMetrics(ctx, target, candidate, intent, *settings.historicalMRMetricsWindow)
		if err != nil {
			return sanitizeMySQLMongoCLIError(action, err)
		}
		return writeExecutionMigrationReport(out, action, mysqlMongoHistoricalMRMetricsReport{
			Kind: "mysql-mongodb-historical-mr-metrics", Version: 1, Metrics: metrics,
		})
	}
	var receipt executionmongo.MySQLMongoProjectReceipt
	if action == migrationMongoVerifyAction {
		receipt, err = executionmongo.VerifyMySQLMongoProject(ctx, target, candidate, intent)
	} else {
		receipt, err = executionmongo.StageMySQLMongoProjectFromSourceWithHistory(ctx, target, candidate, intent,
			openMySQLMongoExportSource, settings.offlineHistory())
	}
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func (db executionDatabase) mysqlMongoCandidateIntent() (executionmongo.MySQLMongoProjectMigration, executionmongo.MySQLMongoCandidate, error) {
	options := db.mongoOfflineMigration
	intent := executionmongo.MySQLMongoProjectMigration{
		ProjectID: db.migrationProject, BatchID: db.migrationBatch, SourceSHA256: db.migrationSourceSHA,
		SourceIdentitySHA256: options.sourceIdentity, TargetIdentitySHA256: options.candidateIdentity,
	}
	candidate := executionmongo.MySQLMongoCandidate{
		Database: options.database, JournalDatabase: options.journal, IdentitySHA256: options.candidateIdentity,
	}
	for _, account := range []struct {
		flag, value string
		target      *executionmongo.MongoMigrationAccount
	}{
		{mongoAdminAccountFlag, options.adminAccount, &candidate.Administrator},
		{mongoStagerAccountFlag, options.stagerAccount, &candidate.Stager},
		{mongoReaderAccountFlag, options.readerAccount, &candidate.Reader},
	} {
		value, err := parseMySQLMongoMigrationAccount(account.flag, account.value)
		if err != nil {
			return intent, candidate, err
		}
		*account.target = value
	}
	return intent, candidate, intent.Validate(candidate)
}

func parseMySQLMongoMigrationAccount(flag, value string) (executionmongo.MongoMigrationAccount, error) {
	index := strings.LastIndexByte(value, '@')
	if index <= 0 || index == len(value)-1 ||
		strings.ContainsFunc(value, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) {
		return executionmongo.MongoMigrationAccount{}, fmt.Errorf("-%s requires an exact user@authenticationDatabase", flag)
	}
	return executionmongo.MongoMigrationAccount{User: value[:index], Database: value[index+1:]}, nil
}

func (db executionDatabase) mysqlMongoHandoffIntent() (executionmongo.MySQLMongoHandoffIntent, error) {
	stage, candidate, err := db.mysqlMongoCandidateIntent()
	if err != nil {
		return executionmongo.MySQLMongoHandoffIntent{}, err
	}
	settings := db.mongoOfflineMigration
	runtime, err := parseMySQLMongoMigrationAccount(mongoRuntimeAccountFlag, settings.runtimeAccount)
	if err != nil {
		return executionmongo.MySQLMongoHandoffIntent{}, err
	}
	intent := executionmongo.MySQLMongoHandoffIntent{
		Stage: stage, Candidate: candidate, RuntimeAccount: runtime, VerifiedStageSHA256: settings.verifiedStage,
		FrozenInsightSHA256: settings.handoffInsightSHA,
	}
	return intent, intent.Validate()
}

func (db executionDatabase) writeMySQLMongoHandoff(ctx context.Context, action string, out io.Writer) error {
	intent, err := db.mysqlMongoHandoffIntent()
	if err != nil {
		return err
	}
	if action == migrationMongoHandoffVerify && db.mongoOfflineMigration.insightAlias.proposal != "" {
		return db.writeMySQLMongoInsightAlias(ctx, intent, out)
	}
	var approved executionmongo.MySQLMongoFrozenInsightVerification
	includeInsight := db.mongoOfflineMigration.handoffInsightFile != ""
	if includeInsight {
		approved, err = readInsightReportPreflight(db.mongoOfflineMigration.handoffInsightFile, intent.FrozenInsightSHA256)
		if err != nil {
			return fmt.Errorf("%s: %w", action, err)
		}
	}
	setting := mongoMigrationHandoffEnv
	if action == migrationMongoHandoffVerify {
		setting = mongoMigrationReaderEnv
	}
	target, closeTarget, err := db.connectMongoExecution(strings.TrimSpace(os.Getenv(setting)), setting, action, "mantis-execution-mongodb-handoff")
	if err != nil {
		return err
	}
	defer closeTarget()
	var receipt executionmongo.MySQLMongoHandoffReceipt
	if action == migrationMongoHandoffVerify {
		receipt, err = executionmongo.VerifyMySQLMongoHandoff(ctx, target, intent)
	} else if includeInsight {
		receipt, err = executionmongo.ApplyMySQLMongoHandoffWithApprovedInsight(ctx, target, intent, approved, openMySQLMongoExportSource)
	} else {
		receipt, err = executionmongo.ApplyMySQLMongoHandoff(ctx, target, executionmongo.MySQLMongoHandoffAction(action), intent, openMySQLMongoExportSource)
	}
	if err != nil {
		return sanitizeMySQLMongoCLIError(action, err)
	}
	return writeExecutionMigrationReport(out, action, receipt)
}

func (db executionDatabase) writeMySQLMongoMigrationPlan(ctx context.Context, out io.Writer) error {
	if err := db.validateMySQLMigrationProject(migrationMongoPlanAction); err != nil {
		return err
	}
	source, err := openMySQLMongoExportSource(ctx)
	if err != nil {
		return err
	}
	defer source.Close()
	plan, err := executionstorage.PlanMySQLMongoProjectExportWithHistory(ctx, source, db.migrationProject,
		db.mongoOfflineMigration.offlineHistory())
	if err != nil {
		return sanitizeMySQLMongoCLIError(migrationMongoPlanAction, err)
	}
	return writeExecutionMigrationReport(out, migrationMongoPlanAction, plan)
}

func (settings mysqlMongoMigrationFlags) offlineHistory() executionstorage.MySQLMongoOfflineHistory {
	return executionstorage.MySQLMongoOfflineHistory{
		SettledFamilies: settings.includeSettledFamilies,
		MR:              settings.includeMRHistory, MRLineage: settings.includeMRLineage, MRRepositoryAnchors: settings.includeMRRepositoryAnchors,
		Insight: settings.includeInsightHistory, IssueRoster: settings.includeIssueRoster, IssueReportHistory: settings.includeIssueReportHistory,
	}
}

func openMySQLMongoExportSource(ctx context.Context) (*sql.DB, error) {
	dsn := strings.TrimSpace(os.Getenv(mongoMigrationSourceEnv))
	if dsn == "" {
		return nil, fmt.Errorf("a MySQL export or new MongoDB stage or handoff requires %s", mongoMigrationSourceEnv)
	}
	source, err := executionstorage.ConnectMySQL(ctx, dsn, false)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("could not connect to the original MySQL; check %s and the source account", mongoMigrationSourceEnv)
	}
	return source, nil
}

func sanitizeMySQLMongoCLIError(action string, err error) error {
	var mysqlErr *mysql.MySQLError
	var mongoErr mongo.ServerError
	var networkErr net.Error
	switch {
	case errors.As(err, &mysqlErr):
		return fmt.Errorf("%s original MySQL request failed (error %d)", action, mysqlErr.Number)
	case errors.As(err, &mongoErr), errors.As(err, &networkErr), mongo.IsNetworkError(err), mongo.IsTimeout(err):
		return fmt.Errorf("%s database connection or request failed; check the operation endpoint and account", action)
	default:
		return err
	}
}
