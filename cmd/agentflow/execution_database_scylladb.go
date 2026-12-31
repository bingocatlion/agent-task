// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"os"
	"strconv"
	"strings"

	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const executionScyllaEnv = "MANTIS_EXECUTION_SCYLLADB_"
const executionScyllaIssueDispatchUpgrade = "upgrade-scylladb-issue-dispatch"
const executionScyllaBusinessDomainUpgrade = "upgrade-scylladb-business-domains"
const executionScyllaBusinessDomainAssignmentUpgrade = "upgrade-scylladb-business-domain-assignments"
const executionScyllaBusinessReportProjectUpgrade = "upgrade-scylladb-business-report-project-catalog"
const executionScyllaBusinessReportIssueUpgrade = "upgrade-scylladb-business-report-issue-catalog"
const executionScyllaInsightSourcesUpgrade = "upgrade-scylladb-insight-sources"
const executionScyllaInsightExecutionWriteUpgrade = "upgrade-scylladb-insight-execution-write"
const executionScyllaInsightSourceHistoryUpgrade = "upgrade-scylladb-insight-source-history"
const executionScyllaInsightProjectHistoryUpgrade = "upgrade-scylladb-insight-project-history"
const executionScyllaInsightManagementUpgrade = "upgrade-scylladb-insight-management"
const executionScyllaNativeMRUpgrade = "upgrade-scylladb-native-mr-observations"
const executionScyllaNativeMRDiscoveryUpgrade = "upgrade-scylladb-native-mr-discovery"
const executionScyllaBusinessReportRunUpgrade = "upgrade-scylladb-business-report-run-catalog"
const executionScyllaNativeMRTrackerUpgrade = "upgrade-scylladb-native-mr-tracker"
const executionScyllaRunFamilyUpgrade = "upgrade-scylladb-run-family"
const executionScyllaPackedAdmissionUpgrade = "upgrade-scylladb-packed-fixed-admission"
const executionScyllaPackedAdmissionActivate = "activate-scylladb-packed-fixed-admission"
const executionScyllaCutoverBusinessReportPlan = "plan-scylladb-cutover-business-report"
const executionScyllaCutoverRunFamilyPlan = "plan-scylladb-cutover-run-family"

func administerScyllaDB(ctx context.Context, action string) (executionstorage.Audit, error) {
	status := executionstorage.Audit{Service: "execution", Driver: "scylladb", History: []executionstorage.Migration{}, Pending: []executionstorage.Migration{}}
	switch action {
	case executionScyllaCutoverBusinessReportPlan, executionScyllaCutoverRunFamilyPlan:
		cfg, err := executionScyllaConfig(false)
		if err != nil {
			return status, err
		}
		var plan executionstorage.Audit
		var planErr error
		readPlan := scylladb.PlanCutoverBusinessReportCatalog
		if action == executionScyllaCutoverRunFamilyPlan {
			readPlan = scylladb.PlanCutoverRunFamilyCatalog
		}
		session, err := openScyllaCutoverRuntime(ctx, cfg, "api", func(ctx context.Context, session *gocql.Session) (func(), error) {
			plan, planErr = readPlan(ctx, session, cfg.Keyspace)
			return nil, planErr
		})
		if err != nil {
			if errors.Is(planErr, scylladb.ErrCutoverRunFamilyPlanPredecessor) {
				return status, scylladb.ErrCutoverRunFamilyPlanPredecessor
			}
			return status, err
		}
		session.Close()
		return plan, nil
	case "status", "init", "upgrade", executionScyllaIssueDispatchUpgrade, executionScyllaBusinessDomainUpgrade, executionScyllaBusinessDomainAssignmentUpgrade, executionScyllaBusinessReportProjectUpgrade, executionScyllaBusinessReportIssueUpgrade, executionScyllaInsightSourcesUpgrade, executionScyllaInsightExecutionWriteUpgrade, executionScyllaInsightSourceHistoryUpgrade, executionScyllaInsightProjectHistoryUpgrade, executionScyllaInsightManagementUpgrade, executionScyllaNativeMRUpgrade, executionScyllaNativeMRDiscoveryUpgrade, executionScyllaBusinessReportRunUpgrade, executionScyllaNativeMRTrackerUpgrade, executionScyllaRunFamilyUpgrade, executionScyllaPackedAdmissionUpgrade, executionScyllaPackedAdmissionActivate:
	default:
		return status, errors.New("unknown ScyllaDB execution database action; use status, init, upgrade, " + executionScyllaCutoverBusinessReportPlan + ", " + executionScyllaCutoverRunFamilyPlan + ", " + executionScyllaIssueDispatchUpgrade + ", " + executionScyllaBusinessDomainUpgrade + ", " + executionScyllaBusinessDomainAssignmentUpgrade + ", " + executionScyllaBusinessReportProjectUpgrade + ", " + executionScyllaBusinessReportIssueUpgrade + ", " + executionScyllaInsightSourcesUpgrade + ", " + executionScyllaInsightExecutionWriteUpgrade + ", " + executionScyllaInsightSourceHistoryUpgrade + ", " + executionScyllaInsightProjectHistoryUpgrade + ", " + executionScyllaInsightManagementUpgrade + ", " + executionScyllaNativeMRUpgrade + ", " + executionScyllaNativeMRDiscoveryUpgrade + ", " + executionScyllaBusinessReportRunUpgrade + ", " + executionScyllaNativeMRTrackerUpgrade + ", " + executionScyllaRunFamilyUpgrade + ", " + executionScyllaPackedAdmissionUpgrade + ", or " + executionScyllaPackedAdmissionActivate)
	}
	config, err := executionScyllaConfig(action != "status")
	if err != nil {
		return status, err
	}
	session, err := scylladb.OpenConnection(ctx, config)
	if err != nil {
		return status, err
	}
	defer session.Close()
	if action == "status" {
		return scylladb.AuditCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaIssueDispatchUpgrade {
		return scylladb.ApplyCatalogWithMySQLIssueDispatch(ctx, session, config.Keyspace)
	}
	if action == executionScyllaBusinessDomainUpgrade {
		return scylladb.ApplyBusinessDomainCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaBusinessDomainAssignmentUpgrade {
		return scylladb.ApplyBusinessDomainAssignmentCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaBusinessReportProjectUpgrade {
		return scylladb.ApplyBusinessReportProjectCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaBusinessReportIssueUpgrade {
		return scylladb.ApplyBusinessReportIssueCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaInsightSourcesUpgrade {
		return scylladb.ApplyInsightSourcesCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaInsightExecutionWriteUpgrade {
		return scylladb.ApplyInsightExecutionWriteCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaInsightSourceHistoryUpgrade {
		return scylladb.ApplyInsightSourceHistoryCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaInsightProjectHistoryUpgrade {
		return scylladb.ApplyInsightProjectHistoryCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaInsightManagementUpgrade {
		return scylladb.ApplyInsightManagementCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaNativeMRUpgrade {
		return scylladb.ApplyNativeMRObservationsCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaNativeMRDiscoveryUpgrade {
		return scylladb.ApplyNativeMRDiscoveryCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaBusinessReportRunUpgrade {
		return scylladb.ApplyBusinessReportRunCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaNativeMRTrackerUpgrade {
		return scylladb.ApplyNativeMRTrackerCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaRunFamilyUpgrade {
		return scylladb.ApplyRunFamilyExecutionCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaPackedAdmissionUpgrade {
		return scylladb.ApplyPackedFixedAdmissionCatalog(ctx, session, config.Keyspace)
	}
	if action == executionScyllaPackedAdmissionActivate {
		status, err := scylladb.AuditCatalog(ctx, session, config.Keyspace)
		if err != nil {
			return status, err
		}
		runnerID := strings.TrimSpace(os.Getenv(executionScyllaEnv + "PACKED_RUNNER_ID"))
		return status, scylladb.ActivatePackedFixedAdmissionRunner(ctx, session, config.Keyspace, runnerID)
	}
	return scylladb.ApplyCatalog(ctx, session, config.Keyspace, action == "init")
}

func executionScyllaConfig(migration bool) (scylladb.ConnectionConfig, error) {
	setting := func(name string) string { return strings.TrimSpace(os.Getenv(executionScyllaEnv + name)) }
	port, err := strconv.Atoi(executionSetting("", executionScyllaEnv+"PORT", "9042"))
	if err != nil || port < 1 || port > 65535 {
		return scylladb.ConnectionConfig{}, errors.New("MANTIS_EXECUTION_SCYLLADB_PORT must be between 1 and 65535")
	}
	development, err := strconv.ParseBool(executionSetting("", executionScyllaEnv+"DEVELOPMENT", "false"))
	if err != nil {
		return scylladb.ConnectionConfig{}, errors.New("MANTIS_EXECUTION_SCYLLADB_DEVELOPMENT must be true or false")
	}
	keyspace := setting("KEYSPACE")
	if keyspace == "" {
		return scylladb.ConnectionConfig{}, errors.New("set MANTIS_EXECUTION_SCYLLADB_KEYSPACE to a dedicated execution keyspace")
	}
	if strings.EqualFold(keyspace, executionSetting("", "MANTIS_SCYLLADB_KEYSPACE", "mantis")) {
		return scylladb.ConnectionConfig{}, errors.New("execution and Hub require distinct ScyllaDB keyspaces")
	}
	hosts := strings.Split(setting("HOSTS"), ",")
	for index := range hosts {
		hosts[index] = strings.TrimSpace(hosts[index])
	}
	credentials := executionScyllaEnv
	if migration {
		credentials += "MIGRATION_"
	}
	return scylladb.ConnectionConfig{
		Hosts: hosts, Port: port, DataCenter: setting("DATACENTER"), Keyspace: keyspace,
		Development: development, Username: strings.TrimSpace(os.Getenv(credentials + "USERNAME")), Password: os.Getenv(credentials + "PASSWORD"),
		ServerName: setting("TLS_SERVER_NAME"), CAFile: setting("CA_FILE"),
	}, nil
}
