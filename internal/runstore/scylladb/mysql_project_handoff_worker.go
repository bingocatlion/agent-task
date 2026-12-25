// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"database/sql"
	"errors"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

// MySQLScyllaWorkerGrantTables returns the exact MODIFY allowlist for the
// dedicated handoff Worker. The role also requires SELECT on the candidate
// keyspace. Staging data, aliases, publications, the catalog and the terminal
// decision are all read-only for this login.
func MySQLScyllaWorkerGrantTables() []string {
	return []string{
		engineInstanceTable, runCommandTable, runIndexTable, projectTable, runnerRegistryTable,
		fixedAdmissionQueueTable, taskAuthorityTable, taskQueueTable, taskByRunTable, taskCatalogTable, taskActiveTable,
	}
}

// OpenMySQLScyllaHandoffWorker validates the exact authorized candidate
// using a dedicated login and returns only its restricted session.
func OpenMySQLScyllaHandoffWorker(ctx context.Context, candidate MySQLScyllaCandidate,
	role, password, identity, authorization string,
) (*gocql.Session, MySQLScyllaHandoffReceipt, error) {
	var zero MySQLScyllaHandoffReceipt
	if err := candidate.validate(); err != nil {
		return nil, zero, err
	}
	if password == "" || !mySQLStageRolePattern.MatchString(role) ||
		!validMySQLHistorySHA256(identity) || !validMySQLHistorySHA256(authorization) ||
		role == candidate.Administrator.Username || role == candidate.Stager || role == candidate.Reader {
		return nil, zero, errors.New("ScyllaDB candidate Worker requires a dedicated role, exact identity and authorization receipt SHA-256")
	}
	admin, err := OpenConnection(ctx, candidate.Administrator)
	if err != nil {
		return nil, zero, err
	}
	defer admin.Close()
	cfg := candidate.Administrator
	target := &mySQLScyllaTarget{candidate: candidate, admin: admin, identity: identity,
		runs: versionedRunsRepo(admin, cfg.Keyspace, catalogMySQLHandoffVersion)}
	receipt, err := target.requireWorkerDecision(ctx, role, authorization)
	if err != nil {
		return nil, zero, err
	}
	cfg.Username, cfg.Password = role, password
	session, err := OpenConnection(ctx, cfg)
	if err != nil {
		return nil, zero, err
	}
	target.runs = versionedRunsRepo(session, cfg.Keyspace, catalogMySQLHandoffVersion)
	if err := target.authorizeWorker(ctx, receipt); err != nil {
		session.Close()
		return nil, zero, err
	}
	return session, receipt, nil
}

func (target *mySQLScyllaTarget) requireWorkerDecision(ctx context.Context, role, authorization string) (MySQLScyllaHandoffReceipt, error) {
	var zero MySQLScyllaHandoffReceipt
	if err := target.requireReverseSourceUnsealed(ctx); err != nil {
		return zero, err
	}
	receipt, err := target.readHandoff(ctx)
	if err != nil {
		return zero, err
	}
	if !receipt.RuntimeWriterAuthorized || receipt.Intent.RuntimeRole != role {
		return zero, errors.New("ScyllaDB candidate lacks an authorized handoff for this exact Worker role")
	}
	digest, err := hashMySQLScyllaReport(receipt)
	if err != nil || digest != authorization {
		return zero, errors.New("ScyllaDB candidate Worker authorization differs from the configured SHA-256")
	}
	return receipt, nil
}

func (target *mySQLScyllaTarget) authorizeWorker(ctx context.Context, receipt MySQLScyllaHandoffReceipt) error {
	if err := target.auditHandoff(ctx); err != nil {
		return err
	}
	target.handoff = &mySQLScyllaHandoffRoles{runtime: receipt.Intent.RuntimeRole, requireRuntime: true}
	if err := target.checkHandoffIdentity(ctx); err != nil {
		return err
	}
	if err := target.checkHandoffStage(ctx, receipt); err != nil {
		return err
	}
	if err := target.checkSingleHandoffProject(ctx, receipt.Intent.Stage.ProjectID); err != nil {
		return err
	}
	return target.requireReverseSourceUnsealed(ctx)
}

func (target *mySQLScyllaTarget) checkSingleHandoffProject(ctx context.Context, project string) error {
	query := "SELECT project_id FROM " + qualifiedTable(target.candidate.Administrator.Keyspace, projectTable) + " LIMIT 2"
	rows := target.runs.query(ctx, query).Consistency(gocql.LocalQuorum).Iter()
	var observed string
	match := rows.Scan(&observed) && observed == project && !rows.Scan(&observed)
	if err := rows.Close(); err != nil || !match {
		return errors.New("ScyllaDB handoff requires its exact dedicated project")
	}
	return nil
}

// WithMySQLScyllaWorkerSource keeps the original source frozen and pinned
// while the authorized Worker publishes its first heartbeat.
func WithMySQLScyllaWorkerSource(ctx context.Context, source *sql.DB, receipt MySQLScyllaHandoffReceipt,
	start func() error,
) error {
	if !receipt.RuntimeWriterAuthorized || !receipt.validDecision() || receipt.Intent.Validate() != nil || source == nil {
		return errors.New("ScyllaDB candidate Worker needs the authorized handoff and original frozen MySQL source")
	}
	if authority := receipt.ReportCutover; authority != nil {
		return executionstorage.WithScyllaReportCutoverBaseline(ctx, source, receipt.Intent.sourceBinding(),
			MySQLScyllaReportExportHistory(true), authority.Insight,
			func(snapshot executionstorage.MySQLMongoProjectSnapshot, sqlSHA string, checkSource func(context.Context) error) error {
				preflight := authority.Approval.Preflight
				if sqlSHA != preflight.OriginalSQLSHA256 || snapshot.OriginalDeliverySHA != preflight.OriginalDeliverySHA256 {
					return errors.New("ScyllaDB report Worker source differs from the approved original SQL baseline")
				}
				if err := checkSource(ctx); err != nil {
					return err
				}
				return start()
			})
	}
	return executionstorage.WithMySQLMongoHandoffSourceWithIssueDispatch(ctx, source, receipt.Intent.sourceBinding(), false,
		func(_ executionstorage.MySQLMongoProjectSnapshot, checkSource func(context.Context) error) error {
			if err := checkSource(ctx); err != nil {
				return err
			}
			return start()
		})
}
