// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"errors"
	"slices"

	"agentflow/internal/executionstorage"

	"github.com/gocql/gocql"
)

type cutoverReportRunAuthorityKey struct{}

func cutoverReportAuthority(ctx context.Context, session *gocql.Session, keyspace string) (*cutoverReportRunAuthority, error) {
	audit, ok := cutoverRuntimeAudit(ctx, session, keyspace)
	if !ok || !supportsCutoverReportRuns(audit.Version) {
		return nil, nil
	}
	authority, ok := ctx.Value(cutoverReportRunAuthorityKey{}).(*cutoverReportRunAuthority)
	if !ok || authority == nil || authority.target.runs.session != session || authority.target.candidate.Administrator.Keyspace != keyspace {
		return nil, errBusinessReportRunCatalog
	}
	return authority, nil
}

func supportsCutoverReportRuns(version int) bool {
	return version == scyllaCutoverNativeReportVersion || version == scyllaCutoverRunFamilyVersion
}

// Constructed by the API admission callback after both frozen SQL stores,
// the CQL permissions, and the sealed native backup have been checked.
// The authority is limited to the verified project Run census.
type cutoverReportRunAuthority struct {
	target               *mySQLScyllaTarget
	decision             []byte
	censusID             gocql.UUID
	imports              map[string]cutoverReportRunPartition
	handoff              MySQLScyllaHandoffIntent
	handoffAuthorization string
}

type cutoverReportProjectArchive struct {
	history executionstorage.MySQLMongoProjectHistory
	stage   MySQLScyllaProjectReceipt
}

func newCutoverReportRunAuthority(session *gocql.Session, candidate MySQLScyllaCandidate, extension scyllaCutoverCatalogExtension,
	evidence scyllaCutoverEvidence, imports cutoverReportRunPartition,
) (*cutoverReportRunAuthority, error) {
	index := slices.IndexFunc(extension.tables, func(table MySQLScyllaCutoverTable) bool { return table.Name == businessReportRunTable })
	version := extension.appliedVersion()
	if session == nil || imports == nil || len(evidence.raw) == 0 || !supportsCutoverReportRuns(version) ||
		index < 0 || extension.tables[index].ID == (gocql.UUID{}) {
		return nil, errBusinessReportRunCatalog
	}
	byProject := make(map[string]cutoverReportRunPartition)
	for address, imported := range imports {
		if byProject[imported.project] == nil {
			byProject[imported.project] = make(cutoverReportRunPartition)
		}
		byProject[imported.project][address] = imported
	}
	target := &mySQLScyllaTarget{candidate: candidate, identity: evidence.handoff.Stage.TargetIdentitySHA256, admin: session,
		runs: versionedRunsRepo(session, candidate.Administrator.Keyspace, version)}
	return &cutoverReportRunAuthority{target: target, decision: bytes.Clone(evidence.raw), censusID: extension.tables[index].ID, imports: byProject,
		handoff: evidence.handoff, handoffAuthorization: evidence.activation.Restore.Return.Stage.Source.AuthorizationSHA256}, nil
}

func (r *cutoverReportRunAuthority) containsImported(projectID, address string) bool {
	_, found := r.imports[projectID][address]
	return found
}

func (r *cutoverReportRunAuthority) checkProject(ctx context.Context, projectID string) error {
	if err := r.target.checkCutoverDecisionJournal(ctx, r.decision); err != nil {
		return errors.Join(errBusinessReportRunCatalog, err)
	}
	var censusID gocql.UUID
	if err := r.target.runs.session.QueryWithContext(ctx, "SELECT id FROM system_schema.tables WHERE keyspace_name=? AND table_name=?",
		r.target.candidate.Administrator.Keyspace, businessReportRunTable).Scan(&censusID); err != nil || censusID != r.censusID {
		return errors.Join(errBusinessReportRunCatalog, err)
	}
	if _, err := r.readProjectArchive(ctx, projectID); err != nil {
		return err
	}
	return r.imports[projectID].verifyImported(ctx, r.target.runs)
}

func (r *cutoverReportRunAuthority) readProjectArchive(ctx context.Context, projectID string) (cutoverReportProjectArchive, error) {
	var zero cutoverReportProjectArchive
	if projectID != r.handoff.Stage.ProjectID || !r.handoff.Stage.ReportHistory {
		return zero, nil
	}
	stage, rows, _, err := r.target.readApprovedReportHandoff(ctx, r.handoff, r.handoffAuthorization)
	if err != nil {
		return zero, errors.Join(errBusinessReportRunCatalog, err)
	}
	history, err := stage.readReportHistory(rows)
	if err != nil {
		return zero, err
	}
	return cutoverReportProjectArchive{history: history, stage: stage}, nil
}
