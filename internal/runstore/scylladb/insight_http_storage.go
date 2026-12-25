// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"

	"agentflow/internal/insightstore"

	"github.com/gocql/gocql"
)

type insightHTTPIntake struct {
	insightstore.SourceCredentialLookup
	insightstore.ExecutionWriter
}

// OpenInsightHTTPStorage selects the source management and intake pair only
// after the catalog containing all three mutation guards is fully applied.
func OpenInsightHTTPStorage(ctx context.Context, session *gocql.Session, keyspace string,
	projects *ProjectsRepo, accounts *AccountsRepo,
) (insightstore.AuthorizedSourceManagement, insightstore.Intake, error) {
	audit, err := AuditCatalog(ctx, session, keyspace)
	if err != nil || audit.Version != audit.TargetVersion || audit.Version != len(audit.History) {
		return nil, nil, errors.Join(errInsightManagementUnavailable, err)
	}
	if audit.Version == 0 || !hasInsightManagementCatalogRelease(audit.History[audit.Version-1]) {
		return nil, nil, nil
	}
	sources, err := OpenInsightSourcesRepo(ctx, session, keyspace, projects, accounts)
	if err != nil {
		return nil, nil, err
	}
	management, err := OpenInsightManagementRepo(ctx, session, keyspace, sources)
	if err != nil {
		return nil, nil, err
	}
	writer, err := OpenInsightExecutionWriter(ctx, session, keyspace, sources)
	if err != nil {
		return nil, nil, err
	}
	return management, insightHTTPIntake{SourceCredentialLookup: sources, ExecutionWriter: writer}, nil
}
