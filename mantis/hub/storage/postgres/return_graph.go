// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var returnGraphLinks = []returnProjection{
	{"repository_graph_builds", "repository_id id branch commit_oid indexer_version config_sha256 state snapshot_id failure_code created",
		`SELECT repository_id,id,branch,commit_oid,indexer_version,config_sha256,state,snapshot_id,failure_code,created_at
		FROM mantis.repository_graph_builds WHERE tenant_id=$1 ORDER BY project_id,repository_id,id`},
	{"repository_graph_targets", "repository_id branch desired_build_id current_snapshot_id",
		`SELECT repository_id,branch,desired_build_id,current_snapshot_id
		FROM mantis.repository_graph_targets WHERE tenant_id=$1 ORDER BY project_id,repository_id,branch`},
}

type returnGraphs struct {
	returnRows
	schema *Schema
	tenant string
	keys   returnContentKeys
}

func (s *Schema) openReturnGraphs(ctx context.Context, tx pgx.Tx, tenant string, keys returnContentKeys) (storage.CutoverGraphs, error) {
	rows, err := tx.Query(ctx, `SELECT s.project_id,s.repository_id,`+graphSnapshotFields+`
		FROM mantis.repository_graph_snapshots s WHERE s.tenant_id=$1 ORDER BY s.project_id,s.repository_id,s.id`, tenant)
	if err != nil {
		return nil, cutoverDatabaseError(err)
	}
	return returnGraphs{returnRows: returnRows{rows}, schema: s, tenant: tenant, keys: keys}, nil
}

func (r returnGraphs) Graph(ctx context.Context) (storage.CutoverGraph, error) {
	var graph storage.CutoverGraph
	var object runtimeGraphObject
	err := r.Scan(&graph.Project, &graph.RepositoryID, &graph.ID, &graph.Commit, &graph.IndexerVersion, &graph.IndexConfigSHA256,
		&graph.ContentSHA256, &graph.ContentBytes, &graph.Coverage, &graph.CreatedAt, &object.digest, &object.size)
	if err != nil {
		return graph, cutoverDatabaseError(err)
	}
	if err := r.schema.requireGraphBlobs(); err != nil {
		return graph, err
	}
	ref := storage.RuntimeRepositoryRef{ProjectKey: storage.ProjectKey{Tenant: r.tenant, Project: graph.Project}, RepositoryID: graph.RepositoryID}
	sealed, err := r.schema.readRuntimeGraphEnvelope(ctx, ref, graph.GraphSnapshot, object)
	if err != nil {
		return graph, err
	}
	if err := r.keys.ledger.verifyHeader(graph.Project, sealed); err != nil {
		return graph, err
	}
	keys := runtimePlanKeys{keyring: r.keys.keys, project: graph.Project, scope: "mantis-postgres-graph/v1:" + r.tenant}
	graph.CreatedAt = graph.CreatedAt.UTC()
	graph.Body, err = openRuntimeGraphEnvelope(keys, graph.RepositoryID, graph.GraphSnapshot, sealed)
	return graph, err
}
