// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnGraphs keeps the verified source rows and blobs available throughout staging.
func (s *Schema) WithVerifiedMongoReturnGraphs(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnGraphs) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		builds, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,repository_id,id,branch,commit_oid,
			indexer_version,config_sha256,state,COALESCE(snapshot_id,''),COALESCE(failure_code,''),created_at
			FROM mantis.repository_graph_builds WHERE tenant_id=$1 ORDER BY project_id,repository_id,id`, readMongoReturnGraphBuild)
		if err != nil {
			return err
		}
		targets, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,repository_id,branch,desired_build_id,COALESCE(current_snapshot_id,'')
			FROM mantis.repository_graph_targets WHERE tenant_id=$1 ORDER BY project_id,repository_id,branch`,
			func(row pgx.CollectableRow) (storage.MongoReturnGraphTarget, error) {
				var target storage.MongoReturnGraphTarget
				err := row.Scan(&target.Project, &target.RepositoryID, &target.Branch, &target.DesiredBuildID, &target.CurrentSnapshotID)
				return target, err
			})
		if err != nil {
			return err
		}
		receipts, err := readMongoReturnReceipts(ctx, tx, tenant, `kind='`+storage.GraphPublicationKind+`'`)
		if err != nil {
			return err
		}
		keys, err := s.loadReturnContentKeys(ctx, tx, tenant)
		if err != nil {
			return err
		}
		return consume(ctx, storage.MongoReturnGraphs{Source: source, Builds: builds, Targets: targets, Receipts: receipts,
			Open: func(ctx context.Context) (storage.CutoverGraphs, error) {
				return s.openReturnGraphs(ctx, tx, tenant, keys)
			}})
	})
}

func readMongoReturnGraphBuild(row pgx.CollectableRow) (storage.RuntimeArchiveGraphBuild, error) {
	var build storage.RuntimeArchiveGraphBuild
	err := row.Scan(&build.Project, &build.RepositoryID, &build.ID, &build.Branch, &build.Commit,
		&build.IndexerVersion, &build.IndexConfigSHA256, &build.State, &build.SnapshotID, &build.FailureCode, &build.CreatedAt)
	return build, err
}
