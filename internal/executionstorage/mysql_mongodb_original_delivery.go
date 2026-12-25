// SPDX-License-Identifier: GPL-3.0-only

package executionstorage

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"agentflow/internal/domain"
)

// These are the original delivery relations for the MongoDB and ScyllaDB
// report return formats. Execution-only manifests keep their existing hashes.
var mysqlMongoOriginalDeliveryManifest = []reverseManifestRelation{
	{name: "repositories", columns: "id:s project_id:s name:s payload:j created_at:d updated_at:d", order: "id"},
	{name: "mr_delivery_states", columns: "mr_project:s mr_iid:i issue_id:s mr_url:s state:s target_branch:s registered_by:i merged_at:d checked_at:d created_at:d updated_at:d", order: "mr_project, mr_iid"},
}

func readMySQLMongoOriginalDelivery(ctx context.Context, conn *sql.Conn, snapshot *MySQLMongoProjectSnapshot) error {
	plan := snapshot.Plan
	if plan.MRHistoryVersion != MySQLMongoMRRepositoryAnchorsVersion || plan.Counts.MRHistoryRows == 0 {
		return nil
	}
	if plan.Version != MySQLMongoIssueDispatchExportVersion || plan.Counts.MRRepositoryAnchors == 0 {
		return errors.New("nonempty MongoDB MR handoff requires the verified original Issue dispatch and repository archive")
	}
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	relations := mysqlReverseRelationsFor(mysqlMongoOriginalDeliveryManifest)
	if err := checkMySQLReverseRowCatalog(ctx, tx, relations); err != nil {
		return err
	}
	// Count first so unsupported large repository payloads cannot enter the
	// process or its journal. The caller holds the global original read lock.
	var bounded bool
	if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(OCTET_LENGTH(payload)),0) <= 65536
		AND COALESCE(SUM(OCTET_LENGTH(payload)),0) <= ? FROM repositories`, mysqlMongoMaxProofBytes).Scan(&bounded); err != nil || !bounded {
		return errors.New("MongoDB handoff original repository payloads exceed their reverse bound")
	}
	var rows []MySQLReverseStageRow
	for _, relation := range relations {
		cells, err := readMySQLReverseBaselineRelation(ctx, tx, relation)
		if err != nil {
			return err
		}
		rows = append(rows, cells...)
	}
	for _, row := range rows {
		if row.Table == "repositories" {
			if err := validateMySQLMongoOriginalRepository(row, plan.ProjectID); err != nil {
				return err
			}
		}
	}
	digest, counts, ordered, err := bindMySQLReverseStageRows(relations, []string{"mysql-mongodb-original-delivery-v1", plan.SourceSHA256}, rows)
	if err != nil {
		return err
	}
	if counts["repositories"] != plan.Counts.MRRepositoryAnchors || counts["mr_delivery_states"] != plan.Counts.MRHistoryRows {
		return errors.New("MongoDB handoff original delivery row census differs from the approved archive")
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	snapshot.OriginalDeliverySHA, snapshot.OriginalDeliveryRows = digest, ordered
	return nil
}

func validateMySQLMongoOriginalRepository(row MySQLReverseStageRow, projectID string) error {
	var repo domain.Repository
	payload, ok := row.Values[3].(json.RawMessage)
	if !ok {
		return errors.New("MongoDB handoff original repository lacks its exact persisted definition")
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&repo) != nil || !json.Valid(payload) || repo.ID != row.Values[0] ||
		repo.ProjectID != row.Values[1] || repo.ProjectID != projectID || repo.Name != row.Values[2] ||
		repo.LocalPath != "" || repo.PipelineURLPattern != "" || repo.PipelineDefID != 0 || repo.PipelineProjectID != 0 ||
		repo.WorkBranchNaming != nil || domain.URLHasCredentials(repo.CloneURL) || domain.URLHasCredentials(repo.WebURL) {
		return errors.New("MongoDB handoff original repository is outside the reversible definition scope")
	}
	return nil
}
