// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"maps"
	"slices"

	"agentflow/internal/executionstorage"

	"go.mongodb.org/mongo-driver/v2/bson"
)

func collectMongoNativeFamilyReturn(ctx context.Context, target mongoMigrationTarget, original executionstorage.MySQLMongoProjectSnapshot,
	stage mysqlMongoVerifiedStage, verifiedStage, verifiedLineage string,
) ([]executionstorage.MySQLReverseStageRow, []string, error) {
	lineage, err := readMySQLMongoFamilyLineage(ctx, target.execution, stage, verifiedStage)
	if err != nil {
		return nil, nil, err
	}
	digest, err := hashMySQLMongoReport(lineage.receipt)
	if err != nil || digest != verifiedLineage || len(lineage.attempts) == 0 {
		return nil, nil, errors.New("MongoDB native family return requires the exact independent lineage receipt with new child attempts")
	}
	codec := newMongoReverseCodec(target.execution, original, executionstorage.MongoMySQLReverseNativeFamilyFormat)
	codec.family = &lineage
	if err := codec.collect(ctx, target.catalogVersion); err != nil {
		return nil, nil, err
	}
	if err := codec.collectFamilyAttemptEvidence(ctx); err != nil {
		return nil, nil, err
	}
	return codec.rows, codec.runs, nil
}

func (codec *mongoReverseCodec) collectFamilyAttemptEvidence(ctx context.Context) error {
	runners := make(map[string]bool)
	for _, observed := range codec.family.runs {
		runners[observed.run.ExecutionContext.ExecutionRunnerID] = true
	}
	// Revoked Runner identities are local authentication tombstones. An active
	// machine, residual task, or checkpoint requires a separate return codec.
	if err := walkMongoReverseDocuments(ctx, codec.db, runnerRegistryEntries, bson.D{}, func(raw bson.Raw) error {
		if err := requireMongoReverseFields(raw, "revoked family Runner", "_id", "revoked_at_ns", "cleanup_pending"); err != nil {
			return err
		}
		var record runnerRevocation
		if err := bson.Unmarshal(raw, &record); err != nil || record.ID == "" || !runners[record.ID] || record.RevokedAtNS <= 0 || record.CleanupPending {
			return errors.New("MongoDB native family return found a Runner without exact completed revocation")
		}
		return nil
	}); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(codec.family.attempts)) {
		receipt := codec.family.attempts[id]
		parent := codec.family.runs[receipt.ID.ParentID].run.Nodes[receipt.ID.NodeID]
		if err := codec.add(executionstorage.MongoMySQLNativeFamilyAttemptsTable, map[string]any{
			"child_run_id": id, "parent_run_id": receipt.ID.ParentID, "parent_node_id": receipt.ID.NodeID,
			"attempt": int64(receipt.ID.Attempt), "project_id": receipt.ProjectID, "workflow_id": receipt.WorkflowID,
			"workspace_run_id": receipt.WorkspaceID, "created_at": receipt.CreatedAt.UTC(),
			"parent_attempt": int64(parent.Attempt), "current_attachment": parent.ChildRunID == id,
		}); err != nil {
			return err
		}
	}
	return nil
}
