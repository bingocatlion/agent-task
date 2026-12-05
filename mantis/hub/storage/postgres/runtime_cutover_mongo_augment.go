// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"maps"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type mongoStageBatch struct {
	table storage.CutoverTable
	count int64
}

type mongoStageProjection struct {
	batches     []mongoStageBatch
	oldDeferred map[string]int64
}

func mongoStageCheckpoints(image storage.RuntimeArchive) (mongoStageProjection, error) {
	versions := int64(len(image.History.Checkpoints))
	var latest int64
	for _, project := range image.Projects {
		for _, task := range project.Tasks {
			if task.Checkpoint != nil {
				latest++
			}
		}
	}
	if (versions != 0 && latest == 0) || versions < latest {
		return mongoStageProjection{}, errors.New("invalid MongoDB checkpoint coverage in the staging projection")
	}
	if versions == 0 {
		return mongoStageProjection{}, nil
	}
	tables, err := runtimeStageCheckpoints(image)
	if err != nil {
		return mongoStageProjection{}, err
	}
	return mongoStageProjection{batches: []mongoStageBatch{{tables[0], versions}, {tables[1], latest}},
		oldDeferred: map[string]int64{"task_checkpoints": versions}}, nil
}

// augmentMongoStage extends a stage of the same source backup. Each projection
// is an atomic group, justified by the exact deferred counts from the old stage.
func (s *Schema) augmentMongoStage(ctx context.Context, tx pgx.Tx, version int, prior storage.CutoverStage,
	plan mongoStagePlan, objects map[cutoverGraphCoordinate]runtimeGraphObject) (storage.CutoverStage, error) {
	previousCoverage := maps.Clone(plan.deferred)
	var missing []storage.CutoverTable
	coverageError := errors.New("the PostgreSQL stage has different MongoDB projection coverage")
	previousDocuments := prior.Copied["plan_documents"]
	previousReceipts := prior.Copied[mongoDocumentReceiptBatch]
	if previousDocuments != 0 && (previousDocuments != plan.documents.count || previousReceipts != plan.documents.receipts) ||
		previousDocuments == 0 && previousReceipts != 0 {
		return storage.CutoverStage{}, coverageError
	}
	addDocuments := plan.documents.count > 0 && previousDocuments == 0
	if addDocuments {
		previousCoverage["plan_documents"] += plan.documents.count
		previousCoverage["plan_content_keys"] += plan.documents.sourceKeys
	}
	previousMemory := prior.Copied["memory_entries"]
	previousMarkers := prior.Copied["memory_tombstones"]
	previousMemoryReceipts := prior.Copied[mongoMemoryReceiptBatch]
	_, hasSearch := prior.Copied["memory_search_projection"]
	if previousMemory != 0 && (previousMemory != plan.memory.versions || previousMarkers != plan.memory.tombstones || !hasSearch) ||
		previousMemory == 0 && (previousMarkers != 0 || hasSearch) ||
		previousMemoryReceipts != 0 && previousMemoryReceipts != plan.memory.receipts {
		return storage.CutoverStage{}, coverageError
	}
	addMemory := plan.memory.versions > 0 && previousMemory == 0
	if addMemory {
		previousCoverage["memory_revisions"] += plan.memory.versions
		previousCoverage["memory_heads"] += plan.memory.heads
		previousCoverage["plan_content_keys"] += plan.memory.sourceKeys
	}
	beforeFiles := mongoMemoryFiles{prior.Copied["memory_file_conflicts"], prior.Copied["memory_file_pins"], prior.Copied[mongoMemoryFileReceiptBatch]}
	if beforeFiles != (mongoMemoryFiles{}) && (beforeFiles != plan.memory.files || previousMemory == 0) {
		return storage.CutoverStage{}, coverageError
	}
	addFiles := beforeFiles != plan.memory.files
	if addFiles {
		if plan.memory.files.conflicts != 0 {
			previousCoverage["memory_file_conflicts"] += plan.memory.files.conflicts
		}
		if plan.memory.files.pins != 0 {
			previousCoverage["memory_file_pins"] += plan.memory.files.pins
		}
	}
	addDrafts, err := missingMongoPlanDrafts(plan.drafts, prior.Copied, previousCoverage)
	if err != nil {
		return storage.CutoverStage{}, err
	}
	addConflicts, err := missingMongoPlanDrafts(plan.conflicts, prior.Copied, previousCoverage)
	if err != nil {
		return storage.CutoverStage{}, err
	}
	addGraphs, err := missingMongoGraphs(plan.graphs, prior.Copied, previousCoverage)
	if err != nil {
		return storage.CutoverStage{}, err
	}
	for _, projection := range plan.upgrades {
		var pending []storage.CutoverTable
		for _, batch := range projection.batches {
			name := batch.table.Name
			count, present := prior.Copied[name]
			if (name == "writeback_outbox" || name == "agent_presence") && count == 0 && batch.count != 0 {
				present = false
			}
			if present || batch.count == 0 {
				if count != batch.count {
					return storage.CutoverStage{}, coverageError
				}
				continue
			}
			pending = append(pending, batch.table)
		}
		if len(pending) == 0 {
			continue
		}
		if len(pending) != len(projection.batches) {
			return storage.CutoverStage{}, coverageError
		}
		for name, count := range projection.oldDeferred {
			if count != 0 {
				previousCoverage[name] += count
			}
		}
		missing = append(missing, pending...)
	}
	retryState := storage.RuntimeArchiveUnverifiedRunnerRetry
	refreshRunnerRetries := plan.runnerRetryCleared > 0 && prior.Deferred[retryState] > plan.deferred[retryState]
	if refreshRunnerRetries {
		previousCoverage[retryState] += plan.runnerRetryCleared
	}
	if !maps.Equal(prior.Deferred, previousCoverage) {
		return storage.CutoverStage{}, coverageError
	}
	if len(missing) == 0 && !addDocuments && !addMemory && !addFiles && !addDrafts && !addConflicts && !addGraphs && !refreshRunnerRetries {
		return prior, nil
	}
	copied := maps.Clone(prior.Copied)
	for _, table := range missing {
		delete(copied, table.Name)
	}
	if _, err := copyCutoverProjections(ctx, tx, prior.Tenant, missing, copied, true); err != nil {
		return storage.CutoverStage{}, err
	}
	if addDocuments {
		if err := s.stageMongoDocuments(ctx, tx, prior.Tenant, plan.documents, copied, true); err != nil {
			return storage.CutoverStage{}, err
		}
	}
	if addMemory || addFiles {
		if err := s.stageMongoMemory(ctx, tx, prior.Tenant, plan.memory, copied, true); err != nil {
			return storage.CutoverStage{}, err
		}
	}
	if addDrafts {
		if err := s.stageMongoPlanDrafts(ctx, tx, prior.Tenant, plan.drafts, copied, true); err != nil {
			return storage.CutoverStage{}, err
		}
	}
	if addConflicts {
		if err := s.stageMongoPlanDrafts(ctx, tx, prior.Tenant, plan.conflicts, copied, true); err != nil {
			return storage.CutoverStage{}, err
		}
	}
	if addGraphs {
		if err := s.stageMongoGraphs(ctx, tx, prior.Tenant, plan.graphs, copied, true, objects); err != nil {
			return storage.CutoverStage{}, err
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.cutover_target_stage SET copied=$1,deferred=$2 WHERE id=1`, copied, plan.deferred); err != nil {
		return storage.CutoverStage{}, err
	}
	if err := checkCutoverTarget(ctx, tx); err != nil {
		return storage.CutoverStage{}, err
	}
	return readCutoverTarget(ctx, tx, version)
}
