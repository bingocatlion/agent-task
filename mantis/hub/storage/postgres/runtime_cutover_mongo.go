// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"regexp"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var mongoCutoverSourceID = regexp.MustCompile(`^[0-9a-f]{32}$`)

func validMongoStageCoordinates(tenant, operation, manifest string, origin storage.MongoCutoverSource) bool {
	return identifier.MatchString(tenant) && identifier.MatchString(operation) && storage.ValidSHA256(manifest) &&
		mongoCutoverSourceID.MatchString(origin.SourceID) && storage.ValidSHA256(origin.TenantSHA256) && origin.CatalogVersion >= 27 && origin.Epoch > 1
}

// StageMongoCutover copies validated current-state rows into an empty target and
// installs the write fence in the same transaction as the source receipt.
func (s *Schema) StageMongoCutover(ctx context.Context, operation, manifest string, origin storage.MongoCutoverSource,
	image storage.RuntimeArchive) (storage.CutoverStage, error) {
	return s.stageMongoCutoverOn(ctx, s.pool, operation, manifest, origin, image)
}

func (s *Schema) stageMongoCutoverOn(ctx context.Context, writer transactionStarter, operation, manifest string,
	origin storage.MongoCutoverSource, image storage.RuntimeArchive) (storage.CutoverStage, error) {
	var out storage.CutoverStage
	if !validMongoStageImage(image, operation, manifest, origin) {
		return out, errors.New("PostgreSQL staging requires an authenticated, quiescent MongoDB source freeze")
	}
	plan, err := prepareMongoStage(image)
	if err != nil {
		return out, err
	}
	objects := make(map[cutoverGraphCoordinate]runtimeGraphObject)
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if len(objects) != 0 {
			if err := s.discardCutoverGraphObjects(ctx, objects); err != nil {
				return err
			}
			clear(objects)
		}
		if _, err := tx.Exec(ctx, `LOCK TABLE mantis.tenants IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return err
		}
		if status.Version < mongoCutoverTargetVersion || status.Version != status.TargetVersion {
			return errors.New("apply current PostgreSQL migrations before staging a MongoDB backup")
		}
		prior, err := readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		if prior.Phase != "unstaged" {
			if prior.Phase != "staged" || prior.MongoSource == nil || *prior.MongoSource != origin || prior.Tenant != image.Tenant ||
				prior.SourceOperation != operation || prior.SourceSHA256 != manifest {
				return errors.New("the PostgreSQL target already holds a different staged cutover")
			}
			out, err = s.augmentMongoStage(ctx, tx, status.Version, prior, plan, objects)
			return err
		}
		if err := insertCutoverTenant(ctx, tx, image.Tenant); err != nil {
			return err
		}
		copied := make(map[string]int64, len(plan.tables))
		if _, err := copyCutoverProjections(ctx, tx, image.Tenant, plan.tables, copied, false); err != nil {
			return err
		}
		if err := s.stageMongoDocuments(ctx, tx, image.Tenant, plan.documents, copied, false); err != nil {
			return err
		}
		if err := s.stageMongoMemory(ctx, tx, image.Tenant, plan.memory, copied, false); err != nil {
			return err
		}
		for _, plans := range []storage.RuntimeArchivePlanDrafts{plan.drafts, plan.conflicts} {
			if err := s.stageMongoPlanDrafts(ctx, tx, image.Tenant, plans, copied, false); err != nil {
				return err
			}
		}
		if err := s.stageMongoGraphs(ctx, tx, image.Tenant, plan.graphs, copied, false, objects); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO mantis.cutover_target_stage
			(id,tenant_id,source_cutover_id,source_epoch,source_sha256,copied,deferred,target_database_oid,
			 mongo_source_id,mongo_tenant_sha256,mongo_catalog_version)
			VALUES(1,$1,$2,$3,$4,$5,$6,(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()),$7,$8,$9)`,
			image.Tenant, operation, origin.Epoch, manifest, copied, plan.deferred, origin.SourceID, origin.TenantSHA256, origin.CatalogVersion); err != nil {
			return err
		}
		if err := installCutoverTargetFences(ctx, tx); err != nil {
			return err
		}
		out, err = readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		return checkCutoverTarget(ctx, tx)
	})
	if err != nil && len(objects) != 0 && !errors.Is(err, errUnknownTaskCommit) {
		err = errors.Join(err, s.discardCutoverGraphObjects(ctx, objects))
	}
	out, err = s.recoverRuntimeCutoverStage(ctx, operation, out, err)
	if err != nil {
		return storage.CutoverStage{}, cutoverDatabaseError(err)
	}
	return out, nil
}

func validMongoStageImage(image storage.RuntimeArchive, operation, manifest string, origin storage.MongoCutoverSource) bool {
	return validMongoStageCoordinates(image.Tenant, operation, manifest, origin) && image.CatalogVersion == origin.CatalogVersion &&
		!image.CommittedAt.IsZero() && len(image.Execution.Leases) == 0
}

type mongoStagePlan struct {
	tables             []storage.CutoverTable
	upgrades           []mongoStageProjection
	deferred           map[string]int64
	documents          mongoDocuments
	memory             mongoMemory
	drafts             storage.RuntimeArchivePlanDrafts
	conflicts          storage.RuntimeArchivePlanDrafts
	graphs             mongoGraphs
	runnerRetryCleared int64
}

func prepareMongoStage(image storage.RuntimeArchive) (mongoStagePlan, error) {
	var plan mongoStagePlan
	tables, err := runtimeStageCoreTables(image, nil)
	if err != nil {
		return plan, err
	}
	taskReceipts, err := mongoStageTaskReceipts(image.Tenant, image.History.CommandReceipts, image.Execution.ClaimReceipts)
	if err != nil {
		return plan, err
	}
	plan.tables = tables
	plan.runnerRetryCleared = int64(image.Runner.RetryClearedTasks)
	plan.graphs, err = prepareMongoGraphs(image)
	if err != nil {
		return mongoStagePlan{}, err
	}
	plan.drafts = image.PlanDrafts
	if conflicts := image.PlanConflicts; conflicts.Rows != 0 {
		if conflicts.Rows < 0 || conflicts.Table.Open == nil || conflicts.Table.Name != "plan_import_conflicts" {
			return mongoStagePlan{}, errors.New("invalid MongoDB OpenSpec conflict coverage in the staging projection")
		}
		plan.conflicts = storage.RuntimeArchivePlanDrafts{Tables: []storage.CutoverTable{conflicts.Table},
			Counts: map[string]int64{"plan_import_conflicts": conflicts.Rows}, SourceKeys: conflicts.SourceKeys}
	}
	plan.documents = mongoDocuments{open: image.OpenDocuments, count: int64(image.Knowledge.Documents),
		sourceKeys: int64(image.Knowledge.DocumentSourceKeys)}
	plan.memory = mongoMemory{tables: image.MemoryTables, versions: int64(image.Knowledge.MemoryVersions),
		heads: int64(image.Knowledge.MemoryHeads), tombstones: int64(image.Knowledge.Tombstones), sourceKeys: int64(image.Knowledge.MemorySourceKeys),
		files: mongoMemoryFiles{conflicts: int64(image.Knowledge.FileConflicts), pins: int64(image.Knowledge.FilePins)}}
	for _, receipt := range image.KnowledgeReceipts {
		switch receipt.Kind {
		case storage.DocumentWriteKind:
			plan.documents.receipts++
		case "memory-file-sync", "memory-file-resolve", storage.MemoryFilePinKind, storage.MemoryFileRetentionKind:
			plan.memory.files.receipts++
		case storage.MemoryWriteKind, "memory-delete", storage.MemorySearchRebuildKind:
			plan.memory.receipts++
		}
	}
	if (plan.documents.count == 0) != (plan.documents.open == nil) ||
		(plan.documents.count > 0 && plan.documents.sourceKeys <= 0) {
		return mongoStagePlan{}, errors.New("invalid MongoDB document coverage in the staging projection")
	}
	if (plan.memory.versions == 0) != (len(plan.memory.tables) == 0) ||
		(plan.memory.versions > 0 && plan.memory.tables[0].Name != "memory_entries") {
		return mongoStagePlan{}, errors.New("invalid MongoDB memory coverage in the staging projection")
	}
	legacyRules, err := mongoStageLegacyRules(image)
	if err != nil {
		return plan, err
	}
	plan.upgrades = append(plan.upgrades, taskReceipts, legacyRules, mongoStageRegistrations(image))
	for _, project := range []func(storage.RuntimeArchive) (mongoStageProjection, error){
		mongoStageCredentialReceipts, mongoStageCheckpoints, mongoStageProvenance, mongoStageWritebackReceipts, mongoStageChecklistImportReceipts,
		mongoStageProvisioningReceipts, mongoStageRuleProjectEditReceipts, mongoStageRunnerSettingsReceipts, mongoStageIdentityPresenceReceipts, mongoStageGraphBuildReceipts, mongoStagePlanControlReceipts, mongoStageRecoveryPreparationReceipts, mongoStageProjectClocks,
		mongoStageGrantEpochs, mongoStageDocumentReceipts, mongoStageMemoryReceipts, mongoStageMemoryFileReceipts,
		mongoStageKnowledgeRetentionReceipts, mongoStageModernRules, mongoStageRepositoryRefs, mongoStageRunner,
	} {
		part, err := project(image)
		if err != nil {
			return mongoStagePlan{}, err
		}
		plan.upgrades = append(plan.upgrades, part)
	}
	for _, projection := range plan.upgrades {
		for _, batch := range projection.batches {
			if batch.count != 0 {
				plan.tables = append(plan.tables, batch.table)
			}
		}
	}
	// Fresh targets import the outbox as part of the core projection. Older
	// targets have a zero-count marker and need the authenticated intents copied.
	if count := int64(len(image.Execution.PendingWritebacks)); count != 0 {
		plan.upgrades = append(plan.upgrades, mongoStageProjection{
			batches:     []mongoStageBatch{{runtimeStagePendingWritebacks(image), count}},
			oldDeferred: map[string]int64{"task_writebacks": count},
		})
	}
	if count := int64(len(image.Presence)); count != 0 {
		for _, table := range tables {
			if table.Name == "agent_presence" {
				plan.upgrades = append(plan.upgrades, mongoStageProjection{
					batches:     []mongoStageBatch{{table, count}},
					oldDeferred: map[string]int64{"agents.presence": count},
				})
				break
			}
		}
	}
	plan.deferred = make(map[string]int64, len(image.Unmapped))
	for name, count := range image.Unmapped {
		plan.deferred[name] = int64(count)
	}
	return plan, nil
}
