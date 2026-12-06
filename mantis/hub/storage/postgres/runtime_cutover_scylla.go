// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"maps"
	"regexp"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

var scyllaCutoverDigest = regexp.MustCompile(`^[0-9a-f]{64}$`)

// validScyllaArchiveCoordinates checks authenticated archive metadata before using it as a stage identity.
func validScyllaArchiveCoordinates(source storage.ScyllaCutoverTarget) bool {
	return identifier.MatchString(source.Tenant) && (source.Root == "" || scyllaCutoverDigest.MatchString(source.Root)) &&
		scyllaCutoverDigest.MatchString(source.ArchiveSHA256) && source.Revision > 0 && source.StorageEpoch > 0 && source.CatalogVersion > 0
}

// StageScyllaCutover copies a verified archive and installs the target fence in the same commit.
func (s *Schema) StageScyllaCutover(ctx context.Context, operation string, image storage.RuntimeArchive) (storage.CutoverStage, error) {
	return s.stageScyllaCutoverOn(ctx, s.pool, operation, image)
}

func (s *Schema) stageScyllaCutoverOn(ctx context.Context, writer transactionStarter, operation string, image storage.RuntimeArchive) (storage.CutoverStage, error) {
	source := storage.ScyllaCutoverTarget{Tenant: image.Tenant, Root: image.Root, Revision: image.Revision,
		StorageEpoch: image.StorageEpoch, ArchiveSHA256: image.ArchiveSHA256, CatalogVersion: image.CatalogVersion}
	var empty storage.CutoverStage
	if image.Unmapped["knowledge-retention"] > 0 {
		return empty, errors.New("complete the pending ScyllaDB knowledge retention request before staging")
	}
	if image.Unmapped[storage.RuntimeArchiveUnsettledRunner] > 0 {
		return empty, errors.New("settle Runner executions and release their task occupancy on the ScyllaDB source before staging")
	}
	if !identifier.MatchString(operation) || !validScyllaArchiveCoordinates(source) || image.CommittedAt.IsZero() || len(image.Unmapped) != 0 {
		return empty, errors.New("PostgreSQL staging requires a verified ScyllaDB archive without unknown records")
	}
	rows, err := scyllaRuntimeStageImage(image)
	if err != nil {
		return empty, err
	}
	links, _ := runtimeStageGraphBuilds(image)
	objects := make(map[cutoverGraphCoordinate]runtimeGraphObject)
	deferred := map[string]int64{}
	var out storage.CutoverStage
	err = taskCommand(ctx, writer, func(tx pgx.Tx) error {
		if len(objects) > 0 {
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
		if status.Version < scyllaCredentialProvenanceVersion || status.Version != status.TargetVersion {
			return errors.New("apply current PostgreSQL migrations before staging a ScyllaDB archive")
		}
		prior, err := readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		augment := prior.Phase != "unstaged"
		if augment {
			expected := source
			expected.TargetID = prior.TargetID
			if prior.Phase != "staged" || prior.ScyllaSource == nil || *prior.ScyllaSource != expected || prior.SourceOperation != operation {
				return errors.New("the target already holds a different cutover or has accepted writes")
			}
		} else if err := insertCutoverTenant(ctx, tx, source.Tenant); err != nil {
			return err
		}
		copied := maps.Clone(prior.Copied)
		if copied == nil {
			copied = make(map[string]int64, len(rows)+len(links)+1)
		}
		rowsChanged, err := copyCutoverProjections(ctx, tx, source.Tenant, rows, copied, augment)
		if err != nil {
			return err
		}
		graphsChanged, err := s.stageCutoverGraphs(ctx, tx, source.Tenant, image.OpenGraphs, copied, augment, objects)
		if err != nil {
			return err
		}
		linksChanged, err := copyCutoverProjections(ctx, tx, source.Tenant, links, copied, augment)
		if err != nil {
			return err
		}
		documentsChanged, err := s.stageCutoverDocuments(ctx, tx, source.Tenant, image.OpenDocuments, copied, augment)
		if err != nil {
			return err
		}
		memoryChanged, err := s.stageCutoverMemory(ctx, tx, source.Tenant, image.MemoryTables, copied, augment)
		if err != nil {
			return err
		}
		plansChanged, err := s.stageScyllaPlanData(ctx, tx, image, copied, augment)
		if err != nil {
			return err
		}
		if err := s.verifySealableCutoverContent(ctx, tx, status.Version, storage.CutoverStage{Tenant: source.Tenant, Copied: copied}); err != nil {
			return err
		}
		if augment {
			if !rowsChanged && !graphsChanged && !linksChanged && !documentsChanged && !memoryChanged && !plansChanged && maps.Equal(prior.Deferred, deferred) {
				out = prior
				return nil
			}
			if _, err := tx.Exec(ctx, `UPDATE mantis.cutover_target_stage SET copied=$1,deferred=$2 WHERE id=1`, copied, deferred); err != nil {
				return err
			}
		} else {
			if _, err := tx.Exec(ctx, `INSERT INTO mantis.cutover_target_stage
				(id,tenant_id,source_cutover_id,source_epoch,source_sha256,copied,deferred,target_database_oid,
				 scylla_root,scylla_revision,scylla_catalog_version)
				VALUES(1,$1,$2,$3,$4,$5,$6,(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database()),$7,$8,$9)`,
				source.Tenant, operation, source.StorageEpoch, source.ArchiveSHA256, copied, deferred,
				source.Root, source.Revision, source.CatalogVersion); err != nil {
				return err
			}
			if err := installCutoverTargetFences(ctx, tx); err != nil {
				return err
			}
		}
		out, err = readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		return checkCutoverTarget(ctx, tx)
	})
	if err != nil && len(objects) > 0 && !errors.Is(err, errUnknownTaskCommit) {
		err = errors.Join(err, s.discardCutoverGraphObjects(ctx, objects))
	}
	out, err = s.recoverRuntimeCutoverStage(ctx, operation, out, err)
	if err != nil {
		return empty, cutoverDatabaseError(err)
	}
	return out, nil
}

func (s *Schema) stageScyllaPlanData(ctx context.Context, tx pgx.Tx, image storage.RuntimeArchive, copied map[string]int64, augment bool) (bool, error) {
	drafts := image.PlanDrafts
	if conflicts := image.PlanConflicts; conflicts.Rows != 0 {
		if conflicts.Rows < 0 || conflicts.Table.Open == nil || conflicts.Table.Name != "plan_import_conflicts" {
			return false, errors.New("invalid ScyllaDB OpenSpec import conflict projection")
		}
		drafts.Tables = append(append([]storage.CutoverTable{}, drafts.Tables...), conflicts.Table)
		drafts.Counts = maps.Clone(drafts.Counts)
		if drafts.Counts == nil {
			drafts.Counts = make(map[string]int64)
		}
		drafts.Counts[conflicts.Table.Name] = conflicts.Rows
	}
	changed, err := s.stageCutoverPlans(ctx, tx, image.Tenant, drafts.Tables, copied, augment)
	if err != nil {
		return false, err
	}
	return changed, s.verifyRuntimePlanDrafts(ctx, tx, image.Tenant, drafts, make(map[string]int64), make(map[mongoContentKey]bool))
}
