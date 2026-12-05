// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// CheckMongoCutoverReady compares the restored projection with the authenticated
// source image. Its only writes populate temporary comparison tables.
func (s *Schema) CheckMongoCutoverReady(ctx context.Context, operation, manifest, targetID, owner string,
	origin storage.MongoCutoverSource, image storage.RuntimeArchive) (storage.CutoverStage, error) {
	var result storage.CutoverStage
	if !identifier.MatchString(targetID) || len(owner) < 16 || !validMongoStageImage(image, operation, manifest, origin) {
		return result, claimFault("VALIDATION", "Supply an authenticated MongoDB image, Owner and target ID.")
	}
	plan, err := prepareMongoStage(image)
	if err != nil {
		return result, err
	}
	err = pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return err
		}
		if status.Version < mongoCutoverTargetVersion || status.Version != status.TargetVersion {
			return claimFault("TARGET_MISMATCH", "Apply current PostgreSQL migrations before checking the MongoDB target.")
		}
		stage, err := readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		coordinates := storage.MongoCutoverTarget{Tenant: image.Tenant, TargetID: targetID, Operation: operation, ManifestSHA256: manifest, Source: origin}
		if stage.Phase != "staged" || !mongoStageMatches(stage, coordinates) {
			return claimFault("TARGET_MISMATCH", "The staged PostgreSQL database does not match the original MongoDB freeze, backup and target ID.")
		}
		if err := authenticateFrozenRuntimeOwner(ctx, tx, image.Tenant, owner); err != nil {
			return err
		}
		if err := s.verifyMongoStageContent(ctx, tx, status.Version, stage, plan); err != nil {
			return err
		}
		result = stage
		return nil
	})
	if err != nil {
		return storage.CutoverStage{}, cutoverDatabaseError(err)
	}
	return result, nil
}

func mongoStageMatches(stage storage.CutoverStage, target storage.MongoCutoverTarget) bool {
	return stage.MongoSource != nil && *stage.MongoSource == target.Source && stage.Tenant == target.Tenant &&
		stage.SourceOperation == target.Operation && stage.SourceSHA256 == target.ManifestSHA256 && stage.TargetID == target.TargetID
}

func (s *Schema) verifyMongoStageContent(ctx context.Context, tx pgx.Tx, version int, stage storage.CutoverStage, plan mongoStagePlan) error {
	if len(plan.deferred) != 0 || len(stage.Deferred) != 0 {
		return claimFault("CUTOVER_INCOMPLETE", "The MongoDB image or the staged PostgreSQL target still has deferred data.")
	}
	usedKeys := make(map[mongoContentKey]bool)
	if err := s.verifyMongoDocuments(ctx, tx, stage.Tenant, plan.documents, usedKeys); err != nil {
		return err
	}
	indexed, err := s.verifyMongoMemory(ctx, tx, stage.Tenant, plan.memory, usedKeys)
	if err != nil {
		return err
	}
	verified := make(map[string]int64)
	for _, plans := range []storage.RuntimeArchivePlanDrafts{plan.drafts, plan.conflicts} {
		if err := s.verifyRuntimePlanDrafts(ctx, tx, stage.Tenant, plans, verified, usedKeys); err != nil {
			return err
		}
	}
	if err := s.verifyMongoGraphs(ctx, tx, stage.Tenant, plan.graphs, verified, usedKeys); err != nil {
		return err
	}
	tables := append(slices.Clone(plan.tables), plan.graphs.tables...)
	if plan.memory.versions > 0 {
		verified["memory_entries"] = plan.memory.versions
		verified["memory_search_projection"] = indexed
		for _, table := range plan.memory.tables[1:] {
			if table.Relation == "memory_file_conflicts" {
				if err := s.verifyMongoFileConflicts(ctx, tx, stage.Tenant, table, plan.memory.files.conflicts, usedKeys); err != nil {
					return err
				}
				verified[table.Name] = plan.memory.files.conflicts
			} else {
				tables = append(tables, table)
			}
		}
	}
	if len(usedKeys) != 0 {
		var registered int
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM mantis.plan_content_keys WHERE tenant_id=$1`, stage.Tenant).Scan(&registered); err != nil {
			return err
		}
		if registered != len(usedKeys) {
			return mongoTargetRowMismatch("plan_content_keys")
		}
	}
	if plan.documents.count > 0 {
		verified["plan_documents"] = plan.documents.count
	}
	if err := verifyMongoProjectionRows(ctx, tx, stage, tables, verified, len(usedKeys) != 0); err != nil {
		return err
	}
	if err := requireMongoTargetClock(ctx, tx, stage.Tenant); err != nil {
		return err
	}
	return s.verifySealableCutoverContent(ctx, tx, version, stage)
}

type mongoComparisonRelation struct {
	temp    pgx.Identifier
	columns []string
}

func verifyMongoProjectionRows(ctx context.Context, tx pgx.Tx, stage storage.CutoverStage, tables []storage.CutoverTable,
	verified map[string]int64, verifiedContentKeys bool) error {
	var tenantMatches bool
	if err := tx.QueryRow(ctx, `SELECT count(*)=1 AND count(*) FILTER (WHERE id=$1)=1 FROM mantis.tenants`, stage.Tenant).Scan(&tenantMatches); err != nil {
		return err
	}
	if !tenantMatches {
		return mongoTargetRowMismatch("tenants")
	}
	compared := make(map[string]int64, len(tables))
	maps.Copy(compared, verified)
	byRelation := make(map[string]mongoComparisonRelation)
	for _, table := range tables {
		comparison, found := byRelation[table.Relation]
		if !found {
			comparison = mongoComparisonRelation{temp: pgx.Identifier{"pg_temp", fmt.Sprintf("mongo_expected_%d", len(byRelation))}, columns: table.Columns}
			actual := pgx.Identifier{"mantis", table.Relation}.Sanitize()
			if _, err := tx.Exec(ctx, `CREATE TEMP TABLE `+comparison.temp.Sanitize()+` ON COMMIT DROP AS SELECT `+
				mongoComparisonColumns(comparison.columns)+` FROM `+actual+` WITH NO DATA`); err != nil {
				return err
			}
			byRelation[table.Relation] = comparison
		} else if !slices.Equal(comparison.columns, table.Columns) {
			return mongoTargetRowMismatch(table.Relation)
		}
		count, err := copyCutoverRows(ctx, tx, comparison.temp, table)
		if err != nil {
			return err
		}
		compared[table.Name] = count
	}
	if !maps.Equal(compared, stage.Copied) {
		return claimFault("TARGET_MISMATCH", "The PostgreSQL staging report differs from the authenticated MongoDB projection.")
	}
	relations, err := cutoverRelationNames(ctx, tx)
	if err != nil {
		return err
	}
	for _, relation := range relations {
		if _, compared := verified[relation]; compared || relation == "tenants" || verifiedContentKeys && relation == "plan_content_keys" {
			continue
		}
		actual := pgx.Identifier{"mantis", relation}.Sanitize()
		query := `SELECT NOT EXISTS(SELECT 1 FROM ` + actual + `)`
		if comparison, found := byRelation[relation]; found {
			columns := mongoComparisonColumns(comparison.columns)
			stored := `SELECT ` + columns + ` FROM ` + actual
			expected := `SELECT ` + columns + ` FROM ` + comparison.temp.Sanitize()
			query = `SELECT NOT EXISTS((` + stored + ` EXCEPT ALL ` + expected + `) UNION ALL (` + expected + ` EXCEPT ALL ` + stored + `))`
		}
		var match bool
		if err := tx.QueryRow(ctx, query).Scan(&match); err != nil {
			return err
		}
		if !match {
			return mongoTargetRowMismatch(relation)
		}
	}
	return nil
}

func mongoComparisonColumns(columns []string) string {
	quoted := make([]string, len(columns))
	for i, column := range columns {
		quoted[i] = pgx.Identifier{column}.Sanitize()
	}
	return strings.Join(quoted, ",")
}

func mongoTargetRowMismatch(relation string) error {
	return claimFault("TARGET_MISMATCH", "PostgreSQL staged rows differ in "+relation+".")
}
