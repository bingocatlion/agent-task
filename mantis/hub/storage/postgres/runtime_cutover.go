// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

func readCutoverTarget(ctx context.Context, q catalog, version int) (storage.CutoverStage, error) {
	var out storage.CutoverStage
	var source storage.SnapshotCutover
	var copied, deferred, returnSeal, scyllaSeal, mongoSeal []byte
	identity := `''`
	if version >= cutoverIdentityVersion {
		identity = `target_id::text`
	}
	activation := `NULL::text,NULL::timestamptz,NULL::timestamptz,NULL::text`
	if version >= cutoverActivationVersion {
		activation = `activated_target_id::text,source_sealed_at,activated_at,activated_by`
	}
	returnRecord := `NULL::text,NULL::text,NULL::bigint,NULL::text,NULL::timestamptz,NULL::text`
	if version >= cutoverReturnVersion {
		returnRecord = `return_source_id::text,return_id,return_epoch,return_phase,return_changed_at,return_actor`
	}
	sealRecord := `NULL::jsonb`
	if version >= cutoverReturnSealVersion {
		sealRecord = `return_seal`
	}
	scyllaSource := `NULL::text,NULL::bigint,NULL::integer`
	if version >= scyllaCutoverTargetVersion {
		scyllaSource = `scylla_root,scylla_revision,scylla_catalog_version`
	}
	scyllaSealRecord := `NULL::jsonb`
	if version >= scyllaCredentialProvenanceVersion {
		scyllaSealRecord = `scylla_seal`
	}
	mongoSource := `NULL::text,NULL::text,NULL::integer`
	if version >= mongoCutoverTargetVersion {
		mongoSource = `mongo_source_id,mongo_tenant_sha256,mongo_catalog_version`
	}
	mongoSealRecord := `NULL::jsonb`
	if version >= mongoCutoverActivationVersion {
		mongoSealRecord = `mongo_seal`
	}
	var mongoID, mongoDigest *string
	var mongoVersion *int
	var scyllaRoot *string
	var scyllaRevision *int64
	var scyllaVersion *int
	var targetID, actor, returnedID, returnID, returnPhase, returnActor *string
	var sourceSealed, activatedAt, returnChangedAt *time.Time
	var returnEpoch *int64
	err := q.QueryRow(ctx, `SELECT tenant_id,source_cutover_id,source_epoch,source_sha256,copied,deferred,`+identity+`,`+activation+`,`+returnRecord+`,`+sealRecord+`,`+scyllaSource+`,`+scyllaSealRecord+`,`+mongoSource+`,`+mongoSealRecord+`
		FROM mantis.cutover_target_stage WHERE id=1`).
		Scan(&out.Tenant, &source.CutoverID, &source.Epoch, &out.SourceSHA256, &copied, &deferred, &out.TargetID,
			&targetID, &sourceSealed, &activatedAt, &actor, &returnedID, &returnID, &returnEpoch, &returnPhase, &returnChangedAt, &returnActor, &returnSeal, &scyllaRoot, &scyllaRevision, &scyllaVersion, &scyllaSeal,
			&mongoID, &mongoDigest, &mongoVersion, &mongoSeal)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.CutoverStage{Phase: "unstaged"}, nil
	}
	if err != nil {
		return out, err
	}
	out.Phase = "staged"
	if mongoID != nil || mongoDigest != nil || mongoVersion != nil {
		if mongoID == nil || mongoDigest == nil || mongoVersion == nil || scyllaRoot != nil || scyllaRevision != nil || scyllaVersion != nil ||
			len(scyllaSeal) != 0 || (returnEpoch != nil && version < mongoReturnFreezeVersion) || !identifier.MatchString(out.TargetID) {
			return out, errors.New("PostgreSQL target has incomplete or conflicting MongoDB source coordinates")
		}
		origin := storage.MongoCutoverSource{SourceID: *mongoID, TenantSHA256: *mongoDigest, CatalogVersion: *mongoVersion, Epoch: source.Epoch}
		if !validMongoStageCoordinates(out.Tenant, source.CutoverID, out.SourceSHA256, origin) {
			return out, errors.New("PostgreSQL target has invalid MongoDB source coordinates")
		}
		out.MongoSource, out.SourceOperation = &origin, source.CutoverID
	} else if scyllaRoot == nil && scyllaRevision == nil && scyllaVersion == nil {
		out.Source = &source
	} else {
		if scyllaRoot == nil || scyllaRevision == nil || scyllaVersion == nil || !identifier.MatchString(source.CutoverID) {
			return out, errors.New("PostgreSQL target has incomplete ScyllaDB source coordinates")
		}
		target := storage.ScyllaCutoverTarget{Tenant: out.Tenant, TargetID: out.TargetID, Root: *scyllaRoot,
			Revision: *scyllaRevision, StorageEpoch: source.Epoch, ArchiveSHA256: out.SourceSHA256, CatalogVersion: *scyllaVersion}
		if !validScyllaArchiveCoordinates(target) || !identifier.MatchString(target.TargetID) {
			return out, errors.New("PostgreSQL target has invalid ScyllaDB source coordinates")
		}
		out.ScyllaSource, out.SourceOperation = &target, source.CutoverID
	}
	if activatedAt != nil {
		if targetID == nil || sourceSealed == nil || actor == nil {
			return out, errors.New("PostgreSQL cutover activation has an incomplete receipt")
		}
		out.Phase = "active"
		out.Activation = &storage.CutoverActivation{TargetID: *targetID, SourceSealedAt: sourceSealed.UTC(),
			ActivatedAt: activatedAt.UTC(), Actor: *actor}
	}
	if len(scyllaSeal) != 0 || (out.ScyllaSource != nil && out.Activation != nil) {
		seal, err := readScyllaActivationSeal(out, scyllaSeal)
		if err != nil {
			return out, err
		}
		out.ScyllaSeal = &seal
	}
	if len(mongoSeal) != 0 || (out.MongoSource != nil && out.Activation != nil) {
		seal, err := readMongoActivationSeal(out, mongoSeal)
		if err != nil {
			return out, err
		}
		out.MongoSeal = &seal
		if returnEpoch != nil && (*returnEpoch <= seal.SealedEpoch || (len(returnSeal) != 0 && version < mongoReturnSealVersion)) {
			return out, errors.New("PostgreSQL MongoDB return has a stale epoch or conflicting target seal")
		}
		if out.TargetID != out.Activation.TargetID {
			out.Phase = "copy-frozen"
		}
	}
	if returnEpoch != nil {
		if returnedID == nil || returnID == nil || returnPhase == nil || returnChangedAt == nil || returnActor == nil {
			return out, errors.New("PostgreSQL return cutover has an incomplete receipt")
		}
		out.PostgresReturn = &storage.CutoverReturn{TargetID: *returnedID, Tenant: out.Tenant, CutoverID: *returnID,
			Epoch: *returnEpoch, Phase: *returnPhase, ChangedAt: returnChangedAt.UTC(), Actor: *returnActor}
		if *returnPhase == "frozen" && out.Phase != "copy-frozen" {
			out.Phase = "return-frozen"
		}
	}
	if len(returnSeal) != 0 {
		if out.PostgresReturn == nil || out.PostgresReturn.Phase != "frozen" ||
			json.Unmarshal(returnSeal, &out.ReturnSeal) != nil || out.ReturnSeal == nil ||
			out.ReturnSeal.SealedAt.IsZero() || out.ReturnSeal.SealedAt.Before(out.PostgresReturn.ChangedAt) {
			return out, errors.New("PostgreSQL return seal has an invalid receipt")
		}
		if out.Phase == "return-frozen" {
			out.Phase = "return-sealed"
		}
	}
	return out, errors.Join(json.Unmarshal(copied, &out.Copied), json.Unmarshal(deferred, &out.Deferred))
}

func (s *Schema) CutoverTarget(ctx context.Context) (storage.CutoverStage, error) {
	var out storage.CutoverStage
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return err
		}
		if status.Version < cutoverTargetVersion {
			out = storage.CutoverStage{Phase: "unstaged"}
			return nil
		}
		out, err = readCutoverTarget(ctx, tx, status.Version)
		return err
	})
	return out, cutoverDatabaseError(err)
}

// SealableCutover revalidates a complete, fenced target before the source is bound.
func (s *Schema) SealableCutover(ctx context.Context, tenant string) (storage.CutoverStage, error) {
	var out storage.CutoverStage
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return err
		}
		if status.Version < cutoverIdentityVersion || status.Version != status.TargetVersion {
			return errors.New("apply the current PostgreSQL migrations before sealing the SQLite source")
		}
		out, err = readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		if out.Phase != "staged" || out.Source == nil || tenant == "" || out.Tenant != tenant || len(out.Deferred) != 0 {
			return errors.New("the PostgreSQL target must be fully staged for the configured tenant")
		}
		return s.verifySealableCutoverContent(ctx, tx, status.Version, out)
	})
	return out, cutoverDatabaseError(err)
}

func (s *Schema) verifySealableCutoverContent(ctx context.Context, tx pgx.Tx, version int, stage storage.CutoverStage) error {
	keys, err := s.verifyCutoverContentKeys(ctx, tx, stage.Tenant)
	if err != nil || stage.Copied["repository_graph_snapshots"] == 0 {
		return err
	}
	if err := lockGraphUse(ctx, tx); err != nil {
		return err
	}
	return s.verifyCutoverGraphObjects(ctx, tx, version, keys)
}

func (s *Schema) recoverRuntimeCutoverStage(ctx context.Context, operation string, attempted storage.CutoverStage, commitErr error) (storage.CutoverStage, error) {
	return recoverTaskCommandReceipt(ctx, s.pool, operation, attempted, commitErr, func(tx pgx.Tx) (storage.CutoverStage, error) {
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return storage.CutoverStage{}, err
		}
		if status.Version != status.TargetVersion || attempted.TargetID == "" {
			return storage.CutoverStage{}, errUnknownTaskCommit
		}
		current, err := readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return storage.CutoverStage{}, err
		}
		// Both receipts came from readCutoverTarget. Require the exact snapshot
		// because another writer can augment or activate the same destination ID.
		if current.Phase != "staged" || !reflect.DeepEqual(current, attempted) {
			return storage.CutoverStage{}, errUnknownTaskCommit
		}
		return current, s.verifySealableCutoverContent(ctx, tx, status.Version, current)
	})
}

func (s *Schema) StageCutover(ctx context.Context, tenant, digest string, source storage.SnapshotCutover,
	image storage.CutoverImage) (storage.CutoverStage, error) {
	return s.stageCutoverOn(ctx, s.pool, tenant, digest, source, image)
}

func (s *Schema) stageCutoverOn(ctx context.Context, writer transactionStarter, tenant, digest string, source storage.SnapshotCutover,
	image storage.CutoverImage) (storage.CutoverStage, error) {
	if !identifier.MatchString(tenant) || !identifier.MatchString(source.CutoverID) || source.Epoch < 2 || len(digest) != 64 {
		return storage.CutoverStage{}, errors.New("a valid tenant and frozen SQLite backup are required")
	}
	var out storage.CutoverStage
	objects := make(map[cutoverGraphCoordinate]runtimeGraphObject)
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		// A transaction retry is entered only after a known rollback. Cleanup
		// before another writer's committed stage can be returned as a replay.
		if len(objects) > 0 {
			if err := s.discardCutoverGraphObjects(ctx, objects); err != nil {
				return err
			}
			clear(objects)
		}
		// Serialize staging with concurrent bootstrap by locking the first
		// relation a new Hub writes before checking if the database is empty.
		if _, err := tx.Exec(ctx, `LOCK TABLE mantis.tenants IN SHARE ROW EXCLUSIVE MODE`); err != nil {
			return err
		}
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return err
		}
		prior, err := readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return err
		}
		if prior.ScyllaSource != nil || prior.MongoSource != nil {
			return errors.New("the PostgreSQL target already holds a non-SQLite stage")
		}
		if prior.Activation != nil {
			return errors.New("the PostgreSQL target already accepted writes for this cutover")
		}
		augment := prior.Source != nil
		if augment && (prior.Tenant != tenant || prior.SourceSHA256 != digest || *prior.Source != source) {
			return errors.New("the target already holds a different staged cutover")
		}
		out = prior
		if !augment {
			if err := insertCutoverTenant(ctx, tx, tenant); err != nil {
				return err
			}
			out = storage.CutoverStage{Phase: "staged", Tenant: tenant, Source: &source, SourceSHA256: digest,
				Copied: make(map[string]int64, len(image.Tables))}
		}
		changed, err := copyCutoverProjections(ctx, tx, tenant, image.Tables, out.Copied, augment)
		if err != nil {
			return err
		}
		documentsChanged, err := s.stageCutoverDocuments(ctx, tx, tenant, image.OpenDocuments, out.Copied, augment)
		if err != nil {
			return err
		}
		graphsChanged, err := s.stageCutoverGraphs(ctx, tx, tenant, image.OpenGraphs, out.Copied, augment, objects)
		if err != nil {
			return err
		}
		linksChanged, err := copyCutoverProjections(ctx, tx, tenant, image.GraphLinks, out.Copied, augment)
		if err != nil {
			return err
		}
		plansChanged, err := s.stageCutoverPlans(ctx, tx, tenant, image.PlanTables, out.Copied, augment)
		if err != nil {
			return err
		}
		memoryChanged, err := s.stageCutoverMemory(ctx, tx, tenant, image.MemoryTables, out.Copied, augment)
		if err != nil {
			return err
		}
		keys, err := s.verifyCutoverContentKeys(ctx, tx, tenant)
		if err != nil {
			return err
		}
		if out.Copied["repository_graph_snapshots"] > 0 {
			if err := s.verifyCutoverGraphObjects(ctx, tx, status.Version, keys); err != nil {
				return err
			}
		}
		if augment && !changed && !documentsChanged && !graphsChanged && !linksChanged && !plansChanged && !memoryChanged && maps.Equal(prior.Deferred, image.Deferred) {
			return nil
		}
		out.Deferred = image.Deferred
		if err := tx.QueryRow(ctx, `INSERT INTO mantis.cutover_target_stage(id,tenant_id,source_cutover_id,source_epoch,source_sha256,copied,deferred,target_database_oid)
			VALUES(1,$1,$2,$3,$4,$5,$6,(SELECT oid FROM pg_catalog.pg_database WHERE datname=current_database())) ON CONFLICT(id) DO UPDATE SET copied=excluded.copied,deferred=excluded.deferred RETURNING target_id::text`,
			tenant, source.CutoverID, source.Epoch, digest, out.Copied, out.Deferred).Scan(&out.TargetID); err != nil {
			return err
		}
		if !augment {
			if err := installCutoverTargetFences(ctx, tx); err != nil {
				return err
			}
		}
		return checkCutoverTarget(ctx, tx)
	})
	if err != nil && len(objects) > 0 && !errors.Is(err, errUnknownTaskCommit) {
		err = errors.Join(err, s.discardCutoverGraphObjects(ctx, objects))
	}
	out, err = recoverTaskCommandReceipt(ctx, s.pool, source.CutoverID, out, err, func(tx pgx.Tx) (storage.CutoverStage, error) {
		status, err := s.inspect(ctx, tx)
		if err != nil {
			return storage.CutoverStage{}, err
		}
		current, err := readCutoverTarget(ctx, tx, status.Version)
		if err != nil {
			return current, err
		}
		// The snapshot checksum, exact stage and copy summary bind the attempt.
		// A later activation or augmentation may have changed the receipt.
		if current.Phase != "staged" || out.TargetID == "" || current.TargetID != out.TargetID ||
			current.Source == nil || *current.Source != source || current.Tenant != tenant || current.SourceSHA256 != digest ||
			!maps.Equal(current.Copied, out.Copied) || !maps.Equal(current.Deferred, out.Deferred) {
			return current, errUnknownTaskCommit
		}
		return current, s.verifySealableCutoverContent(ctx, tx, status.Version, current)
	})
	return out, cutoverDatabaseError(err)
}

func insertCutoverTenant(ctx context.Context, tx pgx.Tx, tenant string) error {
	inserted, err := tx.Exec(ctx, `INSERT INTO mantis.tenants(id) SELECT $1 WHERE NOT EXISTS(SELECT 1 FROM mantis.tenants)`, tenant)
	if err == nil && inserted.RowsAffected() != 1 {
		err = errors.New("the PostgreSQL target already holds a live tenant")
	}
	return err
}

func copyCutoverTable(ctx context.Context, tx pgx.Tx, table storage.CutoverTable) (int64, error) {
	return copyCutoverRows(ctx, tx, pgx.Identifier{"mantis", table.Relation}, table)
}

func copyCutoverRows(ctx context.Context, tx pgx.Tx, relation pgx.Identifier, table storage.CutoverTable) (int64, error) {
	rows, err := table.Open(ctx)
	if err != nil {
		return 0, err
	}
	count, err := tx.CopyFrom(ctx, relation, table.Columns, rows)
	return count, errors.Join(err, rows.Close())
}

func cutoverDatabaseError(err error) error {
	var database *pgconn.PgError
	if errors.As(err, &database) {
		// PostgreSQL COPY diagnostics can include source data and credential
		// digests. Keep the SQLSTATE without emitting any of that content.
		if identifier.MatchString(database.ColumnName) {
			return fmt.Errorf("PostgreSQL cutover operation failed (SQLSTATE %s, field %s)", database.Code, database.ColumnName)
		}
		return fmt.Errorf("PostgreSQL cutover operation failed (SQLSTATE %s)", database.Code)
	}
	return err
}

const cutoverRelations = ` FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
	WHERE n.nspname='mantis' AND c.relkind IN ('r','p') AND c.relname NOT IN ('schema_migrations','cutover_target_stage')`

const stagedTargetFrozenMessage = "PostgreSQL target is staged for cutover"

func cutoverRelationNames(ctx context.Context, tx pgx.Tx) ([]string, error) {
	rows, err := tx.Query(ctx, `SELECT c.relname`+cutoverRelations+` ORDER BY c.relname`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

func installCutoverTargetFences(ctx context.Context, tx pgx.Tx) error {
	names, err := cutoverRelationNames(ctx, tx)
	if err != nil {
		return err
	}
	for _, name := range names {
		_, err := tx.Exec(ctx, `CREATE TRIGGER mantis_staged_write_fence BEFORE INSERT OR UPDATE OR DELETE OR TRUNCATE
			ON `+pgx.Identifier{"mantis", name}.Sanitize()+` FOR EACH STATEMENT EXECUTE FUNCTION mantis.block_staged_cutover_write()`)
		if err != nil {
			return err
		}
	}
	return nil
}
