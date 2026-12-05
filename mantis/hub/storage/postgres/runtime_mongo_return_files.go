// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnFiles holds the frozen snapshot while the target stages file metadata and candidates.
func (s *Schema) WithVerifiedMongoReturnFiles(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnFiles) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		pins, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,memory_key,version,pinned_by,pinned_at
			FROM mantis.memory_file_pins WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",memory_key COLLATE "C",version`,
			readMongoReturnPin)
		if err != nil {
			return err
		}
		receipts, err := readMongoReturnReceipts(ctx, tx, tenant, `kind IN ('memory-file-sync','memory-file-resolve','`+storage.MemoryFilePinKind+`','`+storage.MemoryFileRetentionKind+`','`+storage.KnowledgeRetentionKind+`')`)
		if err != nil {
			return err
		}
		open := func(ctx context.Context) (storage.MongoReturnFileStream, error) {
			rows, err := tx.Query(ctx, `SELECT project_id,id,machine,logical_path,base_version,COALESCE(bound_base_version,0),observed_version,
				incoming_body,incoming_digest,created_by,created_at,resolution,COALESCE(resolved_version,0),COALESCE(resolved_by,''),resolved_at
				FROM mantis.memory_file_conflicts WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",id COLLATE "C"`, tenant)
			if err != nil {
				return nil, err
			}
			return &mongoReturnFileStream{Rows: rows, schema: s, tenant: tenant}, nil
		}
		return consume(ctx, storage.MongoReturnFiles{Source: source, Open: open, Pins: pins, Receipts: receipts})
	})
}

func readMongoReturnPin(row pgx.CollectableRow) (storage.MongoReturnFilePin, error) {
	var pin storage.MongoReturnFilePin
	var actor *string
	var stamp *time.Time
	err := row.Scan(&pin.Project, &pin.Key, &pin.Version, &actor, &stamp)
	if actor != nil {
		pin.PinnedBy = *actor
	}
	if stamp != nil {
		pin.PinnedAt = stamp.UTC()
	}
	if err == nil && (actor == nil) != (stamp == nil) {
		err = claimFault("SOURCE_MISMATCH", "The PostgreSQL return pin has incomplete recorder metadata.")
	}
	return pin, err
}

type mongoReturnFileStream struct {
	pgx.Rows
	schema *Schema
	tenant string
}

func (r *mongoReturnFileStream) Conflict() (storage.MongoReturnFileConflict, error) {
	var row storage.MongoReturnFileConflict
	var sealed []byte
	err := r.Scan(&row.Project, &row.ID, &row.Machine, &row.LogicalPath, &row.BaseVersion, &row.BoundBaseVersion, &row.ObservedVersion,
		&sealed, &row.IncomingDigest, &row.CreatedBy, &row.CreatedAt, &row.Resolution, &row.ResolvedVersion, &row.ResolvedBy, &row.ResolvedAt)
	if err != nil {
		return row, err
	}
	keys, err := r.schema.contentKeys()
	if err != nil {
		return row, err
	}
	projectKeys := runtimePlanKeys{keyring: keys, project: row.Project, scope: runtimePlanKeyNamespace + r.tenant}
	row.Incoming, err = projectKeys.open(sealed, memoryCandidateBinding(row.MemoryFileRef, row.ID, row.BaseVersion, row.ObservedVersion, row.IncomingDigest)...)
	return row, err
}

func (r *mongoReturnFileStream) Close() error {
	r.Rows.Close()
	return r.Err()
}
