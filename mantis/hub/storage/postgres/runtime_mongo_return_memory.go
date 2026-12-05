// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnMemory holds the frozen source snapshot for the whole protected memory stage.
func (s *Schema) WithVerifiedMongoReturnMemory(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnMemory) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		tombstones, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,scope,task_id,owner_id,memory_key,through_version,deleted_by,deleted_at
			FROM mantis.memory_tombstones WHERE tenant_id=$1`, func(row pgx.CollectableRow) (storage.MongoReturnMemoryTombstone, error) {
			var deletion storage.MongoReturnMemoryTombstone
			err := row.Scan(&deletion.Project, &deletion.Scope, &deletion.TaskID, &deletion.Owner, &deletion.Key,
				&deletion.ThroughVersion, &deletion.DeletedBy, &deletion.DeletedAt)
			deletion.DeletedAt = deletion.DeletedAt.UTC()
			return deletion, err
		})
		if err != nil {
			return err
		}
		receipts, err := readMongoReturnReceipts(ctx, tx, tenant, `kind IN ('memory-delete','`+storage.MemoryWriteKind+`','`+storage.MemorySearchRebuildKind+`')`)
		if err != nil {
			return err
		}
		open := func(ctx context.Context) (storage.MongoReturnMemoryStream, error) {
			rows, err := tx.Query(ctx, `SELECT project_id,scope,task_id,owner_id,memory_key,version,body,body_size,author,created_at,
				version=max(version) OVER (PARTITION BY project_id,scope,task_id,owner_id,memory_key)
				FROM mantis.memory_entries WHERE tenant_id=$1
				ORDER BY project_id COLLATE "C",scope COLLATE "C",task_id COLLATE "C",owner_id COLLATE "C",memory_key COLLATE "C",version`, tenant)
			if err != nil {
				return nil, err
			}
			return &mongoReturnMemoryStream{Rows: rows, schema: s, tenant: tenant}, nil
		}
		return consume(ctx, storage.MongoReturnMemory{Source: source, Open: open, Tombstones: tombstones, Receipts: receipts})
	})
}

type mongoReturnMemoryStream struct {
	pgx.Rows
	schema *Schema
	tenant string
}

func (r *mongoReturnMemoryStream) Memory() (storage.MongoReturnMemoryRevision, error) {
	var row runtimeMemoryRow
	var current bool
	err := r.Scan(&row.Project, &row.Scope, &row.TaskID, &row.Owner, &row.Key, &row.Version, &row.ciphertext, &row.size, &row.Author, &row.Created, &current)
	if err != nil {
		return storage.MongoReturnMemoryRevision{}, err
	}
	ring, err := r.schema.contentKeys()
	if err != nil {
		return storage.MongoReturnMemoryRevision{}, err
	}
	body, err := openMongoTargetMemory(row, runtimePlanKeys{keyring: ring, project: row.Project, scope: runtimePlanKeyNamespace + r.tenant})
	if err == nil && len(body) != row.size {
		err = errors.New("stored PostgreSQL memory body size differs from its metadata")
	}
	return storage.MongoReturnMemoryRevision{MemoryRef: row.MemoryRef, Author: row.Author, Created: row.Created.UTC(), Current: current, Body: body}, err
}

func (r *mongoReturnMemoryStream) Close() error {
	r.Rows.Close()
	return r.Err()
}
