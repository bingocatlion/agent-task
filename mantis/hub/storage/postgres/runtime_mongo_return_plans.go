// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const (
	returnPlanPreviewQuery = `SELECT project_id,change_key,id,expected_version,fingerprint,payload,view,created_at,
		COALESCE(repository_id,''),COALESCE(source_commit,''),published_version,result
		FROM mantis.plan_previews WHERE tenant_id=$1 ORDER BY project_id,change_key,id`
	returnPlanStageQuery = `SELECT project_id,change_key,id,expected_version,manifest,preview_id
		FROM mantis.plan_stages WHERE tenant_id=$1 ORDER BY project_id,change_key,id`
	returnPlanConflictQuery = `SELECT project_id,change_key,id,phase,source_id,code,message,message_ciphertext,last_seen,reviewed_at,reviewed_by
		FROM mantis.plan_import_conflicts WHERE tenant_id=$1 ORDER BY project_id,change_key,id`
)

// WithVerifiedMongoReturnPlans authenticates the frozen source throughout each protected plan stream.
func (s *Schema) WithVerifiedMongoReturnPlans(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnPlans) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		keys, err := s.loadReturnContentKeys(ctx, tx, tenant)
		if err != nil {
			return err
		}
		return consume(ctx, storage.MongoReturnPlans{Source: source,
			Previews: mongoReturnPlanRows(tx, tenant, keys, returnPlanPreviewQuery, readMongoReturnPlanPreview),
			Stages:   mongoReturnPlanRows(tx, tenant, keys, returnPlanStageQuery, readMongoReturnPlanStage),
			Files: mongoReturnPlanRows(tx, tenant, keys, `SELECT project_id,change_key,stage_id,path,content
				FROM mantis.plan_stage_files WHERE tenant_id=$1 ORDER BY project_id,change_key,stage_id,path`, readMongoReturnPlanFile),
			Conflicts: mongoReturnPlanRows(tx, tenant, keys, returnPlanConflictQuery, readMongoReturnPlanConflict),
		})
	})
}

func mongoReturnPlanRows[T any](tx pgx.Tx, tenant string, keys returnContentKeys, query string,
	read func(returnContentKeys, pgx.Rows) (T, error)) func(context.Context, func(T) error) error {
	return func(ctx context.Context, visit func(T) error) error {
		rows, err := tx.Query(ctx, query, tenant)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			value, err := read(keys, rows)
			if err != nil {
				return err
			}
			if err := visit(value); err != nil {
				return err
			}
		}
		return rows.Err()
	}
}

func readMongoReturnPlanPreview(keys returnContentKeys, row pgx.Rows) (storage.MongoReturnPlanPreview, error) {
	var out storage.MongoReturnPlanPreview
	var published *int64
	var payload, view, result []byte
	if err := row.Scan(&out.Project, &out.Change, &out.ID, &out.Expected, &out.Digest, &payload, &view, &out.Created,
		&out.Repository, &out.Commit, &published, &result); err != nil {
		return out, err
	}
	var err error
	out.Payload, err = keys.open(out.Project, payload, "preview-source", out.Change, out.ID)
	if err != nil {
		return out, err
	}
	out.View, err = keys.open(out.Project, view, "preview-view", out.Change, out.ID)
	if err == nil && published != nil {
		out.Published = *published
		out.Result, err = keys.open(out.Project, result, "preview-result", out.Change, out.ID)
	} else if err == nil && result != nil {
		err = claimFault("SOURCE_MISMATCH", "An unpublished PostgreSQL preview cannot have a publication result.")
	}
	if err != nil {
		clear(out.Payload)
		clear(out.View)
		clear(out.Result)
	}
	return out, err
}

func readMongoReturnPlanStage(keys returnContentKeys, row pgx.Rows) (storage.MongoReturnPlanStage, error) {
	var out storage.MongoReturnPlanStage
	var ciphertext []byte
	var preview *string
	if err := row.Scan(&out.Project, &out.Change, &out.ID, &out.Expected, &ciphertext, &preview); err != nil {
		return out, err
	}
	if preview != nil {
		out.Preview = *preview
	}
	var err error
	out.Manifest, err = keys.open(out.Project, ciphertext, "manifest", out.Change, out.ID)
	return out, err
}

func readMongoReturnPlanFile(keys returnContentKeys, row pgx.Rows) (storage.MongoReturnPlanFile, error) {
	var out storage.MongoReturnPlanFile
	var ciphertext []byte
	if err := row.Scan(&out.Project, &out.Change, &out.ID, &out.Path, &ciphertext); err != nil {
		return out, err
	}
	var err error
	out.Body, err = keys.open(out.Project, ciphertext, "file", out.Change, out.ID, out.Path)
	return out, err
}

func readMongoReturnPlanConflict(keys returnContentKeys, row pgx.Rows) (storage.MongoReturnPlanConflict, error) {
	var out storage.MongoReturnPlanConflict
	var legacy string
	var ciphertext []byte
	if err := row.Scan(&out.Project, &out.Change, &out.ID, &out.Phase, &out.Source, &out.Code, &legacy,
		&ciphertext, &out.LastSeen, &out.ReviewedAt, &out.ReviewedBy); err != nil {
		return out, err
	}
	if ciphertext == nil {
		out.Message = []byte(legacy)
		return out, nil
	}
	if legacy != "" {
		return out, claimFault("SOURCE_MISMATCH", "A PostgreSQL OpenSpec conflict has conflicting message representations.")
	}
	var err error
	out.Message, err = keys.open(out.Project, ciphertext, storage.PlanConflictMessageDomain, out.Change, out.ID, out.Phase, out.Source, out.Code)
	return out, err
}
