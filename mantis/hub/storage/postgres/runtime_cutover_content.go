// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type cutoverTargetKeys map[string]map[string]bool

func (s *Schema) verifyCutoverContentKeys(ctx context.Context, tx pgx.Tx, tenant string) (cutoverTargetKeys, error) {
	rows, err := tx.Query(ctx, `SELECT project_id,key_id,encode(verification_tag,'hex')
		FROM mantis.plan_content_keys WHERE tenant_id=$1`, tenant)
	if err != nil {
		return nil, err
	}
	ledger := make(cutoverTargetKeys)
	var tags []storage.SnapshotContentKey
	for rows.Next() {
		var project string
		tag := storage.SnapshotContentKey{Tenant: tenant}
		if err := rows.Scan(&project, &tag.ID, &tag.Tag); err != nil {
			rows.Close()
			return nil, err
		}
		if ledger[project] == nil {
			ledger[project] = make(map[string]bool)
		}
		ledger[project][tag.ID] = true
		tags = append(tags, tag)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := s.CheckSnapshotKeys(tags); err != nil {
		return nil, err
	}
	if err := ledger.verifyBodies(ctx, tx, tenant); err != nil {
		return nil, err
	}
	return ledger, s.verifyCutoverSearchKeyTags(ctx, tx, tenant, ledger)
}

func (keys cutoverTargetKeys) verifyBodies(ctx context.Context, tx pgx.Tx, tenant string) error {
	rows, err := tx.Query(ctx, `SELECT project_id,substring(content FROM 1 FOR $2) FROM mantis.plan_documents WHERE tenant_id=$1
		UNION ALL SELECT project_id,substring(payload FROM 1 FOR $2) FROM mantis.plan_previews WHERE tenant_id=$1
		UNION ALL SELECT project_id,substring(view FROM 1 FOR $2) FROM mantis.plan_previews WHERE tenant_id=$1
		UNION ALL SELECT project_id,substring(result FROM 1 FOR $2) FROM mantis.plan_previews WHERE tenant_id=$1 AND result IS NOT NULL
		UNION ALL SELECT project_id,substring(manifest FROM 1 FOR $2) FROM mantis.plan_stages WHERE tenant_id=$1
		UNION ALL SELECT project_id,substring(content FROM 1 FOR $2) FROM mantis.plan_stage_files WHERE tenant_id=$1
		UNION ALL SELECT project_id,substring(message_ciphertext FROM 1 FOR $2) FROM mantis.plan_import_conflicts WHERE tenant_id=$1 AND message_ciphertext IS NOT NULL
		UNION ALL SELECT project_id,substring(body FROM 1 FOR $2) FROM mantis.memory_entries WHERE tenant_id=$1
		UNION ALL SELECT project_id,substring(incoming_body FROM 1 FOR $2) FROM mantis.memory_file_conflicts WHERE tenant_id=$1`,
		tenant, storage.ContentEnvelopeHeaderLimit)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var project string
		var header []byte
		if err := rows.Scan(&project, &header); err != nil {
			return err
		}
		if err := keys.verifyHeader(project, header); err != nil {
			return err
		}
	}
	return rows.Err()
}

func (keys cutoverTargetKeys) verifyHeader(project string, header []byte) error {
	id, err := storage.ContentEnvelopeKeyID(header)
	if err != nil || !keys[project][id] {
		return errors.New("the staged content key ledger does not cover a PostgreSQL project envelope")
	}
	return nil
}

func (s *Schema) verifyCutoverSearchKeyTags(ctx context.Context, tx pgx.Tx, tenant string, keys cutoverTargetKeys) error {
	rows, err := tx.Query(ctx, `SELECT DISTINCT project_id,key_id,key_tag FROM mantis.memory_search_projection WHERE tenant_id=$1`, tenant)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var project, id string
		var tag []byte
		if err := rows.Scan(&project, &id, &tag); err != nil {
			return err
		}
		if !keys[project][id] {
			return errors.New("the staged content key ledger does not cover a PostgreSQL memory search key")
		}
		ring, err := s.contentKeys()
		if err != nil {
			return err
		}
		secret, err := ring.MemorySearchKeyForID(id, "mantis-postgres-plan/v1:"+tenant, project)
		if err != nil {
			return err
		}
		expected := sha256.Sum256(secret)
		clear(secret)
		if !hmac.Equal(expected[:], tag) {
			return errors.New("the staged memory search key tag does not match the PostgreSQL project")
		}
	}
	return rows.Err()
}
