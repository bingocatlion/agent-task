// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnCatalog verifies PostgreSQL's key ledger and reads its current searchable revisions.
func (s *Schema) WithVerifiedMongoReturnCatalog(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnCatalog) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		catalog := storage.MongoReturnCatalog{Source: source}
		tenant := source.PostgresReturn.Tenant
		if err := tx.QueryRow(ctx, `SELECT authorization_version FROM mantis.tenants WHERE id=$1`, tenant).Scan(&catalog.AuthorizationVersion); err != nil {
			return err
		}
		projects, err := readMongoReturnContentProjects(ctx, tx, tenant)
		if err != nil {
			return err
		}
		catalog.ContentProjects = projects
		catalog.Search, err = s.readMongoReturnSearchHeads(ctx, tx, source)
		if err != nil {
			return err
		}
		return consume(ctx, catalog)
	})
}

func readMongoReturnContentProjects(ctx context.Context, tx pgx.Tx, tenant string) ([]storage.MongoReturnContentProject, error) {
	// A historical key can outlive its last protected record. A legacy plaintext
	// OpenSpec conflict acquires a key when it is staged in the MongoDB target.
	return collectMongoReturnRows(ctx, tx, tenant, `WITH ledger AS (
		SELECT project_id,count(*) AS keys FROM mantis.plan_content_keys WHERE tenant_id=$1 GROUP BY project_id
	), protected AS (
		SELECT project_id FROM mantis.plan_documents WHERE tenant_id=$1
		UNION SELECT project_id FROM mantis.plan_previews WHERE tenant_id=$1
		UNION SELECT project_id FROM mantis.plan_stages WHERE tenant_id=$1
		UNION SELECT project_id FROM mantis.plan_stage_files WHERE tenant_id=$1
		UNION SELECT project_id FROM mantis.plan_import_conflicts WHERE tenant_id=$1
		UNION SELECT project_id FROM mantis.memory_entries WHERE tenant_id=$1
		UNION SELECT project_id FROM mantis.memory_file_conflicts WHERE tenant_id=$1
	), graphs AS (
		SELECT DISTINCT project_id FROM mantis.repository_graph_snapshots WHERE tenant_id=$1
	)
	SELECT project_id,COALESCE(keys,0),protected.project_id IS NOT NULL,graphs.project_id IS NOT NULL
	FROM ledger FULL JOIN protected USING(project_id) FULL JOIN graphs USING(project_id)
	ORDER BY project_id COLLATE "C"`, pgx.RowToStructByPos[storage.MongoReturnContentProject])
}

func (s *Schema) readMongoReturnSearchHeads(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) ([]storage.MongoReturnSearchHead, error) {
	tenant := source.PostgresReturn.Tenant
	const query = `WITH heads AS (
		SELECT DISTINCT ON (m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key)
			m.tenant_id,m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key,m.version,m.body,m.body_size
		FROM mantis.memory_entries m` + memoryTombstoneJoin + `
		WHERE m.tenant_id=$1 AND m.scope IN ('project','task') AND ` + memoryVisible + `
		ORDER BY m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key,m.version DESC
	)
	SELECT h.project_id,h.scope,h.task_id,h.owner_id,h.memory_key,h.version,h.body,h.body_size,
		COALESCE(q.version,0),COALESCE(p.version,0)
	FROM heads h LEFT JOIN mantis.memory_search_outbox q USING(tenant_id,project_id,scope,task_id,owner_id,memory_key)
	LEFT JOIN mantis.memory_search_projection p USING(tenant_id,project_id,scope,task_id,owner_id,memory_key)
	ORDER BY h.project_id COLLATE "C",h.scope COLLATE "C",h.task_id COLLATE "C",h.memory_key COLLATE "C"`
	if source.Rows["memory_entries"] == 0 {
		return nil, nil
	}
	ring, err := s.contentKeys()
	if err != nil {
		return nil, err
	}
	return collectMongoReturnRows(ctx, tx, tenant, query, func(row pgx.CollectableRow) (storage.MongoReturnSearchHead, error) {
		var out storage.MongoReturnSearchHead
		var memory runtimeMemoryRow
		err := row.Scan(&memory.Project, &memory.Scope, &memory.TaskID, &memory.Owner, &memory.Key, &memory.Version,
			&memory.ciphertext, &memory.size, &out.OutboxVersion, &out.ProjectionVersion)
		if err != nil {
			return out, err
		}
		body, err := openMongoTargetMemory(memory, runtimePlanKeys{keyring: ring, project: memory.Project, scope: runtimePlanKeyNamespace + tenant})
		defer clear(body)
		if err != nil {
			return out, err
		}
		if len(body) != memory.size {
			return out, errors.New("a PostgreSQL search head has an invalid protected body size")
		}
		hash := sha256.Sum256(body)
		out.MemoryRef, out.BodySHA256 = memory.MemoryRef, hex.EncodeToString(hash[:])
		return out, nil
	})
}
