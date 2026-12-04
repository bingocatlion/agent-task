// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// Select current coordinates before applying the page boundary. Applying the
// boundary to revisions first would expose older versions on subsequent pages.
const runtimeMemoryCatalogHeads = `
heads AS (
	SELECT DISTINCT ON (scope,task_id,owner_id,memory_key)
		scope,task_id,owner_id,memory_key,version,floor(extract(epoch FROM created_at)*1000)::bigint AS created_ms
	FROM mantis.memory_entries
	WHERE tenant_id=$1 AND project_id=$2
		AND ($3='' OR scope=$3) AND ($4='' OR task_id=$4)
		AND ($5='' OR memory_key=$5)
		AND ($6='' OR left(memory_key,char_length($6))=$6)
		AND (scope<>'agent' OR $7 OR owner_id=$8)
		AND (scope<>'file' OR ($7 AND $16))
	ORDER BY scope,task_id,owner_id,memory_key,version DESC
), page AS (
	SELECT h.* FROM heads h LEFT JOIN mantis.memory_tombstones t
		ON t.tenant_id=$1 AND t.project_id=$2 AND (t.scope,t.task_id,t.owner_id,t.memory_key)=(h.scope,h.task_id,h.owner_id,h.memory_key)
`

const runtimeMemoryCatalogVisible = ` WHERE h.version>COALESCE(t.through_version,0)`
const runtimeMemoryCatalogOrder = `
		AND ($9::bigint IS NULL OR h.created_ms>$9)
		AND ($10::bigint IS NULL OR h.created_ms<$10 OR (h.created_ms=$10 AND
			(h.task_id COLLATE "C",h.scope COLLATE "C",h.owner_id COLLATE "C",h.memory_key COLLATE "C")>($11,$12,$13,$14)))
	ORDER BY h.created_ms DESC,h.task_id COLLATE "C",h.scope COLLATE "C",h.owner_id COLLATE "C",h.memory_key COLLATE "C"
	LIMIT NULLIF($15::int,0)
)
SELECT m.scope,m.task_id,m.owner_id,m.memory_key,m.version,m.author,m.created_at,m.body,m.body_size
FROM page p JOIN mantis.memory_entries m
	ON m.tenant_id=$1 AND m.project_id=$2 AND (m.scope,m.task_id,m.owner_id,m.memory_key,m.version)=(p.scope,p.task_id,p.owner_id,p.memory_key,p.version)
ORDER BY p.created_ms DESC,p.task_id COLLATE "C",p.scope COLLATE "C",p.owner_id COLLATE "C",p.memory_key COLLATE "C"`

const runtimeMemoryCatalogSQL = "WITH " + runtimeMemoryCatalogHeads + runtimeMemoryCatalogVisible + runtimeMemoryCatalogOrder

const indexedRuntimeMemoryCatalogSQL = `WITH matches AS MATERIALIZED (
	SELECT scope,task_id,owner_id,memory_key,version FROM mantis.memory_search_projection
	WHERE tenant_id=$1 AND project_id=$2 AND key_id=$18 AND key_tag=$19 AND complete AND terms @> $17::bytea[]
), ` + runtimeMemoryCatalogHeads + `
	LEFT JOIN mantis.memory_search_projection p ON p.tenant_id=$1 AND p.project_id=$2 AND p.key_id=$18 AND p.key_tag=$19
		AND (p.scope,p.task_id,p.owner_id,p.memory_key,p.version)=(h.scope,h.task_id,h.owner_id,h.memory_key,h.version)
` + runtimeMemoryCatalogVisible + `
	AND (p.complete IS DISTINCT FROM TRUE OR EXISTS (
		SELECT 1 FROM matches x WHERE (x.scope,x.task_id,x.owner_id,x.memory_key,x.version)=(h.scope,h.task_id,h.owner_id,h.memory_key,h.version)))
` + runtimeMemoryCatalogOrder

// WalkRuntimeMemoryCatalog visits the latest visible revisions in one snapshot.
// Each row is supplied to the visitor once in this transaction.
func (s *Schema) WalkRuntimeMemoryCatalog(ctx context.Context, key storage.ProjectKey, token string, filter storage.MemoryCatalogFilter, visit func(storage.RuntimeMemoryRecord) (bool, error)) error {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	indexed := canUseMemorySearch(filter)
	if indexed {
		if err := s.refreshMemorySearch(ctx, key, token); err != nil && ctx.Err() == nil {
			slog.WarnContext(ctx, "Memory search projection refresh failed", "project", key.Project)
			indexed = false
		}
	}
	return taskTransaction(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, expires, err := authorizedRuntimeReader(ctx, tx, key, token)
		if err != nil {
			return err
		}
		if err := checkMemoryCatalogProject(ctx, tx, key, expires); err != nil {
			return err
		}
		keys, err := s.runtimePlanKeys(ctx, tx, key, false)
		if err != nil {
			return err
		}
		var since, cursorTime *int64
		var anchor storage.MemoryCatalogAnchor
		if filter.UpdatedAfter != nil {
			ms := filter.UpdatedAfter.UnixMilli()
			since = &ms
		}
		if filter.After != nil {
			anchor = *filter.After
			cursorTime = &anchor.Time
		}
		query := runtimeMemoryCatalogSQL
		args := []any{key.Tenant, key.Project, filter.Scope, filter.TaskID,
			filter.Key, filter.KeyPrefix, actor.Owner, actor.ID, since, cursorTime, anchor.Task, anchor.Scope, anchor.Owner, anchor.Key, filter.Limit, filter.IncludeFiles}
		if indexed {
			secret, err := keys.keyring.MemorySearchKey(keys.scope, keys.project)
			if err != nil {
				return err
			}
			terms, _ := storage.MemorySearchTrigrams(secret, filter.SearchText)
			tag := sha256.Sum256(secret)
			query = indexedRuntimeMemoryCatalogSQL
			args = append(args, terms, keys.keyring.ActiveID(), tag[:])
		}
		rows, err := tx.Query(ctx, query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			row := runtimeMemoryRow{}
			row.Project = key.Project
			err := rows.Scan(&row.Scope, &row.TaskID, &row.Owner, &row.Key, &row.Version, &row.Author, &row.Created, &row.ciphertext, &row.size)
			if err != nil {
				return err
			}
			if err := row.open(keys); err != nil {
				return err
			}
			row.Created = row.Created.UTC()
			more, err := visit(row.RuntimeMemoryRecord)
			if err != nil || !more {
				return err
			}
		}
		return rows.Err()
	})
}

func checkMemoryCatalogProject(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, expires time.Time) error {
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT clock_timestamp() FROM mantis.projects WHERE tenant_id=$1 AND id=$2`, key.Tenant, key.Project).Scan(&now)
	if errors.Is(err, pgx.ErrNoRows) {
		return claimFault("NOT_FOUND", "Project not found.")
	}
	if err == nil && !expires.After(now) {
		return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return err
}
