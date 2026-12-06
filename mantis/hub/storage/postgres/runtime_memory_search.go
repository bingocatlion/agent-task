// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const memorySearchBatchSize = 64

func canUseMemorySearch(filter storage.MemoryCatalogFilter) bool {
	if filter.Scope != "" && filter.Scope != "project" && filter.Scope != "task" {
		return false
	}
	length := utf8.RuneCountInString(filter.SearchText)
	return length >= 3 && length <= 256
}

// refreshMemorySearch drains a bounded set of committed entries. The project
// lock lets peer Hub instances reuse one projection without waiting on writers.
func (s *Schema) refreshMemorySearch(ctx context.Context, key storage.ProjectKey, credential string) error {
	return taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		var pending bool
		err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM mantis.memory_search_outbox WHERE tenant_id=$1 AND project_id=$2)`,
			key.Tenant, key.Project).Scan(&pending)
		if err != nil || !pending {
			return err
		}
		_, expires, err := authorizedRuntimeReader(ctx, tx, key, credential)
		if err != nil {
			return err
		}
		var now time.Time
		err = tx.QueryRow(ctx, `WITH locked AS MATERIALIZED (
			SELECT id FROM mantis.projects WHERE tenant_id=$1 AND id=$2 FOR NO KEY UPDATE SKIP LOCKED
		) SELECT clock_timestamp() FROM locked`, key.Tenant, key.Project).Scan(&now)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if !expires.After(now) {
			return claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		keys, err := s.runtimePlanKeys(ctx, tx, key, false)
		if err != nil {
			return err
		}
		secret, err := keys.keyring.MemorySearchKey(keys.scope, keys.project)
		if err != nil {
			return err
		}
		_, err = projectMemorySearchBatch(ctx, tx, key, keys, secret)
		return err
	})
}

func projectMemorySearchBatch(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, keys runtimePlanKeys, secret []byte) (int, error) {
	rows, err := tx.Query(ctx, `SELECT q.scope,q.task_id,q.owner_id,q.memory_key,q.version,m.body_size,m.body
		FROM mantis.memory_search_outbox q JOIN mantis.memory_entries m USING (tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
		WHERE q.tenant_id=$1 AND q.project_id=$2 ORDER BY q.scope,q.task_id,q.owner_id,q.memory_key LIMIT $3`,
		key.Tenant, key.Project, memorySearchBatchSize)
	if err != nil {
		return 0, err
	}
	batch := &pgx.Batch{}
	tag := sha256.Sum256(secret)
	count := 0
	for rows.Next() {
		row := runtimeMemoryRow{}
		row.Project = key.Project
		err := rows.Scan(&row.Scope, &row.TaskID, &row.Owner, &row.Key, &row.Version, &row.size, &row.ciphertext)
		if err != nil {
			rows.Close()
			return 0, err
		}
		if err := row.open(keys); err != nil {
			rows.Close()
			return 0, err
		}
		tokens, complete := storage.MemorySearchTrigrams(secret, row.Body)
		batch.Queue(`INSERT INTO mantis.memory_search_projection(tenant_id,project_id,scope,task_id,owner_id,memory_key,version,key_id,key_tag,complete,terms)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
			ON CONFLICT(tenant_id,project_id,scope,task_id,owner_id,memory_key) DO UPDATE
			SET version=EXCLUDED.version,key_id=EXCLUDED.key_id,key_tag=EXCLUDED.key_tag,complete=EXCLUDED.complete,terms=EXCLUDED.terms`,
			key.Tenant, key.Project, row.Scope, row.TaskID, row.Owner, row.Key, row.Version, keys.keyring.ActiveID(), tag[:], complete, tokens)
		batch.Queue(`DELETE FROM mantis.memory_search_outbox
			WHERE tenant_id=$1 AND project_id=$2 AND scope=$3 AND task_id=$4 AND owner_id=$5 AND memory_key=$6 AND version=$7`,
			key.Tenant, key.Project, row.Scope, row.TaskID, row.Owner, row.Key, row.Version)
		count++
	}
	rows.Close()
	if err := rows.Err(); err != nil || count == 0 {
		return 0, err
	}
	return count, tx.SendBatch(ctx, batch).Close()
}

func (s *Schema) RebuildRuntimeMemorySearch(ctx context.Context, key storage.ProjectKey, credential string) (storage.MemorySearchIndexReport, error) {
	return s.RebuildRuntimeMemorySearchWithReceipt(ctx, key, credential, "")
}

func (s *Schema) RebuildRuntimeMemorySearchWithReceipt(ctx context.Context, key storage.ProjectKey, credential, request string) (storage.MemorySearchIndexReport, error) {
	return s.rebuildRuntimeMemorySearchOn(ctx, s.pool, key, credential, request)
}

func (s *Schema) rebuildRuntimeMemorySearchOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, credential, request string) (storage.MemorySearchIndexReport, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	in := storage.MemorySearchRebuild{Project: key.Project, RequestID: request}
	var out storage.MemorySearchIndexReport
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockReviewActor(ctx, tx, key, credential, true)
		if err != nil {
			return err
		}
		out, err = in.Record(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, func() (storage.MemorySearchIndexReport, error) {
			report, err := s.rebuildRuntimeMemorySearch(ctx, tx, key)
			if err == nil && request != "" {
				_, err = appendTaskEvent(ctx, tx, key, "", actor.id, storage.MemorySearchRebuiltEvent, "", now)
			}
			return report, err
		})
		return err
	})
	if err != nil {
		out = storage.MemorySearchIndexReport{}
	}
	return recoverProjectOwnerCommand(ctx, s, key, credential, request, out, err, func(tx pgx.Tx) (storage.MemorySearchIndexReport, error) {
		return in.Record(ctx, commandReceipts{tx, key.Tenant}, func() (storage.MemorySearchIndexReport, error) {
			return storage.MemorySearchIndexReport{}, errUnknownTaskCommit
		})
	})
}

func (s *Schema) rebuildRuntimeMemorySearch(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) (storage.MemorySearchIndexReport, error) {
	out := storage.MemorySearchIndexReport{Project: key.Project}
	keys, err := s.runtimePlanKeys(ctx, tx, key, false)
	if err != nil {
		return out, err
	}
	secret, err := keys.keyring.MemorySearchKey(keys.scope, keys.project)
	if err != nil {
		return out, err
	}
	defer clear(secret)
	if err := resetMemorySearchQueue(ctx, tx, key); err != nil {
		return out, err
	}
	for {
		count, err := projectMemorySearchBatch(ctx, tx, key, keys, secret)
		if err != nil {
			return out, err
		}
		if count < memorySearchBatchSize {
			break
		}
	}
	err = tx.QueryRow(ctx, `SELECT event_cursor,
		(SELECT count(*) FROM mantis.memory_search_projection WHERE tenant_id=$1 AND project_id=$2 AND complete)
		FROM mantis.projects WHERE tenant_id=$1 AND id=$2`, key.Tenant, key.Project).Scan(&out.Generation, &out.Indexed)
	return out, err
}

func resetMemorySearchQueue(ctx context.Context, tx pgx.Tx, key storage.ProjectKey) error {
	if _, err := tx.Exec(ctx, `DELETE FROM mantis.memory_search_projection WHERE tenant_id=$1 AND project_id=$2`, key.Tenant, key.Project); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM mantis.memory_search_outbox WHERE tenant_id=$1 AND project_id=$2`, key.Tenant, key.Project); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO mantis.memory_search_outbox(tenant_id,project_id,scope,task_id,owner_id,memory_key,version)
		SELECT DISTINCT ON (m.scope,m.task_id,m.owner_id,m.memory_key)
			m.tenant_id,m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key,m.version
		FROM mantis.memory_entries m`+memoryTombstoneJoin+`
		WHERE m.tenant_id=$1 AND m.project_id=$2 AND m.scope IN ('project','task') AND `+memoryVisible+`
		ORDER BY m.scope,m.task_id,m.owner_id,m.memory_key,m.version DESC`, key.Tenant, key.Project)
	return err
}
