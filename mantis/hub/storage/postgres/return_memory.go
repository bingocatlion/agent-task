// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const returnMemoryReceiptPredicate = `kind IN ('memory-delete','memory-file-sync','memory-file-resolve','` + storage.MemoryFilePinKind + `','` + storage.MemoryFileRetentionKind + `','` + storage.KnowledgeRetentionKind + `','` + storage.MemorySearchRebuildKind + `','` + storage.MemoryWriteKind + `')`

var returnProtectedMemory = []protectedReturnProjection{
	{"memory_entries", returnProjection{"memories", "project task_id scope owner key version body author created body_size",
		`SELECT project_id,task_id,scope,owner_id,memory_key,version,body,author,created_at,body_size FROM mantis.memory_entries
		WHERE tenant_id=$1 ORDER BY project_id,scope,task_id,owner_id,memory_key,version`}, returnMemoryRevision},
	{"memory_file_conflicts", returnProjection{"memory_file_sync_conflicts",
		"project id machine logical_path base_version observed_version incoming_body incoming_digest created_at created_by resolution resolved_version resolved_at resolved_by incoming_protected",
		`SELECT project_id,id,machine,logical_path,base_version,observed_version,incoming_body,incoming_digest,created_at,created_by,
		resolution,resolved_version,resolved_at,resolved_by FROM mantis.memory_file_conflicts
		WHERE tenant_id=$1 ORDER BY project_id,id`}, returnMemoryConflict},
}

func returnMemoryTables(tx pgx.Tx, tenant string, keys returnContentKeys) []storage.CutoverTable {
	tables := returnProtectedTables(tx, tenant, keys, returnProtectedMemory)
	ledger := returnTables(tx, tenant, []returnProjection{
		{"memory_tombstones", "project task_id scope owner key through_version deleted_by deleted_at",
			`SELECT project_id,task_id,scope,owner_id,memory_key,through_version,deleted_by,deleted_at FROM mantis.memory_tombstones
			WHERE tenant_id=$1 ORDER BY project_id,scope,task_id,owner_id,memory_key`},
		{"memory_file_retention_pins", "project key version",
			`SELECT project_id,memory_key,version FROM mantis.memory_file_pins WHERE tenant_id=$1 ORDER BY project_id,memory_key,version`},
	})
	return append(append(tables, ledger...), returnJSONReceipts(tx, tenant, "memory_command_receipts", returnMemoryReceiptPredicate))
}

func returnMemoryRevision(keys returnContentKeys, row pgx.Rows) ([]any, error) {
	var source runtimeMemoryRow
	if err := row.Scan(&source.Project, &source.TaskID, &source.Scope, &source.Owner, &source.Key, &source.Version,
		&source.ciphertext, &source.Author, &source.Created, &source.size); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	binding, err := storage.SQLiteMemoryBodyBinding(source.MemoryRef)
	if err != nil {
		return nil, err
	}
	body, err := keys.open(source.Project, source.ciphertext, "memory", source.Scope, source.TaskID, source.Owner, source.Key, strconv.Itoa(source.Version))
	if err != nil {
		return nil, err
	}
	if len(body) != source.size {
		clear(body)
		return nil, errors.New("a frozen PostgreSQL memory does not match its recorded size")
	}
	content := storage.ReturnContent{Project: source.Project, Binding: binding, Body: body}
	return []any{source.Project, source.TaskID, source.Scope, source.Owner, source.Key, source.Version, content, source.Author, source.Created, source.size}, nil
}

func returnMemoryConflict(keys returnContentKeys, row pgx.Rows) ([]any, error) {
	var ref storage.MemoryFileRef
	var id, digest, author, resolution string
	var base, observed int
	var version *int
	var reviewer *string
	var sealed []byte
	var created time.Time
	var resolved *time.Time
	if err := row.Scan(&ref.Project, &id, &ref.Machine, &ref.LogicalPath, &base, &observed, &sealed, &digest, &created,
		&author, &resolution, &version, &resolved, &reviewer); err != nil {
		return nil, cutoverDatabaseError(err)
	}
	binding, err := storage.SQLiteMemoryConflictBinding(id, ref.Machine, ref.LogicalPath, base, observed, digest)
	if err != nil {
		return nil, err
	}
	body, err := keys.open(ref.Project, sealed, memoryCandidateBinding(ref, id, base, observed, digest)...)
	if err != nil {
		return nil, err
	}
	if credentialDigest(string(body)) != digest {
		clear(body)
		return nil, errors.New("a frozen PostgreSQL file candidate does not match its digest")
	}
	content := storage.ReturnContent{Project: ref.Project, Binding: binding, Body: body}
	var decisionTime any
	if resolved != nil {
		decisionTime = *resolved
	}
	return []any{ref.Project, id, ref.Machine, ref.LogicalPath, base, observed, content, digest, created, author, resolution, version, decisionTime, reviewer, 1}, nil
}
