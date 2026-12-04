// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var cutoverMemoryTables = []struct {
	source string
	cutoverProjection
}{
	{"memories", cutoverProjection{"memory_entries", "project_id scope task_id owner_id memory_key version body body_size author created_at",
		`SELECT project,scope,task_id,owner,key,version,body,body_size,author,created FROM memories
		 ORDER BY project,scope,task_id,owner,key,version`}},
	{"memory_tombstones", cutoverProjection{"memory_tombstones", "project_id scope task_id owner_id memory_key through_version deleted_by deleted_at",
		`SELECT project,scope,task_id,owner,key,through_version,deleted_by,deleted_at FROM memory_tombstones
		 ORDER BY project,scope,task_id,owner,key`}},
	{"memory_file_sync_conflicts", cutoverProjection{"memory_file_conflicts",
		"project_id id machine logical_path base_version bound_base_version observed_version incoming_body incoming_digest created_by created_at resolution resolved_version resolved_by resolved_at",
		`SELECT c.project,c.id,c.machine,c.logical_path,c.base_version,
			(SELECT m.version FROM memories m WHERE m.project=c.project AND m.scope='file' AND m.task_id='' AND m.owner=''
			 AND m.key=c.machine||'/'||c.logical_path AND m.version=c.base_version),
			c.observed_version,c.incoming_body,c.incoming_digest,c.created_by,c.created_at,c.resolution,c.resolved_version,c.resolved_by,
			c.resolved_at,c.incoming_protected FROM memory_file_sync_conflicts c ORDER BY c.project,c.id`}},
	{"memory_file_retention_pins", cutoverProjection{"memory_file_pins", "project_id memory_key version",
		`SELECT project,key,version FROM memory_file_retention_pins ORDER BY project,key,version`}},
}

func projectCutoverMemory(db *sql.DB, tenant string, content cutoverContent, image *storage.CutoverImage) {
	for _, relation := range cutoverMemoryTables {
		if image.Deferred[relation.source] == 0 {
			continue
		}
		projection := relation.cutoverProjection
		table := cutoverTables(db, tenant, []cutoverProjection{projection})[0]
		if protectedMemoryProjection(projection) {
			table.Open = func(ctx context.Context) (storage.CutoverRows, error) {
				return openCutoverMemoryRows(ctx, db, tenant, content, projection)
			}
		}
		image.MemoryTables = append(image.MemoryTables, table)
		delete(image.Deferred, relation.source)
	}
	// The destination rebuilds these derived records from the imported revisions.
	delete(image.Deferred, "memory_search_clock")
	delete(image.Deferred, "memory_search_outbox")
}

func protectedMemoryProjection(projection cutoverProjection) bool {
	return projection.target == "memory_entries" || projection.target == "memory_file_conflicts"
}

func openCutoverMemoryRows(ctx context.Context, db catalogQuery, tenant string, content cutoverContent, projection cutoverProjection) (storage.CutoverRows, error) {
	rows, err := db.QueryContext(ctx, projection.query)
	if err != nil {
		return nil, err
	}
	columns := strings.Fields(projection.columns)
	conflict := projection.target == "memory_file_conflicts"
	if conflict {
		columns = append(columns, "incoming_protected")
	}
	return &cutoverMemoryRows{cutoverRows{Rows: rows, tenant: tenant, columns: columns}, content.keys, content.namespace, conflict}, nil
}

func verifyReturnMemoryBodies(ctx context.Context, db catalogQuery, content cutoverContent) error {
	for _, relation := range cutoverMemoryTables {
		if !protectedMemoryProjection(relation.cutoverProjection) {
			continue
		}
		rows, err := openCutoverMemoryRows(ctx, db, "", content, relation.cutoverProjection)
		if err != nil {
			return err
		}
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				return errors.Join(fmt.Errorf("verify protected SQLite return %s: %w", relation.source, err), rows.Close())
			}
			for _, value := range values {
				if body, ok := value.([]byte); ok {
					clear(body)
				}
			}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
	}
	return nil
}

type cutoverMemoryRows struct {
	cutoverRows
	keys      *storage.ContentKeyring
	namespace string
	conflict  bool
}

func (r *cutoverMemoryRows) Values() ([]any, error) {
	values, err := r.cutoverRows.Values()
	if err != nil {
		return nil, err
	}
	if r.conflict {
		return r.openConflict(values)
	}
	bodySize := values[8].(int64)
	ciphertext, encrypted := values[7].([]byte)
	if !encrypted || bodySize < 0 {
		return nil, errors.New("protect legacy SQLite memory content before freezing the source")
	}
	binding, err := storage.SQLiteMemoryBodyBinding(storage.MemoryRef{
		Scope: values[2].(string), TaskID: values[3].(string), Owner: values[4].(string), Key: values[5].(string), Version: int(values[6].(int64)),
	})
	if err != nil {
		return nil, err
	}
	body, err := r.keys.Open(r.namespace, values[1].(string), binding, ciphertext)
	if err != nil || int64(len(body)) != bodySize {
		clear(body)
		return nil, errors.New("frozen memory revision failed content authentication")
	}
	values[7] = body
	return values, nil
}

func (r *cutoverMemoryRows) openConflict(values []any) ([]any, error) {
	ciphertext, encrypted := values[8].([]byte)
	if !encrypted || values[16] != int64(1) {
		return nil, errors.New("protect legacy SQLite memory conflicts before freezing the source")
	}
	digest := values[9].(string)
	binding, err := storage.SQLiteMemoryConflictBinding(values[2].(string), values[3].(string), values[4].(string),
		int(values[5].(int64)), int(values[7].(int64)), digest)
	if err != nil {
		return nil, err
	}
	body, err := r.keys.Open(r.namespace, values[1].(string), binding, ciphertext)
	if err != nil || cutoverGraphDigest(body) != digest {
		clear(body)
		return nil, errors.New("frozen memory conflict failed content authentication")
	}
	values[8] = body
	return values[:16], nil
}
