// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"reflect"
	"slices"
	"strconv"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const mongoMemoryReceiptBatch = "mongo_memory_receipts"

type mongoMemory struct {
	tables                                            []storage.CutoverTable
	versions, heads, tombstones, sourceKeys, receipts int64
	files                                             mongoMemoryFiles
}

func mongoStageMemoryReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	var rows [][]any
	for _, receipt := range image.KnowledgeReceipts {
		switch receipt.Kind {
		case storage.DocumentWriteKind, "memory-file-sync", "memory-file-resolve", storage.MemoryFilePinKind, storage.MemoryFileRetentionKind, storage.KnowledgeRetentionKind:
			continue
		case storage.MemorySearchRebuildKind:
			if err := storage.ValidateMemorySearchRebuildReceipt(receipt.CommandKey, receipt.Receipt); err != nil {
				return mongoStageProjection{}, err
			}
			rows = append(rows, scyllaReceiptRow(image.Tenant, receipt.CommandKey, receipt.Receipt))
		case storage.MemoryWriteKind, "memory-delete":
			if len(image.MemoryTables) == 0 || receipt.Receipt.CredentialFingerprint != "" {
				return mongoStageProjection{}, errors.New("invalid MongoDB memory receipt projection")
			}
			rows = append(rows, scyllaReceiptRow(image.Tenant, receipt.CommandKey, receipt.Receipt))
		default:
			return mongoStageProjection{}, errors.New("unsupported MongoDB knowledge receipt")
		}
	}
	count := int64(len(rows))
	return mongoStageProjection{batches: []mongoStageBatch{{scyllaReceiptTable(mongoMemoryReceiptBatch, rows), count}},
		oldDeferred: map[string]int64{"command_receipts": count}}, nil
}

func (s *Schema) stageMongoMemory(ctx context.Context, tx pgx.Tx, tenant string, memory mongoMemory, copied map[string]int64, augment bool) error {
	if _, err := s.stageCutoverMemory(ctx, tx, tenant, memory.tables, copied, augment); err != nil {
		return err
	}
	if copied["memory_entries"] != memory.versions || copied["memory_tombstones"] != memory.tombstones ||
		copied["memory_file_conflicts"] != memory.files.conflicts || copied["memory_file_pins"] != memory.files.pins {
		return errors.New("MongoDB memory staging counts differ from the source archive")
	}
	return nil
}

func (s *Schema) verifyMongoMemory(ctx context.Context, tx pgx.Tx, tenant string, memory mongoMemory, usedKeys map[mongoContentKey]bool) (count int64, resultErr error) {
	if memory.versions == 0 {
		return 0, nil
	}
	keyring, err := s.contentKeys()
	if err != nil {
		return 0, err
	}
	source, err := memory.tables[0].Open(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { resultErr = errors.Join(resultErr, source.Close()) }()
	rows, err := tx.Query(ctx, `SELECT project_id,scope,task_id,owner_id,memory_key,version,body,body_size,author,created_at
		FROM mantis.memory_entries WHERE tenant_id=$1
		ORDER BY project_id COLLATE "C",scope COLLATE "C",task_id COLLATE "C",owner_id COLLATE "C",memory_key COLLATE "C",version`, tenant)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var seen int64
	for rows.Next() {
		var row runtimeMemoryRow
		if err := rows.Scan(&row.Project, &row.Scope, &row.TaskID, &row.Owner, &row.Key, &row.Version, &row.ciphertext, &row.size, &row.Author, &row.Created); err != nil {
			return 0, err
		}
		if !source.Next() {
			return 0, errors.Join(mongoTargetRowMismatch("memory_entries"), source.Err())
		}
		keyID, err := storage.ContentEnvelopeKeyID(row.ciphertext)
		if err != nil {
			return 0, mongoTargetRowMismatch("memory_entries")
		}
		keys := runtimePlanKeys{keyring: keyring, project: row.Project, scope: runtimePlanKeyNamespace + tenant}
		if err := matchMongoMemoryRow(source, row, tenant, keys); err != nil {
			return 0, err
		}
		usedKeys[mongoContentKey{row.Project, keyID}] = true
		seen++
	}
	if err := errors.Join(rows.Err(), source.Err()); err != nil {
		return 0, err
	}
	if source.Next() || seen != memory.versions {
		return 0, mongoTargetRowMismatch("memory_entries")
	}
	return verifyMongoMemorySearch(ctx, tx, tenant, keyring)
}

func openMongoTargetMemory(row runtimeMemoryRow, keys runtimePlanKeys) ([]byte, error) {
	return keys.open(row.ciphertext, "memory", row.Scope, row.TaskID, row.Owner, row.Key, strconv.Itoa(row.Version))
}

func matchMongoMemoryRow(source storage.CutoverRows, row runtimeMemoryRow, tenant string, keys runtimePlanKeys) error {
	expected, err := source.Values()
	if err != nil {
		return err
	}
	defer clear(expected[7].([]byte))
	body, err := openMongoTargetMemory(row, keys)
	defer clear(body)
	actual := []any{tenant, row.Project, row.Scope, row.TaskID, row.Owner, row.Key, row.Version, body, row.size, row.Author, row.Created.UTC()}
	if err != nil || !reflect.DeepEqual(expected, actual) {
		return mongoTargetRowMismatch("memory_entries")
	}
	return nil
}

// Only current visible project and task memory may participate. Compare the
// derived keyed terms as well as the projection's source revision.
func verifyMongoMemorySearch(ctx context.Context, tx pgx.Tx, tenant string, keys *storage.ContentKeyring) (int64, error) {
	rows, err := tx.Query(ctx, `WITH latest AS (
		SELECT DISTINCT ON (m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key) m.*
		FROM mantis.memory_entries m LEFT JOIN mantis.memory_tombstones t USING (tenant_id,project_id,scope,task_id,owner_id,memory_key)
		WHERE m.tenant_id=$1 AND m.scope IN ('project','task') AND m.version>COALESCE(t.through_version,0)
		ORDER BY m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key,m.version DESC)
		SELECT m.project_id,m.scope,m.task_id,m.owner_id,m.memory_key,m.version,m.body,
			COALESCE(p.key_id,''),p.key_tag,COALESCE(p.complete,false),p.terms
		FROM latest m LEFT JOIN mantis.memory_search_projection p USING (tenant_id,project_id,scope,task_id,owner_id,memory_key,version)`, tenant)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var count int64
	for rows.Next() {
		var row runtimeMemoryRow
		var keyID string
		var keyTag []byte
		var complete bool
		var terms [][]byte
		if err := rows.Scan(&row.Project, &row.Scope, &row.TaskID, &row.Owner, &row.Key, &row.Version, &row.ciphertext,
			&keyID, &keyTag, &complete, &terms); err != nil {
			return 0, err
		}
		projectKeys := runtimePlanKeys{keyring: keys, project: row.Project, scope: runtimePlanKeyNamespace + tenant}
		if !matchMongoMemorySearch(row, projectKeys, keyID, keyTag, complete, terms) {
			return 0, mongoTargetRowMismatch("memory_search_projection")
		}
		count++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	var actual int64
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM mantis.memory_search_projection WHERE tenant_id=$1`, tenant).Scan(&actual); err != nil {
		return 0, err
	}
	if actual != count {
		return 0, mongoTargetRowMismatch("memory_search_projection")
	}
	return count, nil
}

func matchMongoMemorySearch(row runtimeMemoryRow, keys runtimePlanKeys, keyID string, keyTag []byte, complete bool, terms [][]byte) bool {
	if keyID == "" {
		return false
	}
	secret, err := keys.keyring.MemorySearchKeyForID(keyID, keys.scope, keys.project)
	if err != nil {
		return false
	}
	defer clear(secret)
	tag := sha256.Sum256(secret)
	if !bytes.Equal(tag[:], keyTag) {
		return false
	}
	body, err := openMongoTargetMemory(row, keys)
	if err != nil {
		return false
	}
	defer clear(body)
	want, usable := storage.MemorySearchTrigrams(secret, string(body))
	return usable == complete && slices.EqualFunc(want, terms, bytes.Equal)
}
