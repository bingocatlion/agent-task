// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"reflect"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const mongoMemoryFileReceiptBatch = "mongo_memory_file_receipts"

type mongoMemoryFiles struct {
	conflicts, pins, receipts int64
}

func mongoStageMemoryFileReceipts(image storage.RuntimeArchive) (mongoStageProjection, error) {
	var rows [][]any
	for _, receipt := range image.KnowledgeReceipts {
		switch receipt.Kind {
		case storage.MemoryFilePinKind:
			if err := storage.ValidateMemoryFilePinReceipt(receipt.CommandKey, receipt.Receipt); err != nil {
				return mongoStageProjection{}, err
			}
		case storage.MemoryFileRetentionKind:
			if err := storage.ValidateMemoryFileRetentionReceipt(receipt.CommandKey, receipt.Receipt); err != nil {
				return mongoStageProjection{}, err
			}
		case "memory-file-sync", "memory-file-resolve":
			if len(image.MemoryTables) == 0 || receipt.Principal != "owner" || receipt.Receipt.CredentialFingerprint != "" {
				return mongoStageProjection{}, errors.New("invalid MongoDB file sync receipt projection")
			}
		default:
			continue
		}
		rows = append(rows, scyllaReceiptRow(image.Tenant, receipt.CommandKey, receipt.Receipt))
	}
	count := int64(len(rows))
	return mongoStageProjection{batches: []mongoStageBatch{{scyllaReceiptTable(mongoMemoryFileReceiptBatch, rows), count}},
		oldDeferred: map[string]int64{"command_receipts": count}}, nil
}

// verifyMongoFileConflicts compares the re-encrypted candidate separately from
// tables that can be compared directly by PostgreSQL.
func (s *Schema) verifyMongoFileConflicts(ctx context.Context, tx pgx.Tx, tenant string, table storage.CutoverTable,
	count int64, usedKeys map[mongoContentKey]bool) (resultErr error) {
	keyring, err := s.contentKeys()
	if err != nil {
		return err
	}
	source, err := table.Open(ctx)
	if err != nil {
		return err
	}
	defer func() { resultErr = errors.Join(resultErr, source.Close()) }()
	rows, err := tx.Query(ctx, `SELECT project_id,id,machine,logical_path,base_version,bound_base_version,observed_version,
		incoming_body,incoming_digest,created_by,created_at,resolution,resolved_version,resolved_by,resolved_at
		FROM mantis.memory_file_conflicts WHERE tenant_id=$1 ORDER BY project_id COLLATE "C",id COLLATE "C"`, tenant)
	if err != nil {
		return err
	}
	defer rows.Close()
	var seen int64
	for rows.Next() {
		var file storage.MemoryFileRef
		var id, digest, createdBy, resolution string
		var base, observed int
		var bound, resolved *int
		var resolvedBy *string
		var ciphertext []byte
		var created time.Time
		var resolvedAt *time.Time
		if err := rows.Scan(&file.Project, &id, &file.Machine, &file.LogicalPath, &base, &bound, &observed,
			&ciphertext, &digest, &createdBy, &created, &resolution, &resolved, &resolvedBy, &resolvedAt); err != nil {
			return err
		}
		if !source.Next() {
			return errors.Join(mongoTargetRowMismatch(table.Relation), source.Err())
		}
		keyID, err := storage.ContentEnvelopeKeyID(ciphertext)
		if err != nil {
			return mongoTargetRowMismatch(table.Relation)
		}
		var boundValue, resolvedValue, actorValue, timeValue any
		if bound != nil {
			boundValue = *bound
		}
		if resolved != nil && resolvedBy != nil && resolvedAt != nil {
			resolvedValue, actorValue, timeValue = *resolved, *resolvedBy, resolvedAt.UTC()
		}
		expected, err := source.Values()
		if err != nil {
			return err
		}
		keys := runtimePlanKeys{keyring: keyring, project: file.Project, scope: runtimePlanKeyNamespace + tenant}
		body, err := keys.open(ciphertext, memoryCandidateBinding(file, id, base, observed, digest)...)
		actual := []any{tenant, file.Project, id, file.Machine, file.LogicalPath, base, boundValue, observed,
			body, digest, createdBy, created.UTC(), resolution, resolvedValue, actorValue, timeValue}
		equal := reflect.DeepEqual(expected, actual)
		clear(expected[8].([]byte))
		clear(body)
		if err != nil || !equal {
			return mongoTargetRowMismatch(table.Relation)
		}
		usedKeys[mongoContentKey{file.Project, keyID}] = true
		seen++
	}
	if err := errors.Join(rows.Err(), source.Err()); err != nil {
		return err
	}
	if source.Next() || seen != count {
		return mongoTargetRowMismatch(table.Relation)
	}
	return nil
}

func checkMongoFilePinProvenanceCatalog(ctx context.Context, db catalog) error {
	var columns, checks bool
	err := db.QueryRow(ctx, `SELECT
		(SELECT count(*)=2 FROM pg_attribute WHERE attrelid='mantis.memory_file_pins'::regclass AND NOT attisdropped AND NOT attnotnull
			AND ((attname='pinned_by' AND atttypid='text'::regtype) OR (attname='pinned_at' AND atttypid='timestamptz'::regtype))),
		(SELECT count(*)=2 FROM pg_constraint WHERE conrelid='mantis.memory_file_pins'::regclass AND convalidated AND (
			(contype='f' AND conname='memory_file_pins_source_actor_fk' AND confrelid='mantis.agents'::regclass
				AND pg_get_constraintdef(oid) LIKE 'FOREIGN KEY (tenant_id, pinned_by) REFERENCES %agents(tenant_id, id)')
			OR (contype='c' AND conname='memory_file_pins_source_provenance'
				AND pg_get_constraintdef(oid) LIKE '%pinned_by IS NULL%pinned_at IS NULL%pinned_by IS NOT NULL%pinned_at IS NOT NULL%isfinite(pinned_at)%')))`).Scan(&columns, &checks)
	if err != nil {
		return err
	}
	if !columns || !checks {
		return errors.New("PostgreSQL MongoDB file pin provenance differs from the migration catalog")
	}
	return checkCutoverTarget(ctx, db)
}
