// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// PinRuntimeMemoryFile changes retention protection for callers without a request identifier.
func (s *Schema) PinRuntimeMemoryFile(ctx context.Context, key storage.ProjectKey, token string, file storage.MemoryFileRef, pinned bool) error {
	_, err := s.PinRuntimeMemoryFileWithReceipt(ctx, key, token, storage.MemoryFilePin{MemoryFileRef: file, Pinned: &pinned})
	return err
}

// PinRuntimeMemoryFileWithReceipt atomically records the protection, audit event and first acknowledgment.
func (s *Schema) PinRuntimeMemoryFileWithReceipt(ctx context.Context, key storage.ProjectKey, token string, in storage.MemoryFilePin) (storage.MemoryFilePin, error) {
	return s.pinRuntimeMemoryFileOn(ctx, s.pool, key, token, in)
}

func (s *Schema) pinRuntimeMemoryFileOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.MemoryFilePin) (storage.MemoryFilePin, error) {
	if !validRuntimeFile(key, in.MemoryFileRef) || in.Version <= 0 {
		return storage.MemoryFilePin{}, claimFault("VALIDATION", "Supply a supported file path and an exact version.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	ref := in.Address()
	var out storage.MemoryFilePin
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, ref)
		if err != nil {
			return err
		}
		out, err = in.Record(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, func() error {
			if err := setRuntimeMemoryFilePin(ctx, tx, key, ref, *in.Pinned, actor.ID, now); err != nil || in.RequestID == "" {
				return err
			}
			_, err := appendTaskEvent(ctx, tx, key, "", actor.ID, storage.MemoryFilePinEvent, in.Status(), now)
			return err
		})
		return err
	})
	if err != nil {
		out = storage.MemoryFilePin{}
	}
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (storage.MemoryFilePin, error) {
		if _, _, err := lockRuntimeMemoryWrite(ctx, tx, key, token, ref); err != nil {
			return storage.MemoryFilePin{}, err
		}
		return in.Record(ctx, commandReceipts{tx, key.Tenant}, func() error { return errUnknownTaskCommit })
	})
}

// setRuntimeMemoryFilePin checks visibility under the project write lock before protecting a revision.
func setRuntimeMemoryFilePin(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, ref storage.MemoryRef, pinned bool, agent string, now time.Time) error {
	if !pinned {
		_, err := tx.Exec(ctx, `DELETE FROM mantis.memory_file_pins WHERE tenant_id=$1 AND project_id=$2 AND memory_key=$3 AND version=$4`,
			key.Tenant, key.Project, ref.Key, ref.Version)
		return err
	}
	var visible bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.memory_entries m`+memoryTombstoneJoin+
		` WHERE `+memoryCoordinate+` AND m.version=$7 AND `+memoryVisible+`)`,
		key.Tenant, key.Project, ref.Scope, ref.TaskID, ref.Owner, ref.Key, ref.Version).Scan(&visible)
	if err != nil {
		return err
	}
	if !visible {
		return claimFault("NOT_FOUND", "Memory file version was not found.")
	}
	// Preserve the recorder on the MongoDB return path, which carries this provenance.
	_, err = tx.Exec(ctx, `INSERT INTO mantis.memory_file_pins(tenant_id,project_id,memory_key,version,pinned_by,pinned_at)
		SELECT $1,$2,$3,$4,CASE WHEN from_mongo THEN $5::text END,CASE WHEN from_mongo THEN $6::timestamptz END
		FROM (SELECT EXISTS(SELECT 1 FROM mantis.cutover_target_stage WHERE tenant_id=$1
			AND activated_at IS NOT NULL AND mongo_source_id IS NOT NULL) AS from_mongo) source
		ON CONFLICT DO NOTHING`, key.Tenant, key.Project, ref.Key, ref.Version, agent, now)
	return err
}

const memoryFileRetentionCandidates = `
WITH ranked AS (
	SELECT memory_key,version,created_at,row_number() OVER (PARTITION BY memory_key ORDER BY version DESC) AS rank
	FROM mantis.memory_entries WHERE tenant_id=$1 AND project_id=$2 AND scope='file'
), eligible AS (
	SELECT r.memory_key,r.version FROM ranked r
	WHERE r.rank>$3 AND r.created_at<$4
		AND NOT EXISTS (SELECT 1 FROM mantis.memory_file_pins p
			WHERE p.tenant_id=$1 AND p.project_id=$2 AND p.memory_key=r.memory_key AND p.version=r.version)
		AND NOT EXISTS (SELECT 1 FROM mantis.memory_tombstones t
			WHERE t.tenant_id=$1 AND t.project_id=$2 AND t.scope='file' AND t.task_id='' AND t.owner_id=''
				AND t.memory_key=r.memory_key AND t.through_version=r.version)
		AND NOT EXISTS (SELECT 1 FROM mantis.memory_file_conflicts c
			WHERE c.tenant_id=$1 AND c.project_id=$2 AND c.memory_key=r.memory_key
			-- Older running processes may omit the optional physical base binding.
			AND r.version IN (c.base_version,c.observed_version,c.resolved_version))
	ORDER BY r.created_at,r.memory_key COLLATE "C",r.version LIMIT $5
)
`

// RetainRuntimeMemoryFiles previews a fresh batch or returns one committed batch result.
func (s *Schema) RetainRuntimeMemoryFiles(ctx context.Context, key storage.ProjectKey, token string, in storage.MemoryFileRetentionInput) (storage.MemoryFileRetentionReport, error) {
	return s.retainRuntimeMemoryFilesOn(ctx, s.pool, key, token, in)
}

func (s *Schema) retainRuntimeMemoryFilesOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.MemoryFileRetentionInput) (storage.MemoryFileRetentionReport, error) {
	var out storage.MemoryFileRetentionReport
	if err := validateMemoryFileRetention(key, in); err != nil {
		return out, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		actor, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, storage.MemoryRef{Scope: "file"})
		if err != nil {
			return err
		}
		out, err = in.Record(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, func() (storage.MemoryFileRetentionReport, error) {
			count, err := retainRuntimeFileVersions(ctx, tx, key, in, now)
			if err == nil && in.Apply && count > 0 {
				_, err = appendTaskEvent(ctx, tx, key, "", actor.ID, "knowledge_retention_applied", "", now)
			}
			return storage.MemoryFileRetentionReport{Project: in.Project, Applied: in.Apply, FileVersions: count}, err
		})
		return err
	})
	if err != nil {
		out = storage.MemoryFileRetentionReport{}
	}
	if !in.Apply {
		return out, err
	}
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (storage.MemoryFileRetentionReport, error) {
		if _, _, err := lockRuntimeMemoryWrite(ctx, tx, key, token, storage.MemoryRef{Scope: "file"}); err != nil {
			return storage.MemoryFileRetentionReport{}, err
		}
		return in.Record(ctx, commandReceipts{tx, key.Tenant}, func() (storage.MemoryFileRetentionReport, error) {
			return storage.MemoryFileRetentionReport{}, errUnknownTaskCommit
		})
	})
}

func validateMemoryFileRetention(key storage.ProjectKey, in storage.MemoryFileRetentionInput) error {
	if in.Project != key.Project || in.FileKeepVersions < 1 || in.FileMaxAgeHours < 1 || in.FileMaxAgeHours > 24*365*100 ||
		in.Limit < 1 || in.Limit > 1000 {
		return claimFault("VALIDATION", "Supply a positive retention policy and a batch limit from 1 through 1000.")
	}
	return nil
}

func retainRuntimeFileVersions(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, in storage.MemoryFileRetentionInput, now time.Time) (int, error) {
	cutoff := now.Add(-time.Duration(in.FileMaxAgeHours) * time.Hour)
	args := []any{key.Tenant, key.Project, in.FileKeepVersions, cutoff, in.Limit}
	if !in.Apply {
		var count int
		err := tx.QueryRow(ctx, memoryFileRetentionCandidates+`SELECT count(*) FROM eligible`, args...).Scan(&count)
		return count, err
	}
	rows, err := tx.Exec(ctx, memoryFileRetentionCandidates+`DELETE FROM mantis.memory_entries m USING eligible e
		WHERE m.tenant_id=$1 AND m.project_id=$2 AND m.scope='file' AND m.task_id='' AND m.owner_id=''
			AND m.memory_key=e.memory_key AND m.version=e.version`, args...)
	return int(rows.RowsAffected()), err
}
