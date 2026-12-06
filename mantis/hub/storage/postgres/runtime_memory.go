// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const memoryCoordinate = `m.tenant_id=$1 AND m.project_id=$2 AND m.scope=$3 AND m.task_id=$4 AND m.owner_id=$5 AND m.memory_key=$6`
const memoryTombstoneJoin = ` LEFT JOIN mantis.memory_tombstones t USING (tenant_id,project_id,scope,task_id,owner_id,memory_key)`
const memoryVisible = `m.version>COALESCE(t.through_version,0)`

type runtimeMemoryRow struct {
	storage.RuntimeMemoryRecord
	ciphertext []byte
	size       int
}

func (m *runtimeMemoryRow) scan(row pgx.Row) error {
	err := row.Scan(&m.Version, &m.Author, &m.Created, &m.ciphertext, &m.size)
	m.Created = m.Created.UTC()
	return err
}

func (m *runtimeMemoryRow) open(keys runtimePlanKeys) error {
	body, err := keys.open(m.ciphertext, "memory", m.Scope, m.TaskID, m.Owner, m.Key, strconv.Itoa(m.Version))
	if err != nil {
		return err
	}
	if len(body) != m.size {
		return errors.New("stored memory size does not match its metadata")
	}
	m.Body = string(body)
	return nil
}

func validateRuntimeMemoryRef(key storage.ProjectKey, ref storage.MemoryRef) error {
	validScope := ((ref.Scope == "project" || ref.Scope == "file") && ref.TaskID == "" && ref.Owner == "") ||
		(ref.Scope == "task" && identifier.MatchString(ref.TaskID) && ref.Owner == "") ||
		(ref.Scope == "agent" && ref.TaskID == "" && identifier.MatchString(ref.Owner))
	if ref.Project != key.Project || !storage.ValidMemoryKey(ref.Key) || ref.Version < 0 || !validScope {
		return claimFault("VALIDATION", "A valid project, task or private memory address is required.")
	}
	return nil
}

func checkRuntimeMemoryOwner(actor storage.RuntimeActor, ref storage.MemoryRef) error {
	if !actor.Owner && ref.Scope == "file" {
		return claimFault("FORBIDDEN", "Backup access requires the Owner.")
	}
	if !actor.Owner && ref.Scope == "agent" && ref.Owner != actor.ID {
		return claimFault("FORBIDDEN", "This memory belongs to a different Agent.")
	}
	return nil
}

func (s *Schema) ReadRuntimeMemory(ctx context.Context, key storage.ProjectKey, token string, ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
	if err := validateRuntimeMemoryRef(key, ref); err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryRead)
	var out storage.RuntimeMemoryRecord
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, key, token)
		if err != nil {
			return err
		}
		if err := checkRuntimeMemoryOwner(actor, ref); err != nil {
			return err
		}
		out, err = s.readRuntimeMemoryRevision(ctx, tx, key, ref)
		return err
	})
	return out, err
}

// readRuntimeMemoryRevision loads the visible revision in an authorized transaction.
func (s *Schema) readRuntimeMemoryRevision(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
	row, err := selectRuntimeMemory(ctx, tx, key, ref)
	if errors.Is(err, pgx.ErrNoRows) {
		return storage.RuntimeMemoryRecord{}, claimFault("NOT_FOUND", "Memory version not found.")
	}
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	keys, err := s.runtimePlanKeys(ctx, tx, key, false)
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	err = row.open(keys)
	return row.RuntimeMemoryRecord, err
}

func selectRuntimeMemory(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, ref storage.MemoryRef) (runtimeMemoryRow, error) {
	row := runtimeMemoryRow{RuntimeMemoryRecord: storage.RuntimeMemoryRecord{MemoryRef: ref}}
	err := row.scan(tx.QueryRow(ctx, `SELECT m.version,m.author,m.created_at,m.body,m.body_size
		FROM mantis.memory_entries m`+memoryTombstoneJoin+` WHERE `+memoryCoordinate+` AND `+memoryVisible+
		` AND ($7::bigint=0 OR m.version=$7) ORDER BY m.version DESC LIMIT 1`,
		key.Tenant, key.Project, ref.Scope, ref.TaskID, ref.Owner, ref.Key, ref.Version))
	return row, err
}

func (s *Schema) ListRuntimeMemoryHistory(ctx context.Context, key storage.ProjectKey, token string, ref storage.MemoryRef, query string) ([]storage.RuntimeMemoryRecord, error) {
	if err := validateRuntimeMemoryRef(key, ref); err != nil {
		return nil, err
	}
	ref.Version = 0
	ctx = storage.WithMemoryCredentialOperation(ctx, ref, storage.CredentialMemoryRead)
	out := []storage.RuntimeMemoryRecord{}
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, key, token)
		if err != nil {
			return err
		}
		if err := checkRuntimeMemoryOwner(actor, ref); err != nil {
			return err
		}
		keys, err := s.runtimePlanKeys(ctx, tx, key, false)
		if err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `SELECT m.version,m.author,m.created_at,m.body,m.body_size
			FROM mantis.memory_entries m`+memoryTombstoneJoin+` WHERE `+memoryCoordinate+` AND `+memoryVisible+` ORDER BY m.version DESC`,
			key.Tenant, key.Project, ref.Scope, ref.TaskID, ref.Owner, ref.Key)
		if err != nil {
			return err
		}
		defer rows.Close()
		needle := strings.ToLower(query)
		for len(out) < 100 && rows.Next() {
			row := runtimeMemoryRow{RuntimeMemoryRecord: storage.RuntimeMemoryRecord{MemoryRef: ref}}
			if err := row.scan(rows); err != nil {
				return err
			}
			if err := row.open(keys); err != nil {
				return err
			}
			if strings.Contains(strings.ToLower(row.Body), needle) {
				out = append(out, row.RuntimeMemoryRecord)
			}
		}
		return rows.Err()
	})
	return out, err
}

func lockRuntimeMemoryWrite(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string, ref storage.MemoryRef) (storage.RuntimeActor, time.Time, error) {
	actor, expiry, err := authorizedRuntimeReader(ctx, tx, key, token)
	if err != nil {
		return actor, time.Time{}, err
	}
	if !actor.Owner && actor.Scope != "write" && actor.Scope != "admin" {
		return actor, time.Time{}, claimFault("FORBIDDEN", "Write permission is required.")
	}
	if err := checkRuntimeMemoryOwner(actor, ref); err != nil {
		return actor, time.Time{}, err
	}
	_, now, err := lockTaskProject(ctx, tx, key)
	if err == nil && !expiry.After(now) {
		err = claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return actor, now, err
}

func requireRuntimeMemoryTask(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor, ref storage.MemoryRef, claim string, generation int64, now time.Time) error {
	if err := checkRuntimeMemoryTask(ctx, tx, key, actor, ref, claim, generation, now); err != nil {
		return err
	}
	if ref.Scope == "task" && !actor.Owner {
		return extendKnowledgeLease(ctx, tx, key, ref.TaskID, actor.ID, now)
	}
	return nil
}

// checkRuntimeMemoryTask checks task authority without extending a replayed lease.
func checkRuntimeMemoryTask(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor, ref storage.MemoryRef, claim string, generation int64, now time.Time) error {
	if ref.Scope != "task" {
		return nil
	}
	if actor.Owner {
		_, err := resolveRuntimeDocumentScope(ctx, tx, key, storage.DocumentScope{Project: key.Project, TaskID: ref.TaskID})
		return err
	}
	return requireActiveTask(ctx, tx, key, ref.TaskID, actor.ID, claim, generation, now)
}

func readRuntimeMemoryHead(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, ref storage.MemoryRef) (runtimeMemoryRow, int, error) {
	row := runtimeMemoryRow{RuntimeMemoryRecord: storage.RuntimeMemoryRecord{MemoryRef: ref}}
	var retired int
	err := tx.QueryRow(ctx, `SELECT m.version,m.author,m.created_at,m.body,m.body_size,COALESCE(t.through_version,0)
		FROM mantis.memory_entries m`+memoryTombstoneJoin+` WHERE `+memoryCoordinate+` ORDER BY m.version DESC LIMIT 1`,
		key.Tenant, key.Project, ref.Scope, ref.TaskID, ref.Owner, ref.Key).
		Scan(&row.Version, &row.Author, &row.Created, &row.ciphertext, &row.size, &retired)
	if errors.Is(err, pgx.ErrNoRows) {
		err = nil
	}
	row.Created = row.Created.UTC()
	return row, retired, err
}

func (s *Schema) PutRuntimeMemory(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeMemoryWrite) (storage.RuntimeMemoryRecord, error) {
	return s.putRuntimeMemoryOn(ctx, s.pool, key, token, in)
}

func (s *Schema) putRuntimeMemoryOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RuntimeMemoryWrite) (storage.RuntimeMemoryRecord, error) {
	var out storage.RuntimeMemoryRecord
	if err := validateRuntimeMemoryRef(key, in.MemoryRef); err != nil {
		return out, err
	}
	if in.Version != 0 || (in.Body == "" && in.Scope != "file") || len(in.Body) > 256*1024 {
		return out, claimFault("VALIDATION", "A logical memory key and content up to 256 KiB are required.")
	}
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return out, claimFault("VALIDATION", "Supply a valid request ID.")
	}
	ctx = storage.WithMemoryCredentialOperation(ctx, in.MemoryRef, storage.CredentialMemoryWrite)
	record := func(tx pgx.Tx, read func(storage.MemoryRef) (storage.RuntimeMemoryRecord, error),
		apply func(storage.RuntimeActor, time.Time) (storage.RuntimeMemoryRecord, error)) (storage.RuntimeMemoryRecord, error) {
		actor, now, err := lockRuntimeMemoryWrite(ctx, tx, key, token, in.MemoryRef)
		if err != nil {
			return storage.RuntimeMemoryRecord{}, err
		}
		if err := checkRuntimeMemoryTask(ctx, tx, key, actor, in.MemoryRef, in.ClaimToken, 0, now); err != nil {
			return storage.RuntimeMemoryRecord{}, err
		}
		return in.RecordRevision(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, actor.ID, actor.Owner, read,
			func() (storage.RuntimeMemoryRecord, error) { return apply(actor, now) })
	}
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		read := func(ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
			return s.readRuntimeMemoryRevision(ctx, tx, key, ref)
		}
		out, err = record(tx, read, func(actor storage.RuntimeActor, now time.Time) (storage.RuntimeMemoryRecord, error) {
			return s.writeRuntimeMemoryRevision(ctx, tx, key, actor, in, now)
		})
		return err
	})
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (storage.RuntimeMemoryRecord, error) {
		read := func(ref storage.MemoryRef) (storage.RuntimeMemoryRecord, error) {
			result, err := s.readRuntimeMemoryRevision(ctx, tx, key, ref)
			var fault *storage.TaskClaimError
			if errors.As(err, &fault) && fault.Code == "NOT_FOUND" {
				// RecordRevision only reads a revision after matching its receipt.
				return result, taskReceiptResultError{err}
			}
			return result, err
		}
		return record(tx, read, func(storage.RuntimeActor, time.Time) (storage.RuntimeMemoryRecord, error) {
			return storage.RuntimeMemoryRecord{}, errUnknownTaskCommit
		})
	})
}

// writeRuntimeMemoryRevision applies a new mutation while holding project authority.
func (s *Schema) writeRuntimeMemoryRevision(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor,
	in storage.RuntimeMemoryWrite, now time.Time) (storage.RuntimeMemoryRecord, error) {
	if in.Scope == "task" && !actor.Owner {
		if err := extendKnowledgeLease(ctx, tx, key, in.TaskID, actor.ID, now); err != nil {
			return storage.RuntimeMemoryRecord{}, err
		}
	}
	head, retired, err := readRuntimeMemoryHead(ctx, tx, key, in.MemoryRef)
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	if in.ExpectedVersion != nil && *in.ExpectedVersion != head.Version {
		return storage.RuntimeMemoryRecord{}, claimFault("CONFLICT", "Memory version changed.")
	}
	if retired > 0 && in.ExpectedVersion == nil {
		return storage.RuntimeMemoryRecord{}, claimFault("CONFLICT", "Supply the current version when writing a previously deleted memory.")
	}
	keys, err := s.runtimePlanKeys(ctx, tx, key, true)
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	if head.Version > retired {
		if err := head.open(keys); err != nil {
			return storage.RuntimeMemoryRecord{}, err
		}
		if head.Body == in.Body {
			return head.RuntimeMemoryRecord, nil
		}
	}
	return appendRuntimeMemory(ctx, tx, keys, key, in.MemoryRef, actor.ID, in.Body, head.Version+1, now)
}

func appendRuntimeMemory(ctx context.Context, tx pgx.Tx, keys runtimePlanKeys, key storage.ProjectKey, ref storage.MemoryRef, author, body string, version int, now time.Time) (storage.RuntimeMemoryRecord, error) {
	ref.Version = version
	sealed, err := keys.seal([]byte(body), "memory", ref.Scope, ref.TaskID, ref.Owner, ref.Key, strconv.Itoa(ref.Version))
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.memory_entries(tenant_id,project_id,scope,task_id,owner_id,memory_key,version,body,body_size,author,created_at)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		key.Tenant, key.Project, ref.Scope, ref.TaskID, ref.Owner, ref.Key, ref.Version, sealed, len(body), author, now)
	if err != nil {
		return storage.RuntimeMemoryRecord{}, err
	}
	out := storage.RuntimeMemoryRecord{MemoryRef: ref, Body: body, Author: author, Created: now}
	_, err = appendTaskEvent(ctx, tx, key, ref.TaskID, author, "memory_saved", "", now)
	return out, err
}
