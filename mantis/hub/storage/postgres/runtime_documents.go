// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

type runtimeDocument struct {
	storage.DocumentMeta
	domain     string
	ciphertext []byte
}

// open retains the original encryption context for published OpenSpec revisions.
func (d runtimeDocument) open(keys runtimePlanKeys) ([]byte, error) {
	var content []byte
	var err error
	if d.domain == "plan-document" {
		content, err = keys.open(d.ciphertext, d.domain, d.Change, d.Name, strconv.Itoa(d.Version))
	} else {
		content, err = keys.open(d.ciphertext, d.domain, d.Change, d.TaskID, d.Name, strconv.Itoa(d.Version))
	}
	if err == nil && len(content) != d.Size {
		return nil, errors.New("stored document size does not match its metadata")
	}
	return content, err
}

func loadRuntimeDocument(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, ref storage.DocumentRef) (runtimeDocument, error) {
	row := runtimeDocument{DocumentMeta: storage.DocumentMeta{DocumentRef: ref}}
	err := tx.QueryRow(ctx, `SELECT version,media_type,author,created_at,content_size,content_domain,content FROM mantis.plan_documents
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND task_id=$4 AND name=$5 AND ($6=0 OR version=$6)
		ORDER BY version DESC LIMIT 1`, key.Tenant, key.Project, ref.Change, ref.TaskID, ref.Name, ref.Version).
		Scan(&row.Version, &row.MediaType, &row.Author, &row.Created, &row.Size, &row.domain, &row.ciphertext)
	row.Created = row.Created.UTC()
	return row, err
}

// PutRuntimeDocument appends an encrypted revision and its event under the project lock.
func (s *Schema) PutRuntimeDocument(ctx context.Context, key storage.ProjectKey, token string, in storage.RuntimeDocumentDraft) (storage.DocumentMeta, error) {
	return s.putRuntimeDocumentOn(ctx, s.pool, key, token, in)
}

func (s *Schema) putRuntimeDocumentOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string, in storage.RuntimeDocumentDraft) (storage.DocumentMeta, error) {
	var out storage.DocumentMeta
	if in.Project != key.Project || !identifier.MatchString(in.Name) || len(in.Content) == 0 || len(in.Content) > 1<<20 {
		return out, claimFault("VALIDATION", "A valid document address and content up to 1 MiB are required.")
	}
	if in.RequestID != "" && !identifier.MatchString(in.RequestID) {
		return out, claimFault("VALIDATION", "Supply a valid request ID.")
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, in.DocumentRef, storage.CredentialDocumentWrite)
	record := func(tx pgx.Tx, apply func(storage.RuntimeActor, storage.DocumentScope, time.Time) (storage.DocumentMeta, error)) (storage.DocumentMeta, error) {
		actor, expires, err := authorizedRuntimeReader(ctx, tx, key, token)
		if err != nil {
			return storage.DocumentMeta{}, err
		}
		if !actor.Owner && actor.Scope != "write" && actor.Scope != "admin" {
			return storage.DocumentMeta{}, claimFault("FORBIDDEN", "Write permission is required.")
		}
		_, now, err := lockTaskProject(ctx, tx, key)
		if err != nil {
			return storage.DocumentMeta{}, err
		}
		if !expires.After(now) {
			return storage.DocumentMeta{}, claimFault("UNAUTHORIZED", "An active Agent credential is required.")
		}
		scope, err := resolveRuntimeDocumentScope(ctx, tx, key, in.DocumentScope)
		if err != nil {
			return storage.DocumentMeta{}, err
		}
		if !actor.Owner && scope.TaskID != "" {
			if err := requireActiveTask(ctx, tx, key, scope.TaskID, actor.ID, in.ClaimToken, 0, now); err != nil {
				return storage.DocumentMeta{}, err
			}
		}
		return in.RecordRevision(ctx, commandReceipts{tx: tx, tenant: key.Tenant}, actor.ID, actor.Owner, func() (storage.DocumentMeta, error) {
			return apply(actor, scope, now)
		})
	}
	err := taskCommand(ctx, writer, func(tx pgx.Tx) error {
		var err error
		out, err = record(tx, func(actor storage.RuntimeActor, scope storage.DocumentScope, now time.Time) (storage.DocumentMeta, error) {
			return s.saveRuntimeDocumentRevision(ctx, tx, key, actor, scope, in, now)
		})
		return err
	})
	return recoverTaskCommandReceipt(ctx, s.pool, in.RequestID, out, err, func(tx pgx.Tx) (storage.DocumentMeta, error) {
		return record(tx, func(storage.RuntimeActor, storage.DocumentScope, time.Time) (storage.DocumentMeta, error) {
			return storage.DocumentMeta{}, errUnknownTaskCommit
		})
	})
}

// saveRuntimeDocumentRevision combines the encrypted revision, lease renewal and event.
func (s *Schema) saveRuntimeDocumentRevision(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor,
	scope storage.DocumentScope, in storage.RuntimeDocumentDraft, now time.Time) (storage.DocumentMeta, error) {
	if !actor.Owner && scope.TaskID != "" {
		if err := extendKnowledgeLease(ctx, tx, key, scope.TaskID, actor.ID, now); err != nil {
			return storage.DocumentMeta{}, err
		}
	}
	out := storage.DocumentMeta{DocumentRef: storage.DocumentRef{DocumentScope: scope, Name: in.Name},
		Author: actor.ID, Created: now, MediaType: in.MediaType, Size: len(in.Content)}
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(version),0)+1 FROM mantis.plan_documents
		WHERE tenant_id=$1 AND project_id=$2 AND change_key=$3 AND task_id=$4 AND name=$5`,
		key.Tenant, key.Project, scope.Change, scope.TaskID, in.Name).Scan(&out.Version); err != nil {
		return storage.DocumentMeta{}, err
	}
	keys, err := s.runtimePlanKeys(ctx, tx, key, true)
	if err != nil {
		return storage.DocumentMeta{}, err
	}
	if err := insertRuntimeDocument(ctx, tx, key, keys, storage.Document{DocumentMeta: out, Content: in.Content}); err != nil {
		return storage.DocumentMeta{}, err
	}
	_, err = appendTaskEvent(ctx, tx, key, scope.TaskID, actor.ID, "document_saved", "", now)
	return out, err
}

func insertRuntimeDocument(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, keys runtimePlanKeys, doc storage.Document) error {
	sealed, err := keys.seal(doc.Content, "document", doc.Change, doc.TaskID, doc.Name, strconv.Itoa(doc.Version))
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.plan_documents(tenant_id,project_id,change_key,task_id,name,version,media_type,author,created_at,content_size,content,content_domain)
		VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'document')`, key.Tenant, key.Project, doc.Change, doc.TaskID,
		doc.Name, doc.Version, doc.MediaType, doc.Author, doc.Created, doc.Size, sealed)
	return err
}

// extendKnowledgeLease updates presence after the caller has checked task authority.
func extendKnowledgeLease(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, task, agent string, now time.Time) error {
	if err := extendTaskLease(ctx, tx, storage.TaskAccess{ProjectKey: key, TaskID: task}, now); err != nil {
		return err
	}
	return updateAgentPresence(ctx, tx, key.Tenant, agent, "", "", now)
}
