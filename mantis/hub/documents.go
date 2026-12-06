package hub

import (
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const maxDocumentBytes = 1024 * 1024

type DocumentScope = storage.DocumentScope
type DocumentRef = storage.DocumentRef
type DocumentInput struct {
	DocumentRef
	MediaType  string `json:"media_type"`
	Content    string `json:"content"` // Base64-encoded document bytes.
	ClaimToken string `json:"claim_token,omitempty"`
	RequestID  string `json:"request_id,omitempty"`
}
type DocumentMeta = storage.DocumentMeta
type Document = storage.Document

func (s *Store) documentScope(ctx context.Context, tx *sql.Tx, scope DocumentScope) (DocumentScope, error) {
	if scope.TaskID != "" {
		taskChange, err := sqlite.ReadDocumentTaskChange(ctx, tx, scope.Project, scope.TaskID)
		if errors.Is(err, sql.ErrNoRows) {
			return scope, fault("NOT_FOUND", "Task not found.")
		}
		if err != nil {
			return scope, err
		}
		if scope.Change != "" && scope.Change != taskChange {
			return scope, fault("VALIDATION", "The task belongs to a different change.")
		}
		scope.Change = taskChange
		return scope, nil
	}
	if scope.Change != "" {
		err := sqlite.CheckPlanExists(ctx, tx, scope.Project, scope.Change)
		if errors.Is(err, sql.ErrNoRows) {
			return scope, fault("NOT_FOUND", "Change not found.")
		}
		return scope, err
	}
	return scope, requireProject(ctx, tx, scope.Project)
}

func writeAccess(actor Actor, project string) error {
	if err := projectAccess(actor, project); err != nil {
		return err
	}
	if !actor.Owner && actor.Scope == "read" {
		return fault("FORBIDDEN", "Write permission is required.")
	}
	return nil
}

func (s *Store) PutDocument(ctx context.Context, actor Actor, in DocumentInput) (DocumentMeta, error) {
	if err := writeAccess(actor, in.Project); err != nil {
		return DocumentMeta{}, err
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, in.DocumentRef, storage.CredentialDocumentWrite)
	content, err := decodeDocumentInput(&in)
	if err != nil {
		return DocumentMeta{}, err
	}
	draft := storage.RuntimeDocumentDraft{DocumentRef: in.DocumentRef, MediaType: in.MediaType,
		Content: content, ClaimToken: in.ClaimToken, RequestID: in.RequestID}
	return runKeyedReceiptCommand(ctx, s, actor, in.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (DocumentMeta, error) {
		now := s.now().UnixMilli()
		if !actor.Owner {
			if err := requireActive(ctx, tx, actor, now); err != nil {
				return DocumentMeta{}, err
			}
		}
		scope, err := s.documentScope(ctx, tx, in.DocumentScope)
		if err != nil {
			return DocumentMeta{}, err
		}
		if !actor.Owner && in.TaskID != "" {
			if err := s.requireLease(ctx, tx, actor, LeaseInput{Project: in.Project, TaskID: in.TaskID, ClaimToken: in.ClaimToken}, now); err != nil {
				return DocumentMeta{}, err
			}
		}
		return draft.RecordRevision(ctx, receipts, actor.ID, actor.Owner, func() (DocumentMeta, error) {
			return s.saveDocumentRevision(ctx, tx, actor, scope, draft, now)
		})
	})
}

// saveDocumentRevision combines the encrypted revision, lease renewal and event.
func (s *Store) saveDocumentRevision(ctx context.Context, tx *sql.Tx, actor Actor, scope DocumentScope,
	draft storage.RuntimeDocumentDraft, now int64) (DocumentMeta, error) {
	if !actor.Owner && scope.TaskID != "" {
		if err := s.renew(ctx, tx, scope.TaskID, actor.ID, now, PresenceInput{}); err != nil {
			return DocumentMeta{}, err
		}
	}
	out := DocumentMeta{DocumentRef: DocumentRef{DocumentScope: scope, Name: draft.Name}, MediaType: draft.MediaType,
		Author: actor.ID, Created: time.UnixMilli(now).UTC(), Size: len(draft.Content)}
	version, err := sqlite.NextDocumentVersion(ctx, tx, out.DocumentRef)
	if err != nil {
		return DocumentMeta{}, err
	}
	out.Version = version
	protection, err := s.readContentProtection(ctx, tx)
	if err != nil {
		return DocumentMeta{}, err
	}
	if err := protection.insertDocumentRevision(ctx, tx, out, draft.Content); err != nil {
		return DocumentMeta{}, err
	}
	if err := event(ctx, tx, scope.Project, scope.TaskID, actor.ID, "document_saved", "", now); err != nil {
		return DocumentMeta{}, err
	}
	return out, nil
}

// decodeDocumentInput applies the same wire validation to both storage engines.
func decodeDocumentInput(in *DocumentInput) ([]byte, error) {
	if err := validateOptionalCommandRequestID(in.RequestID); err != nil {
		return nil, err
	}
	if !validID(in.Name) || len(in.Content) == 0 || len(in.Content) > base64.StdEncoding.EncodedLen(maxDocumentBytes) || len(in.MediaType) > 128 || strings.ContainsAny(in.MediaType, "\r\n") {
		return nil, fault("VALIDATION", "Use a safe name, media type, and content up to 1 MiB.")
	}
	content, err := base64.StdEncoding.Strict().DecodeString(in.Content)
	if err != nil || len(content) == 0 || len(content) > maxDocumentBytes {
		return nil, fault("VALIDATION", "Document content must be base64-encoded and at most 1 MiB.")
	}
	if in.MediaType == "" {
		in.MediaType = "application/octet-stream"
	}
	if utf8.Valid(content) && sanitizeMemory(string(content)) != string(content) {
		return nil, fault("VALIDATION", "Remove recognizable credentials before uploading the document.")
	}
	return content, nil
}

func (p hubContentProtection) insertDocumentRevision(ctx context.Context, tx *sql.Tx, meta DocumentMeta, content []byte) error {
	if p.needsDocumentCleanup {
		return errors.New("the Hub requires document encryption migration before accepting writes")
	}
	if err := p.recordActiveKey(ctx, tx); err != nil {
		return err
	}
	ciphertext, err := p.sealDocument(meta.DocumentRef, content)
	if err != nil {
		return err
	}
	meta.Size = len(content)
	return sqlite.InsertDocumentRevision(ctx, tx, meta, ciphertext)
}

func (s *Store) ListDocuments(ctx context.Context, actor Actor, scope DocumentScope) ([]DocumentMeta, error) {
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	if err := projectAccess(actor, scope.Project); err != nil {
		return nil, err
	}
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) ([]DocumentMeta, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, scope.Project); err != nil {
			return nil, err
		}
		scope, err := s.documentScope(ctx, tx, scope)
		if err != nil {
			return nil, err
		}
		return sqlite.ListDocumentMetadata(ctx, tx, scope, false)
	})
}

func (s *Store) GetDocument(ctx context.Context, actor Actor, ref DocumentRef) (Document, error) {
	if err := projectAccess(actor, ref.Project); err != nil {
		return Document{}, err
	}
	ctx = storage.WithDocumentCredentialOperation(ctx, ref, storage.CredentialDocumentRead)
	return inTxOptions(ctx, s.db, &sql.TxOptions{ReadOnly: true}, func(tx *sql.Tx) (Document, error) {
		if err := s.authorizeReadProjectTx(ctx, tx, actor, ref.Project); err != nil {
			return Document{}, err
		}
		scope, err := s.documentScope(ctx, tx, ref.DocumentScope)
		if err != nil {
			return Document{}, err
		}
		ref.DocumentScope = scope
		row, err := sqlite.ReadDocumentRevision(ctx, tx, ref)
		if errors.Is(err, sql.ErrNoRows) {
			return Document{}, fault("NOT_FOUND", "Document not found.")
		}
		if err != nil {
			return Document{}, err
		}
		protection, err := s.readContentProtection(ctx, tx)
		if err != nil {
			return Document{}, err
		}
		content, err := protection.openDocument(row.DocumentRef, row.Ciphertext, row.Size)
		if err != nil {
			return Document{}, err
		}
		return Document{DocumentMeta: row.DocumentMeta, Content: content}, nil
	})
}
