// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"
)

type DocumentScope struct {
	Project string `json:"project"`
	Change  string `json:"change,omitempty"`
	TaskID  string `json:"task_id,omitempty"`
}
type DocumentRef struct {
	DocumentScope
	Name    string `json:"name"`
	Version int    `json:"version,omitempty"`
}
type DocumentMeta struct {
	DocumentRef
	MediaType string    `json:"media_type"`
	Author    string    `json:"author"`
	Created   time.Time `json:"created_at"`
	Size      int       `json:"size"`
}
type Document struct {
	DocumentMeta
	Content []byte `json:"content"`
}

func SQLiteDocumentBinding(ref DocumentRef) ([]byte, error) {
	return json.Marshal([]any{"document-body/v1", ref.Change, ref.TaskID, ref.Name, ref.Version})
}

// RuntimeDocumentDraft carries validated bytes and, for task-scoped writes, the live claim.
type RuntimeDocumentDraft struct {
	DocumentRef
	MediaType  string
	Content    []byte
	ClaimToken string `json:"-"`
	RequestID  string
}

type RuntimeDocuments interface {
	ListRuntimePlanDocuments(context.Context, ProjectKey, string, DocumentScope) ([]DocumentMeta, error)
	ReadRuntimePlanDocument(context.Context, ProjectKey, string, DocumentRef) (Document, error)
	PutRuntimeDocument(context.Context, ProjectKey, string, RuntimeDocumentDraft) (DocumentMeta, error)
}

// DocumentWriteKind identifies portable document metadata receipts.
const DocumentWriteKind = "document-write"

// RecordRevision replays or records the metadata in the authorized write transaction.
// The receipt never holds document content or the claim token.
func (in RuntimeDocumentDraft) RecordRevision(ctx context.Context, receipts ReceiptWriter, principal string, owner bool,
	write func() (DocumentMeta, error)) (DocumentMeta, error) {
	if in.RequestID == "" {
		return write()
	}
	if owner {
		principal = "@owner"
	}
	key := CommandKey{Project: in.Project, Principal: principal, Kind: DocumentWriteKind, RequestID: in.RequestID}
	input, err := json.Marshal([]any{in.DocumentRef, in.MediaType, sha256.Sum256(in.Content), sha256.Sum256([]byte(in.ClaimToken))})
	if err != nil {
		return DocumentMeta{}, err
	}
	digest := sha256.Sum256(input)
	fingerprint := hex.EncodeToString(digest[:])
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return DocumentMeta{}, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return DocumentMeta{}, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		var out DocumentMeta
		if err := json.Unmarshal(prior.Body, &out); err != nil {
			return DocumentMeta{}, err
		}
		if out.Project != in.Project || out.TaskID != in.TaskID || out.Name != in.Name || out.Version <= 0 {
			return DocumentMeta{}, errors.New("document receipt has different coordinates")
		}
		return out, nil
	}
	out, err := write()
	if err != nil {
		return DocumentMeta{}, err
	}
	body, err := json.Marshal(out)
	if err != nil {
		return DocumentMeta{}, err
	}
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
		return DocumentMeta{}, err
	}
	return out, nil
}
