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

// MemoryWriteKind identifies portable receipts for ordinary memory writes.
const MemoryWriteKind = "memory-write"

// MemoryWriteReceipt records the version returned by a keyed write. FileKey
// identifies a workspace revision even after retention removes its contents.
type MemoryWriteReceipt struct {
	Version int       `json:"version"`
	Author  string    `json:"author"`
	Created time.Time `json:"created_at"`
	FileKey string    `json:"file_key,omitempty"`
}

func DecodeMemoryWriteReceipt(body []byte) (MemoryWriteReceipt, error) {
	var meta MemoryWriteReceipt
	if err := json.Unmarshal(body, &meta); err != nil {
		return meta, err
	}
	if meta.Version < 1 || meta.Created.IsZero() || !ValidRuntimeIdentifier(meta.Author) ||
		(meta.FileKey != "" && (!ValidMemoryKey(meta.FileKey) || !ValidTaskText(meta.FileKey))) {
		return meta, errors.New("invalid memory receipt metadata")
	}
	return meta, nil
}

// RecordRevision keeps the receipt with the caller's authorized transaction.
// Replays load the visible encrypted revision so deletion also hides its receipt body.
func (in RuntimeMemoryWrite) RecordRevision(ctx context.Context, receipts ReceiptWriter, principal string, owner bool,
	read func(MemoryRef) (RuntimeMemoryRecord, error), write func() (RuntimeMemoryRecord, error)) (RuntimeMemoryRecord, error) {
	if in.RequestID == "" {
		return write()
	}
	if owner {
		principal = "@owner"
	}
	key := CommandKey{Project: in.Project, Principal: principal, Kind: MemoryWriteKind, RequestID: in.RequestID}
	input, err := json.Marshal([]any{in.MemoryRef, in.ExpectedVersion, sha256.Sum256([]byte(in.Body)), sha256.Sum256([]byte(in.ClaimToken))})
	if err != nil {
		return RuntimeMemoryRecord{}, err
	}
	digest := sha256.Sum256(input)
	fingerprint := hex.EncodeToString(digest[:])
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return RuntimeMemoryRecord{}, err
	}
	if found {
		if prior.Fingerprint != fingerprint {
			return RuntimeMemoryRecord{}, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
		}
		meta, err := DecodeMemoryWriteReceipt(prior.Body)
		if err != nil {
			return RuntimeMemoryRecord{}, err
		}
		if meta.FileKey != "" && (in.Scope != "file" || meta.FileKey != in.Key) {
			return RuntimeMemoryRecord{}, errors.New("memory receipt does not match its file")
		}
		ref := in.MemoryRef
		ref.Version = meta.Version
		out, err := read(ref)
		if err != nil {
			return RuntimeMemoryRecord{}, err
		}
		if out.MemoryRef != ref || out.Body != in.Body {
			return RuntimeMemoryRecord{}, errors.New("memory receipt does not match its stored revision")
		}
		out.Author, out.Created = meta.Author, meta.Created
		return out, nil
	}

	out, err := write()
	if err != nil {
		return RuntimeMemoryRecord{}, err
	}
	meta := MemoryWriteReceipt{Version: out.Version, Author: out.Author, Created: out.Created}
	if in.Scope == "file" {
		meta.FileKey = in.Key
	}
	body, err := json.Marshal(meta)
	if err != nil {
		return RuntimeMemoryRecord{}, err
	}
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
		return RuntimeMemoryRecord{}, err
	}
	return out, nil
}
