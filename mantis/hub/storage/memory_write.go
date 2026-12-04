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

type memoryWriteReceipt struct {
	Version int       `json:"version"`
	Author  string    `json:"author"`
	Created time.Time `json:"created_at"`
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
		var meta memoryWriteReceipt
		if err := json.Unmarshal(prior.Body, &meta); err != nil {
			return RuntimeMemoryRecord{}, err
		}
		if meta.Version <= 0 {
			return RuntimeMemoryRecord{}, errors.New("invalid memory receipt revision")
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
	body, err := json.Marshal(memoryWriteReceipt{Version: out.Version, Author: out.Author, Created: out.Created})
	if err != nil {
		return RuntimeMemoryRecord{}, err
	}
	if err := receipts.Save(ctx, key, Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
		return RuntimeMemoryRecord{}, err
	}
	return out, nil
}
