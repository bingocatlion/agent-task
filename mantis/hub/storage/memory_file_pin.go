// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
)

const (
	MemoryFilePinKind  = "memory-file-pin-write"
	MemoryFilePinEvent = "memory_file_pin_changed"
)

// MemoryFilePin identifies one workspace revision and its retention protection.
type MemoryFilePin struct {
	MemoryFileRef
	Pinned    *bool  `json:"pinned"`
	RequestID string `json:"request_id,omitempty"`
}

// Status is the protection state to record in the audit event.
func (in MemoryFilePin) Status() string {
	if *in.Pinned {
		return "pinned"
	}
	return "unpinned"
}

// Record returns the first acknowledgment after the current Owner authenticates.
// A replay checks the request binding and leaves current protection unchanged.
func (in MemoryFilePin) Record(ctx context.Context, receipts ReceiptWriter, change func() error) (MemoryFilePin, error) {
	key := CommandKey{Kind: MemoryFilePinKind, Project: in.Project, Principal: "@owner", RequestID: in.RequestID}
	in.RequestID = ""
	if !in.valid() || (key.RequestID != "" && !ValidRuntimeIdentifier(key.RequestID)) {
		return MemoryFilePin{}, &TaskClaimError{Code: "VALIDATION", Message: "Supply an exact workspace file version, pinned flag and valid request ID if used."}
	}
	apply := func() (MemoryFilePin, error) {
		if err := change(); err != nil {
			return MemoryFilePin{}, err
		}
		return in, nil
	}
	if key.RequestID == "" {
		return apply()
	}
	return recordCommandReceipt(ctx, key, receipts, in, ValidateMemoryFilePinReceipt, apply)
}

func (in MemoryFilePin) valid() bool {
	return ValidRuntimeIdentifier(in.Project) && ValidRuntimeIdentifier(in.Machine) && in.ValidPath() && in.Version > 0 && in.Pinned != nil
}

// ValidateMemoryFilePinReceipt verifies migrated acknowledgments independently of current pins.
func ValidateMemoryFilePinReceipt(key CommandKey, receipt Receipt) error {
	invalid := errors.New("invalid memory file pin receipt")
	if key.Kind != MemoryFilePinKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.RequestID) || receipt.CredentialFingerprint != "" {
		return invalid
	}
	var in MemoryFilePin
	if err := json.Unmarshal(receipt.Body, &in); err != nil || in.Project != key.Project || in.RequestID != "" || !in.valid() {
		return invalid
	}
	data, err := json.Marshal(in)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(data)
	if receipt.Fingerprint != hex.EncodeToString(digest[:]) {
		return invalid
	}
	return nil
}
