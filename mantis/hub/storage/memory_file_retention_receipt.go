// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"errors"
)

// MemoryFileRetentionKind identifies a completed file-only cleanup batch.
const MemoryFileRetentionKind = "memory-file-retention"

// Record commits the batch result with its deletions. Previews remain live reads
// and leave the optional request identifier available for execution.
func (in MemoryFileRetentionInput) Record(ctx context.Context, receipts ReceiptWriter,
	change func() (MemoryFileRetentionReport, error)) (MemoryFileRetentionReport, error) {
	if in.RequestID != "" && !ValidRuntimeIdentifier(in.RequestID) {
		return MemoryFileRetentionReport{}, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid request ID."}
	}
	if !in.Apply || in.RequestID == "" {
		return change()
	}
	key := CommandKey{Kind: MemoryFileRetentionKind, Project: in.Project, Principal: "@owner", RequestID: in.RequestID}
	in.RequestID = ""
	return recordCommandReceipt(ctx, key, receipts, in, ValidateMemoryFileRetentionReceipt, change)
}

// ValidateMemoryFileRetentionReceipt checks a portable applied-batch acknowledgment.
func ValidateMemoryFileRetentionReceipt(key CommandKey, receipt Receipt) error {
	if key.Kind != MemoryFileRetentionKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) ||
		!ValidRuntimeIdentifier(key.RequestID) || !ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return errors.New("invalid file retention receipt coordinates")
	}
	var report struct {
		Project      string `json:"project"`
		Applied      bool   `json:"applied"`
		FileVersions *int   `json:"file_versions"`
	}
	if err := json.Unmarshal(receipt.Body, &report); err != nil || report.Project != key.Project || !report.Applied ||
		report.FileVersions == nil || *report.FileVersions < 0 || *report.FileVersions > 1000 {
		return errors.New("invalid file retention receipt result")
	}
	return nil
}
