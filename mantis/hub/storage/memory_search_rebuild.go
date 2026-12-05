// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"encoding/json"
	"errors"
)

const (
	MemorySearchRebuildKind  = "memory-search-rebuild"
	MemorySearchRebuiltEvent = "memory_search_rebuilt"
)

// MemorySearchRebuild names the project projection to rebuild. A stable request
// ID returns the original report, even when later mutations changed the index.
type MemorySearchRebuild struct {
	Project   string `json:"project"`
	RequestID string `json:"request_id,omitempty"`
}

// RuntimeMemorySearchRebuildReceipts extends index maintenance with stable replies.
type RuntimeMemorySearchRebuildReceipts interface {
	RebuildRuntimeMemorySearchWithReceipt(context.Context, ProjectKey, string, string) (MemorySearchIndexReport, error)
}

func (in MemorySearchRebuild) Record(ctx context.Context, receipts ReceiptWriter, rebuild func() (MemorySearchIndexReport, error)) (MemorySearchIndexReport, error) {
	if in.RequestID == "" {
		return rebuild()
	}
	if !ValidRuntimeIdentifier(in.RequestID) || !ValidRuntimeIdentifier(in.Project) {
		return MemorySearchIndexReport{}, &TaskClaimError{Code: "VALIDATION", Message: "Supply a valid project and request ID."}
	}
	key := CommandKey{Project: in.Project, Principal: "@owner", Kind: MemorySearchRebuildKind, RequestID: in.RequestID}
	return recordCommandReceipt(ctx, key, receipts, in.Project, ValidateMemorySearchRebuildReceipt, rebuild)
}

func ValidateMemorySearchRebuildReceipt(key CommandKey, receipt Receipt) error {
	if key.Kind != MemorySearchRebuildKind || key.Principal != "@owner" || !ValidRuntimeIdentifier(key.Project) ||
		!ValidRuntimeIdentifier(key.RequestID) || !ValidSHA256(receipt.Fingerprint) || receipt.CredentialFingerprint != "" {
		return errors.New("invalid memory search rebuild receipt coordinates")
	}
	var report struct {
		Project    string `json:"project"`
		Generation *int64 `json:"generation"`
		Indexed    *int   `json:"indexed"`
	}
	if err := json.Unmarshal(receipt.Body, &report); err != nil || report.Project != key.Project ||
		report.Generation == nil || *report.Generation < 0 || report.Indexed == nil || *report.Indexed < 0 {
		return errors.New("invalid memory search rebuild report")
	}
	return nil
}
