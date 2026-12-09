// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"time"

	"mantis.local/mantis/memoryfiles"
)

type MemoryFileRef struct {
	Project     string `json:"project"`
	Machine     string `json:"machine"`
	LogicalPath string `json:"logical_path"`
	Version     int    `json:"version,omitempty"`
}

func (ref MemoryFileRef) Address() MemoryRef {
	return MemoryRef{Project: ref.Project, Scope: "file", Key: ref.Machine + "/" + ref.LogicalPath, Version: ref.Version}
}

func (ref MemoryFileRef) ValidPath() bool {
	return !strings.Contains(ref.Machine, ".") && memoryfiles.Allowed(ref.LogicalPath) && ValidMemoryKey(ref.Address().Key)
}

type MemoryFileHead struct {
	Version int    `json:"version"`
	Digest  string `json:"digest,omitempty"`
	Deleted bool   `json:"deleted,omitempty"`
}

func FileMemoryHead(version, retired int, body string) MemoryFileHead {
	out := MemoryFileHead{Version: version}
	if version > retired {
		digest := sha256.Sum256([]byte(body))
		out.Digest = hex.EncodeToString(digest[:])
	} else if retired != 0 {
		out.Deleted = true
	}
	return out
}

type MemoryFileSyncResult struct {
	State      string         `json:"state"`
	Head       MemoryFileHead `json:"head"`
	ConflictID string         `json:"conflict_id,omitempty"`
}

const MemoryFileSyncKind = "memory-file-sync"

type MemoryFileSyncReceiptQuery struct {
	Project     string `json:"project"`
	RequestID   string `json:"request_id"`
	InputSHA256 string `json:"input_sha256"`
}

type MemoryFileSyncReceipt struct {
	Result *MemoryFileSyncResult `json:"result,omitempty"`
}

func (in MemoryFileSyncReceiptQuery) ValidFor(project string) bool {
	return project == in.Project && ValidRuntimeIdentifier(project) &&
		ValidRuntimeIdentifier(in.RequestID) && ValidSHA256(in.InputSHA256)
}

func (in MemoryFileSyncReceiptQuery) Key(principal string) CommandKey {
	return CommandKey{Project: in.Project, Principal: principal, Kind: MemoryFileSyncKind, RequestID: in.RequestID}
}

func (in MemoryFileSyncReceiptQuery) Read(ctx context.Context, receipts ReceiptWriter, principal string) (MemoryFileSyncReceipt, error) {
	prior, found, err := receipts.Find(ctx, in.Key(principal))
	if err != nil || !found {
		return MemoryFileSyncReceipt{}, err
	}
	if prior.Fingerprint != in.InputSHA256 {
		return MemoryFileSyncReceipt{}, &TaskClaimError{Code: "CONFLICT", Message: "Request ID was already used with different command parameters."}
	}
	var result MemoryFileSyncResult
	if err := json.Unmarshal(prior.Body, &result); err != nil {
		return MemoryFileSyncReceipt{}, err
	}
	return MemoryFileSyncReceipt{Result: &result}, nil
}

type RuntimeMemoryFileSync struct {
	MemoryFileRef
	ExpectedVersion int
	Body            string
	RequestID       string
	Fingerprint     string
}

type RuntimeMemoryFileResolution struct {
	ConflictID      string
	ExpectedVersion int
	ExpectedDeleted bool
	Resolution      string
	Body            string
	RequestID       string
	Fingerprint     string
}

type RuntimeMemoryFileConflict struct {
	MemoryFileRef
	ID                       string
	BaseVersion              int
	ObservedVersion          int
	Base, Observed, Current  *RuntimeMemoryRecord
	Head                     MemoryFileHead
	Incoming, IncomingDigest string
	CreatedBy                string
	CreatedAt                time.Time
	Resolution               string
	ResolvedVersion          int
	ResolvedBy               string
	ResolvedAt               *time.Time
}

type RuntimeMemoryFileConflicts struct {
	Items       []RuntimeMemoryFileConflict
	NextAfterID string
}

func FileMemoryConflictID(ref MemoryFileRef, base, observed int, digest string) string {
	coordinates := strings.Join([]string{ref.Project, ref.Machine, ref.LogicalPath, strconv.Itoa(base), strconv.Itoa(observed), digest}, "\n")
	checksum := sha256.Sum256([]byte(coordinates))
	return "mfc_" + hex.EncodeToString(checksum[:])
}

type MemoryFileRetentionInput struct {
	Project          string `json:"project"`
	FileKeepVersions int    `json:"file_keep_versions,omitempty"`
	FileMaxAgeHours  int    `json:"file_max_age_hours,omitempty"`
	Limit            int    `json:"limit,omitempty"`
	Apply            bool   `json:"apply,omitempty"`
	RequestID        string `json:"request_id,omitempty"`
}

type MemoryFileRetentionReport struct {
	Project      string `json:"project"`
	Applied      bool   `json:"applied"`
	FileVersions int    `json:"file_versions"`
}

type RuntimeKnowledgeRetention struct {
	MemoryFileRetentionInput
	BlobMinAgeHours int
	RequestID       string
}

// Fingerprint identifies a normalized retention policy independently of its request ID.
func (in RuntimeKnowledgeRetention) Fingerprint() (string, error) {
	in.RequestID = ""
	in.MemoryFileRetentionInput.RequestID = ""
	body, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:]), nil
}

type RuntimeKnowledgeRetentionResult struct {
	FileVersions int
	GraphObjects int
}

const KnowledgeRetentionKind = "knowledge-retention"

func KnowledgeRetentionReceiptKey(project, request string) CommandKey {
	return CommandKey{Project: project, Principal: "@owner", Kind: KnowledgeRetentionKind, RequestID: request}
}

// PendingKnowledgeRetentionKind identifies a reserved batch which still needs graph reconciliation.
const PendingKnowledgeRetentionKind = "knowledge-retention-pending"

// PendingKnowledgeRetentionKey ensures at most one unfinished batch per project.
func PendingKnowledgeRetentionKey(project string) CommandKey {
	return CommandKey{Project: project, Principal: "@owner", Kind: PendingKnowledgeRetentionKind, RequestID: "active"}
}
