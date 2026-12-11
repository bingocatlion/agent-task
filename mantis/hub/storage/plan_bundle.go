// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"mantis.local/mantis/repoidentity"
)

const (
	MaxPlanBundleFiles       = 256
	MaxInlinePlanBundleBytes = 2 << 20
	MaxPlanBundleBytes       = 32 << 20
	MaxPlanFileBytes         = 1 << 20
)

// PlanBundleInput supplies the exact project-scoped files inspected for import.
type PlanBundleInput struct {
	MVPStage     *MVPStage           `json:"mvp_stage,omitempty"`
	Project      string              `json:"project"`
	Change       string              `json:"change"`
	Goal         string              `json:"goal,omitempty"`
	RepositoryID string              `json:"repository_id,omitempty"`
	SourceCommit string              `json:"source_commit,omitempty"`
	Sequential   bool                `json:"sequential,omitempty"`
	Dependencies map[string][]string `json:"dependencies,omitempty"`
	Files        map[string]string   `json:"files"`
	RequestID    string              `json:"request_id,omitempty"`
}

// ImportFile describes the bytes and document name published for an entry.
type ImportFile struct {
	Path     string `json:"path"`
	Document string `json:"document"`
	SHA256   string `json:"sha256"`
}

// ImportTaskDiff shows each original checklist line and its planned action.
type ImportTaskDiff struct {
	Key    string `json:"key"`
	Line   int    `json:"line"`
	Action string `json:"action"`
	Title  string `json:"title"`
}

// PlanImportPreview is an immutable capability to apply an inspected proposal.
type PlanImportPreview struct {
	ImportID            string           `json:"import_id"`
	ManifestSHA256      string           `json:"manifest_sha256"`
	ExpectedPlanVersion int64            `json:"expected_plan_version"`
	Files               []ImportFile     `json:"files"`
	Tasks               []ImportTaskDiff `json:"tasks"`
}

type PlanStageFileProof struct {
	SHA256 string `json:"sha256"`
	Size   int    `json:"size"`
}

type PlanStageInput struct {
	Bundle     PlanBundleInput               `json:"bundle"`
	FileProofs map[string]PlanStageFileProof `json:"file_proofs"`
	RequestID  string                        `json:"request_id,omitempty"`
}

type PlanStage struct {
	StageID string `json:"stage_id"`
}

type PlanStageRef struct {
	Project string `json:"project"`
	Change  string `json:"change"`
	StageID string `json:"stage_id"`
}

type CompilePlanBundle func(PlanBundleInput) (RuntimePlanImport, []ImportFile, []ImportTaskDiff, error)

// ApplyPlanBundleInput binds an apply request to a scoped preview.
type ApplyPlanBundleInput struct {
	Project             string `json:"project"`
	Change              string `json:"change"`
	ImportID            string `json:"import_id"`
	ManifestSHA256      string `json:"manifest_sha256"`
	ExpectedPlanVersion *int64 `json:"expected_plan_version"`
}

// CheckPublicationBinding distinguishes misuse of a committed receipt from a
// mismatched unpublished preview that can still be reported for review.
func (in ApplyPlanBundleInput) CheckPublicationBinding(digest string, version int64, published bool) error {
	if in.ExpectedPlanVersion == nil || *in.ExpectedPlanVersion < 0 {
		return planFault("VALIDATION", "Supply the inspected plan version.")
	}
	if digest == in.ManifestSHA256 && version == *in.ExpectedPlanVersion {
		return nil
	}
	if published {
		return errReceiptParameterConflict
	}
	return planFault("CONFLICT", "Preview fingerprint or inspected plan version changed.")
}

type PlanImportHistoryInput struct {
	Project string `json:"project"`
	Change  string `json:"change"`
}

type PlanImportHistoryEntry struct {
	ImportID            string    `json:"import_id"`
	ManifestSHA256      string    `json:"manifest_sha256"`
	ExpectedPlanVersion int64     `json:"expected_plan_version"`
	PublishedVersion    int64     `json:"published_version,omitempty"`
	RepositoryID        string    `json:"repository_id,omitempty"`
	SourceCommit        string    `json:"source_commit,omitempty"`
	CreatedAt           time.Time `json:"created_at"`
}

type PlanImportConflict struct {
	ID       string    `json:"id"`
	Phase    string    `json:"phase"`
	SourceID string    `json:"source_id,omitempty"`
	Code     string    `json:"code"`
	Message  string    `json:"message"`
	LastSeen time.Time `json:"last_seen"`
}

type ReviewPlanImportConflictInput struct {
	PlanImportHistoryInput
	ID        string `json:"id"`
	RequestID string `json:"request_id,omitempty"`
}

const PlanConflictMessageDomain = "plan-conflict-message/v1"

func PlanConflictMessageBinding(change, id, phase, source, code string) ([]byte, error) {
	return json.Marshal([]string{PlanConflictMessageDomain, change, id, phase, source, code})
}

type RuntimePlanPublication struct {
	ImportID         string
	PlanVersion      int64
	Tasks            []RuntimeTask
	Documents        []DocumentMeta
	ImportedResponse json.RawMessage `json:"imported_response,omitempty"`
}

func SQLitePlanContentBinding(kind, id, path string) ([]byte, error) {
	return json.Marshal([]string{"plan-content/v1", kind, id, path})
}

// ValidatePlanStage checks the common upload manifest before a backend can persist it.
func ValidatePlanStage(in PlanStageInput) error {
	if !ValidRuntimeIdentifier(in.Bundle.Change) || len(in.Bundle.Files) != 0 || len(in.Bundle.Goal) > 4096 ||
		!ValidPlanGitRevision(in.Bundle.SourceCommit) || (in.Bundle.RepositoryID != "" && !ValidRuntimeIdentifier(in.Bundle.RepositoryID)) ||
		len(in.FileProofs) == 0 || len(in.FileProofs) > MaxPlanBundleFiles {
		return planFault("VALIDATION", "Supply a valid change, its import options and an OpenSpec file manifest.")
	}
	if _, exists := in.FileProofs["tasks.md"]; !exists {
		return planFault("VALIDATION", "The OpenSpec manifest must declare tasks.md.")
	}
	var size int
	for path, proof := range in.FileProofs {
		if PlanBundleDocumentName(path) == "" || proof.Size < 0 || proof.Size > MaxPlanFileBytes ||
			!ValidSHA256(proof.SHA256) || proof.SHA256 != strings.ToLower(proof.SHA256) {
			return planFault("VALIDATION", "Each OpenSpec file needs a supported path, size and SHA-256.")
		}
		size += len(path) + proof.Size
	}
	if size > MaxPlanBundleBytes {
		return planFault("TOO_LARGE", "OpenSpec bundle exceeds 32 MiB.")
	}
	return nil
}

func ValidPlanGitRevision(revision string) bool {
	if revision == "" {
		return true
	}
	if len(revision) != 40 && len(revision) != 64 {
		return false
	}
	_, err := hex.DecodeString(revision)
	return err == nil
}

// PlanBundleDocumentName gives a nested spec a stable document name.
func PlanBundleDocumentName(path string) string {
	switch path {
	case "tasks.md", "proposal.md", "design.md", "metadata.json":
		return path
	}
	if repoidentity.OpenSpecRoot(path) && strings.HasPrefix(path, "specs/") && strings.HasSuffix(path, "/spec.md") {
		digest := sha256.Sum256([]byte(path))
		return "spec-" + hex.EncodeToString(digest[:]) + ".md"
	}
	return ""
}
