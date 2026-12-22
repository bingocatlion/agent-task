package hub

import (
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
	"mantis.local/mantis/hub/storage/sqlite"
	"mantis.local/mantis/openspecfile/codec"
)

type Fault struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *Fault) Error() string { return e.Code + ": " + e.Message }

func fault(code, message string) error { return &Fault{code, message} }

func PublicFault(err error) *Fault {
	var e *Fault
	if errors.As(err, &e) {
		return e
	}
	var command *storage.TaskClaimError
	if errors.As(err, &command) {
		return &Fault{Code: command.Code, Message: command.Message}
	}
	if sqlite.IsCutoverWriteBlocked(err) || errors.Is(err, scylladb.ErrTenantWriteFrozen) {
		return &Fault{"STORAGE_FROZEN", "The Hub source database is frozen for cutover."}
	}
	if errors.Is(err, scylladb.ErrCommitUnknown) {
		return &Fault{"COMMIT_UNKNOWN", "The Hub could not confirm the commit. Reuse the original request ID when retrying."}
	}
	if errors.Is(err, scylladb.ErrCollectionActive) || errors.Is(err, scylladb.ErrHeadChanged) {
		return &Fault{"CONFLICT", "The tenant changed or is being maintained. Retry the request."}
	}
	return &Fault{"INTERNAL", "The Hub could not complete the request."}
}

type Actor struct {
	ID                 string `json:"agent_id"`
	Project            string `json:"project,omitempty"`
	Name               string `json:"name"`
	Owner              bool   `json:"owner"`
	Reviewer           bool   `json:"reviewer,omitempty"`
	Scope              string `json:"scope,omitempty"`
	credentialHash     string
	accessChannel      string
	claimReceiptKey    [32]byte
	rotationReceiptKey [32]byte
	runtimeCredential  string
	credentialPolicy   string
	mcpWindow          *mcpWindowParent
}

type Project struct {
	ID        string `json:"id"`
	UnblockOn string `json:"deps_unblock_on"`
	RequestID string `json:"request_id,omitempty"`
}

type AgentInput struct {
	instance  *InstanceRegistration
	Project   string `json:"project"`
	Name      string `json:"name"`
	Scope     string `json:"scope,omitempty"`
	RequestID string `json:"request_id,omitempty"`
}
type IssuedAgent struct {
	Actor
	Token   string    `json:"token"`
	Expires time.Time `json:"expires_at"`
}
type Task struct {
	ReviewedDone       bool              `json:"reviewed_done,omitempty"`
	MVPStage           *storage.MVPStage `json:"mvp_stage,omitempty"`
	ID                 string            `json:"id"`
	Project            string            `json:"project"`
	Change             string            `json:"change"`
	SpecKey            string            `json:"spec_key"`
	Title              string            `json:"title"`
	Status             string            `json:"status"`
	Attempt            int               `json:"attempt"`
	SubmissionRevision int               `json:"submission_revision,omitempty"`
	SpecSyncStatus     string            `json:"spec_sync_status,omitempty"`
	Priority           int               `json:"priority"`
	ClaimedBy          string            `json:"claimed_by,omitempty"`
	LeaseUntil         *time.Time        `json:"lease_until,omitempty"`
	LeaseGeneration    int64             `json:"lease_generation,omitempty"`
	Dependencies       []TaskDependency  `json:"dependencies,omitempty"`
	Version            int64             `json:"version,omitempty"`
	Source             string            `json:"source,omitempty"`
	Description        string            `json:"description,omitempty"`
	Labels             []string          `json:"labels,omitempty"`
	HumanOnly          bool              `json:"human_only,omitempty"`
	ParentTaskID       string            `json:"parent_task_id,omitempty"`
	ChildSummary       *TaskChildSummary `json:"child_summary,omitempty"`
}

type TaskDependency struct {
	ID        string `json:"id"`
	Change    string `json:"change"`
	SpecKey   string `json:"spec_key"`
	Title     string `json:"title"`
	Status    string `json:"status"`
	Satisfied bool   `json:"satisfied"`
}
type Snapshot = storage.TaskSnapshot
type Note struct {
	ID      int64     `json:"id"`
	Author  string    `json:"author"`
	Kind    string    `json:"kind"`
	Body    string    `json:"body"`
	Created time.Time `json:"created_at"`
}
type TaskDetail struct {
	Task
	SnapshotAuthor          string         `json:"snapshot_author,omitempty"`
	Snapshot                *Snapshot      `json:"snapshot,omitempty"`
	Notes                   []Note         `json:"notes"`
	ReviewFeedback          string         `json:"review_feedback,omitempty"`
	Documents               []DocumentMeta `json:"documents,omitempty"`
	WorkspaceRevisionStatus string         `json:"workspace_revision_status,omitempty"`
}
type Claim struct {
	TaskDetail
	Token string `json:"claim_token"`
}
type ClaimInput struct {
	Project   string   `json:"project"` // Project identifier.
	Change    string   `json:"change,omitempty"`
	Labels    []string `json:"labels,omitempty"`
	RequestID string   `json:"request_id,omitempty"`
}

// ClaimTaskInput selects one task in an authorized project.
type ClaimTaskInput struct {
	Project   string `json:"project"`
	TaskID    string `json:"task_id"`
	RequestID string `json:"request_id,omitempty"`
}

type LeaseInput struct {
	Project         string `json:"project"`
	TaskID          string `json:"task_id"`
	ClaimToken      string `json:"claim_token"`
	LeaseGeneration int64  `json:"lease_generation,omitempty"`
}
type SnapshotInput struct {
	LeaseInput
	Snapshot  Snapshot `json:"snapshot"`
	RequestID string   `json:"request_id,omitempty"`
}
type HandoffInput struct {
	LeaseInput
	ToStatus  string    `json:"to_status"`
	Note      string    `json:"note"`
	Snapshot  *Snapshot `json:"snapshot,omitempty"`
	ClaimNext bool      `json:"claim_next,omitempty"`
	RequestID string    `json:"request_id"`
}
type HandoffResult struct {
	Task          TaskDetail `json:"task"`
	Next          *Claim     `json:"next"`
	NextLeaseLost bool       `json:"next_lease_lost,omitempty"`
}
type ReviewInput = storage.ReviewRequest
type ImportEntry = codec.Entry
type ImportInput struct {
	MVPStage         *storage.MVPStage `json:"mvp_stage,omitempty"`
	Project          string            `json:"project"`
	Change           string            `json:"change"`
	Goal             string            `json:"goal,omitempty"`
	Entries          []ImportEntry     `json:"entries"`
	RepositoryID     string            `json:"repository_id,omitempty"`
	SourceSHA256     string            `json:"source_sha256,omitempty"`
	RequestID        string            `json:"request_id,omitempty"`
	allowCrossChange bool
}
type PendingTask = storage.PendingTask
type SyncInput = storage.SyncInput

// WritebackMismatch locates a changed or missing approved entry without
// uploading unsynchronized workspace content.
type WritebackMismatch = storage.TaskWritebackMismatch

// SyncReceipt acknowledges the reported image and approval coordinates.
type SyncReceipt struct {
	Acknowledged   int    `json:"acknowledged"`
	ConfirmationID string `json:"confirmation_id,omitempty"`
	FileSHA256     string `json:"file_sha256,omitempty"`
}
