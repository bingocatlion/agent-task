package hub

import (
	"errors"
	"time"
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
	return &Fault{"INTERNAL", "The Hub could not complete the request."}
}

type Actor struct {
	ID             string `json:"agent_id"`
	Project        string `json:"project,omitempty"`
	Name           string `json:"name"`
	Owner          bool   `json:"owner"`
	Scope          string `json:"scope,omitempty"`
	credentialHash string
}

type Project struct {
	ID        string `json:"id"`
	UnblockOn string `json:"deps_unblock_on"`
}

type AgentInput struct {
	Project string `json:"project"`
	Name    string `json:"name"`
	Scope   string `json:"scope,omitempty"`
}
type IssuedAgent struct {
	Actor
	Token   string    `json:"token"`
	Expires time.Time `json:"expires_at"`
}
type Task struct {
	ID                 string           `json:"id"`
	Project            string           `json:"project"`
	Change             string           `json:"change"`
	SpecKey            string           `json:"spec_key"`
	Title              string           `json:"title"`
	Status             string           `json:"status"`
	Attempt            int              `json:"attempt"`
	SubmissionRevision int              `json:"submission_revision,omitempty"`
	SpecSyncStatus     string           `json:"spec_sync_status,omitempty"`
	Priority           int              `json:"priority"`
	ClaimedBy          string           `json:"claimed_by,omitempty"`
	LeaseUntil         *time.Time       `json:"lease_until,omitempty"`
	Dependencies       []TaskDependency `json:"dependencies,omitempty"`
}

type TaskDependency struct {
	ID        string `json:"id"`
	Change    string `json:"change"`
	SpecKey   string `json:"spec_key"`
	Title     string `json:"title"`
	Status    string `json:"status"`
	Satisfied bool   `json:"satisfied"`
}
type Snapshot struct {
	NextStep  string   `json:"next_step"`
	Summary   string   `json:"summary,omitempty"`
	Repo      string   `json:"repo,omitempty"`
	Branch    string   `json:"branch,omitempty"`
	Commit    string   `json:"commit,omitempty"`
	Artifacts []string `json:"artifacts,omitempty"`
}
type Note struct {
	ID      int64     `json:"id"`
	Author  string    `json:"author"`
	Kind    string    `json:"kind"`
	Body    string    `json:"body"`
	Created time.Time `json:"created_at"`
}
type TaskDetail struct {
	Task
	SnapshotAuthor string         `json:"snapshot_author,omitempty"`
	Snapshot       *Snapshot      `json:"snapshot,omitempty"`
	Notes          []Note         `json:"notes"`
	ReviewFeedback string         `json:"review_feedback,omitempty"`
	Documents      []DocumentMeta `json:"documents,omitempty"`
}
type Claim struct {
	TaskDetail
	Token string `json:"claim_token"`
}
type ClaimInput struct {
	Project string `json:"project"` // Project identifier.
	Change  string `json:"change,omitempty"`
}
type LeaseInput struct {
	Project    string `json:"project"`
	TaskID     string `json:"task_id"`
	ClaimToken string `json:"claim_token"`
}
type SnapshotInput struct {
	LeaseInput
	Snapshot Snapshot `json:"snapshot"`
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
	Task TaskDetail `json:"task"`
	Next *Claim     `json:"next"`
}
type ReviewInput struct {
	Project          string `json:"project"`
	TaskID           string `json:"task_id"`
	Verdict          string `json:"verdict"`
	Note             string `json:"note,omitempty"`
	ExpectedRevision *int   `json:"expected_submission_revision,omitempty"`
	RequestID        string `json:"review_request_id,omitempty"`
}
type ImportEntry struct {
	Key          string   `json:"key"`
	Title        string   `json:"title"`
	Fingerprint  string   `json:"fingerprint"`
	Done         bool     `json:"done"`
	Priority     int      `json:"priority,omitempty"`
	Dependencies []string `json:"depends_on,omitempty"`
}
type ImportInput struct {
	Project string        `json:"project"`
	Change  string        `json:"change"`
	Goal    string        `json:"goal,omitempty"`
	Entries []ImportEntry `json:"entries"`
}
type PendingTask struct {
	TaskID             string `json:"task_id"`
	Key                string `json:"key"`
	Fingerprint        string `json:"fingerprint"`
	SubmissionRevision int    `json:"submission_revision,omitempty"`
}
type SyncInput struct {
	Project string        `json:"project"`
	Change  string        `json:"change"`
	Tasks   []PendingTask `json:"tasks"`
}
