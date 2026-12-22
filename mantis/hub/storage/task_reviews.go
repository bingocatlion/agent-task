// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

const (
	DefaultTaskPreference = 60 * time.Minute
	MaxReviewBatchSize    = 100
)

type ReviewRequest struct {
	Project          string `json:"project"`
	TaskID           string `json:"task_id"`
	Verdict          string `json:"verdict"`
	Note             string `json:"note,omitempty"`
	ExpectedRevision *int   `json:"expected_submission_revision,omitempty"`
	RequestID        string `json:"review_request_id,omitempty"`
}

type TaskReview struct {
	TaskAccess
	Verdict   string
	Note      string
	Revision  int64
	RequestID string
}

// ReceiptFingerprint keeps the native PostgreSQL review request stable across a return.
func (in TaskReview) ReceiptFingerprint() (string, error) {
	payload, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

type TaskReviewResult struct {
	TaskID           string
	Status           string
	Version          int64
	Revision         int64
	Task             *RuntimeTask    `json:"task,omitempty"`
	ImportedResponse json.RawMessage `json:"-"`
}

type TaskReviewItem struct {
	TaskID    string
	Verdict   string
	Note      string
	Revision  int64
	RequestID string
}

type TaskReviewBatch struct {
	ProjectKey
	Credential string `json:"-"`
	Items      []TaskReviewItem
}

type TaskReviewItemResult struct {
	TaskID   string
	Decision *TaskReviewResult
	Error    *TaskClaimError
}

type TaskPlanSource struct {
	RepositoryID string `json:"repository_id"`
	Remote       string `json:"remote"`
	Path         string `json:"path"`
	SourceSHA256 string `json:"source_sha256"`
}

type ApprovedTask struct {
	TaskID      string
	SpecKey     string
	Fingerprint string
	Revision    int64
	Source      *TaskPlanSource
}

type TaskWritebackAccess struct {
	ProjectKey
	Change     string
	Credential string `json:"-"`
}

func (access TaskWritebackAccess) ReceiptKey(id string) CommandKey {
	return CommandKey{Project: access.Project, Principal: "@project", Kind: "writeback:" + access.Change, RequestID: id}
}

type TaskWritebackMismatch struct {
	TaskID              string `json:"task_id"`
	Reason              string `json:"reason"`
	Line                int    `json:"line,omitempty"`
	ObservedFingerprint string `json:"observed_fingerprint,omitempty"`
}

type TaskWritebackReport struct {
	TaskWritebackAccess
	ConfirmationID string
	FileSHA256     string
	RepositoryID   string
	Path           string
	Tasks          []ApprovedTask
	Mismatches     []TaskWritebackMismatch
	Outcome        string
}

type TaskWritebackReceipt struct {
	Acknowledged int
	Outcome      string
	FileSHA256   string
	RecordedAt   time.Time
}

type TaskWritebackRecord struct {
	Receipt           TaskWritebackReceipt
	Report            TaskWritebackReport
	SQLiteFingerprint bool `json:",omitempty"`
}

const MaxPendingReviewPageSize = 100

// PendingTaskReview is the minimal review queue entry for one current submission.
type PendingTaskReview struct {
	Project  string `json:"project"`
	TaskID   string `json:"task_id"`
	Title    string `json:"title"`
	Revision int64  `json:"submission_revision"`
}

type PendingTaskReviewQuery struct {
	ProjectKey
	Credential string
	Principal  string
	AfterTask  string
	PageSize   int
}

func (in PendingTaskReviewQuery) ValidPage() bool {
	return in.PageSize > 0 && in.PageSize <= MaxPendingReviewPageSize &&
		(in.AfterTask == "" || ValidRuntimeIdentifier(in.AfterTask))
}

type TaskReviews interface {
	PendingReviews(context.Context, PendingTaskReviewQuery) ([]PendingTaskReview, error)
	Review(context.Context, TaskReview) (TaskReviewResult, error)
	ReviewBatch(context.Context, TaskReviewBatch) ([]TaskReviewItemResult, error)
	PendingWriteback(context.Context, TaskWritebackAccess) ([]ApprovedTask, error)
	RecordWriteback(context.Context, TaskWritebackReport) (TaskWritebackReceipt, error)
	ReadWritebackReceipt(context.Context, TaskWritebackAccess, string) (TaskWritebackRecord, error)
}
