// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	TaskRecoveryLifetime   = 2 * time.Minute
	TaskRecoveryPrefix     = "recovery_"
	TaskProgressInterval   = 10 * time.Minute
	TaskProgressLimit      = 500
	ResumeContextNoteLimit = 16
)

type TaskAccess struct {
	ProjectKey
	TaskID     string
	Credential string `json:"-"`
}

type ActiveTaskLease struct {
	TaskAccess
	LeaseGeneration int64
	ClaimToken      string `json:"-"`
}

type TaskSnapshot struct {
	NextStep  string   `json:"next_step"`
	Summary   string   `json:"summary,omitempty"`
	Repo      string   `json:"repo,omitempty"`
	Branch    string   `json:"branch,omitempty"`
	Commit    string   `json:"commit,omitempty"`
	Artifacts []string `json:"artifacts,omitempty"`
}

// TaskCheckpointCommand identifies a durable receipt for saving a checkpoint.
const TaskCheckpointCommand = "save-checkpoint"

// PostgresCheckpointReceiptKind preserves the source request digest across a storage return.
const PostgresCheckpointReceiptKind = "postgres-save-checkpoint"

type RuntimeTaskCheckpoint struct {
	ActiveTaskLease
	Snapshot               TaskSnapshot
	RequestID, InputSHA256 string
}

// LeaseReceiptFingerprint includes the claim credential without persisting its secret.
func (in RuntimeTaskCheckpoint) LeaseReceiptFingerprint() (string, error) {
	claim := sha256.Sum256([]byte(in.ClaimToken))
	body, err := json.Marshal(struct {
		RuntimeTaskCheckpoint
		ClaimDigest string
	}{in, hex.EncodeToString(claim[:])})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}

type TaskCheckpoint struct {
	Version  int64        `json:"version,omitempty"`
	Author   string       `json:"author"`
	Snapshot TaskSnapshot `json:"snapshot"`
	SavedAt  time.Time    `json:"saved_at"`
}

type TaskCheckpointSummary struct {
	Version int64
	Author  string
	SavedAt time.Time
	Branch  string
	Commit  string
}

type TaskHeartbeat struct {
	ActiveTaskLease
	Machine  string
	Model    string
	Progress string
}

// TaskHeartbeatCommand identifies the receipt for an explicit keyed heartbeat.
const TaskHeartbeatCommand = "heartbeat-task"

type RuntimeTaskHeartbeat struct {
	TaskHeartbeat
	RequestID, InputSHA256 string
}

type TaskRecoveryTicket struct {
	Token     string
	ExpiresAt time.Time
}

type TaskHandoff struct {
	ActiveTaskLease
	ToStatus          string
	Note              string
	Snapshot          *TaskSnapshot
	ClaimNext         bool
	RequestID         string
	SQLiteInputSHA256 string `json:"-"`
}

// ReceiptFingerprint preserves the original PostgreSQL handoff request identity.
func (in TaskHandoff) ReceiptFingerprint() (string, error) {
	claim := sha256.Sum256([]byte(in.ClaimToken))
	payload, err := json.Marshal(struct {
		TaskHandoff
		ClaimDigest string
	}{in, hex.EncodeToString(claim[:])})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

type TaskHandoffResult struct {
	TaskID             string
	Status             string
	Version            int64
	SubmissionRevision int64 `json:",omitempty"`
	Checkpoint         *TaskCheckpoint
	Next               *TaskLease
	NextLeaseLost      bool
	ImportedResponse   json.RawMessage `json:"-"`
}

type RuntimeTaskRelease struct {
	ActiveTaskLease
	ExpectedVersion                int64
	RequestID, Reason, InputSHA256 string
}

// TaskNoteCommand identifies a durable receipt for one explicit note.
const TaskNoteCommand = "add-task-note"

type RuntimeTaskNoteInput struct {
	ActiveTaskLease
	Kind, Body             string
	RequestID, InputSHA256 string
}

// RuntimeHeartbeatDetail optionally reads a task view inside its renewal transaction.
type RuntimeHeartbeatDetail interface {
	HeartbeatTaskDetail(context.Context, TaskHeartbeat) (RuntimeTask, error)
}

// RuntimeCheckpointDetail optionally reads the authorized task view after saving a checkpoint.
type RuntimeCheckpointDetail interface {
	SaveCheckpointAndReadTask(context.Context, ActiveTaskLease, TaskSnapshot) (RuntimeTask, *TaskLease, error)
}

// TaskLeases defines the atomic storage operations for claimed work.
type TaskLeases interface {
	Heartbeat(context.Context, TaskHeartbeat) (*TaskLease, error)
	SaveCheckpoint(context.Context, ActiveTaskLease, TaskSnapshot) (*TaskLease, error)
	PrepareResume(context.Context, TaskAccess, int64) (TaskRecoveryTicket, error)
	PrepareResumeWithReceipt(context.Context, TaskRecoveryPreparation) (TaskRecoveryTicket, error)
	Resume(context.Context, TaskAccess, string) (*TaskLease, error)
	Handoff(context.Context, TaskHandoff) (TaskHandoffResult, error)
}

// EncodeTaskCheckpoint validates and encodes a checkpoint shared by native adapters.
func EncodeTaskCheckpoint(snapshot TaskSnapshot) ([]byte, error) {
	if !ValidTaskText(snapshot.NextStep, snapshot.Summary, snapshot.Repo, snapshot.Branch, snapshot.Commit) ||
		!ValidTaskText(snapshot.Artifacts...) || strings.TrimSpace(snapshot.NextStep) == "" {
		return nil, &TaskClaimError{Code: "VALIDATION", Message: "Snapshot must contain a valid next step and text fields."}
	}
	content, err := json.Marshal(snapshot)
	if len(content) > 64*1024 {
		return nil, &TaskClaimError{Code: "VALIDATION", Message: "Snapshot exceeds 64 KiB."}
	}
	return content, err
}

// ValidTaskText checks that storage text has a well-formed encoding.
func ValidTaskText(fields ...string) bool {
	for _, field := range fields {
		if !utf8.ValidString(field) || strings.ContainsRune(field, 0) {
			return false
		}
	}
	return true
}
