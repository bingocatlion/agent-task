// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"crypto/sha256"
	"encoding/hex"
)

type PendingTask struct {
	TaskID             string          `json:"task_id"`
	Key                string          `json:"key"`
	Fingerprint        string          `json:"fingerprint"`
	SubmissionRevision int             `json:"submission_revision,omitempty"`
	Source             *TaskPlanSource `json:"source,omitempty"`
}

type SyncInput struct {
	Project        string                  `json:"project"`
	Change         string                  `json:"change"`
	Tasks          []PendingTask           `json:"tasks"`
	ConfirmationID string                  `json:"confirmation_id,omitempty"`
	FileSHA256     string                  `json:"file_sha256,omitempty"`
	Mismatches     []TaskWritebackMismatch `json:"mismatches,omitempty"`
	RepositoryID   string                  `json:"repository_id,omitempty"`
	SourcePath     string                  `json:"source_path,omitempty"`
}

// SQLiteWritebackFingerprint binds the outcome to the original encoded report.
func SQLiteWritebackFingerprint(outcome string, payload []byte) string {
	digest := sha256.New()
	_, _ = digest.Write([]byte(outcome + "\x00"))
	_, _ = digest.Write(payload)
	return hex.EncodeToString(digest.Sum(nil))
}

func (in SyncInput) WritebackReport(access TaskWritebackAccess, outcome string) TaskWritebackReport {
	report := TaskWritebackReport{TaskWritebackAccess: access, ConfirmationID: in.ConfirmationID, FileSHA256: in.FileSHA256,
		RepositoryID: in.RepositoryID, Path: in.SourcePath, Outcome: outcome, Mismatches: in.Mismatches,
		Tasks: make([]ApprovedTask, 0, len(in.Tasks))}
	for _, task := range in.Tasks {
		report.Tasks = append(report.Tasks, ApprovedTask{TaskID: task.TaskID, SpecKey: task.Key,
			Fingerprint: task.Fingerprint, Revision: int64(task.SubmissionRevision), Source: task.Source})
	}
	return report
}

func PendingChecklistTasks(items []ApprovedTask) []PendingTask {
	pending := make([]PendingTask, 0, len(items))
	for _, task := range items {
		pending = append(pending, PendingTask{TaskID: task.TaskID, Key: task.SpecKey, Fingerprint: task.Fingerprint,
			SubmissionRevision: int(task.Revision), Source: task.Source})
	}
	return pending
}

func (report TaskWritebackReport) SyncInput() SyncInput {
	return SyncInput{Project: report.Project, Change: report.Change, Tasks: PendingChecklistTasks(report.Tasks),
		ConfirmationID: report.ConfirmationID, FileSHA256: report.FileSHA256, Mismatches: report.Mismatches,
		RepositoryID: report.RepositoryID, SourcePath: report.Path}
}

// ValidateTaskWritebackReport checks the shared confirmation envelope.
func ValidateTaskWritebackReport(in TaskWritebackReport) error {
	if !ValidRuntimeIdentifier(in.Tenant) || !ValidRuntimeIdentifier(in.Project) || !ValidRuntimeIdentifier(in.Change) || !ValidRuntimeIdentifier(in.ConfirmationID) ||
		!ValidSHA256(in.FileSHA256) || len(in.Tasks) == 0 || len(in.Tasks) > 2000 ||
		(in.Outcome != "confirmed" && in.Outcome != "conflict") {
		return planFault("VALIDATION", "Supply a project, change, confirmation ID, file SHA-256 and approved tasks.")
	}
	seen := make(map[string]bool, len(in.Tasks))
	for _, item := range in.Tasks {
		if !ValidRuntimeIdentifier(item.TaskID) || !ValidRuntimeIdentifier(item.SpecKey) ||
			!ValidSHA256(item.Fingerprint) || item.Revision <= 0 || seen[item.TaskID] {
			return planFault("VALIDATION", "Confirm each approved task and its submission revision once.")
		}
		seen[item.TaskID] = true
	}
	for _, item := range in.Mismatches {
		missing := item.Reason == "missing" && item.Line == 0 && item.ObservedFingerprint == ""
		edited := item.Reason == "edited" && item.Line > 0 && ValidSHA256(item.ObservedFingerprint)
		if in.Outcome != "conflict" || !seen[item.TaskID] || (!missing && !edited) {
			return planFault("VALIDATION", "Report one valid mismatch for each conflicted task.")
		}
		delete(seen, item.TaskID)
	}
	return nil
}
