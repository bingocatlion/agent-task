// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

const (
	issueDispatchReceiptKind = 5
	issueDispatchLaneKind    = 6
	issueDispatchReserved    = "reserved"
	issueDispatchArmed       = "armed"
	issueDispatchPublished   = "published"
	issueDispatchDenied      = "denied"
)

var errIssueDispatchProjectionPending = errors.New("ScyllaDB Issue dispatch publication is still pending")

type scyllaIssueDispatchReceipt struct {
	Intent             issuestore.DispatchIntent   `json:"intent"`
	HeadRevision       int64                       `json:"headRevision"`
	SourceDigest       string                      `json:"sourceDigest"`
	State              string                      `json:"state"`
	Denial             string                      `json:"denial,omitempty"`
	Task               domain.Task                 `json:"task"`
	ImportedGeneration *int64                      `json:"importedGeneration,omitempty"`
	Draft              json.RawMessage             `json:"draft,omitempty"`
	Binding            issueDispatchBinding        `json:"binding"`
	Calendar           *issueCalendarDispatchLink  `json:"calendar,omitempty"`
	WorkflowFence      *issueDispatchWorkflowFence `json:"workflowFence,omitempty"`
	operation          gocql.UUID
}

type issueDispatchBinding struct {
	WorkflowID  string `json:"workflowId,omitempty"`
	Fingerprint string `json:"fingerprint"`
	Rebind      bool   `json:"rebind,omitempty"`
}

func issueBindingFingerprint(issue domain.Issue) (string, error) {
	payload, err := json.Marshal(struct {
		WorkflowID string
		PlaybookID string
		Mode       string
		Bindings   []domain.IssueSOPBinding
	}{issue.WorkflowID, issue.PlaybookID, issue.SOPMode, issue.SOPBindings})
	if err != nil {
		return "", err
	}
	return issueDispatchDigest(payload), nil
}

func (r *IssuesRepo) freezeIssueDispatchBinding(ctx context.Context, issue domain.Issue, workflowID string) (issueDispatchBinding, error) {
	fingerprint, err := issueBindingFingerprint(issue)
	if err != nil {
		return issueDispatchBinding{}, err
	}
	binding := issueDispatchBinding{WorkflowID: issue.WorkflowID, Fingerprint: fingerprint, Rebind: issue.WorkflowID == ""}
	if issue.WorkflowID == "" || issue.WorkflowID == workflowID || len(issue.SOPBindings) > 1 {
		return binding, nil
	}
	lane, found, err := r.readIssueDispatchLane(ctx, issue.ID, issue.WorkflowID)
	if err != nil {
		return issueDispatchBinding{}, err
	}
	if found && lane.ProjectID != issue.ProjectID {
		return issueDispatchBinding{}, errIssueContentInvalid
	}
	imports, err := r.readImportedIssueHistory(ctx, issue.ID, issue.ProjectID)
	if err != nil {
		return issueDispatchBinding{}, err
	}
	binding.Rebind = !found && !imports.started[issue.WorkflowID]
	return binding, nil
}

func issueDispatchDigest(payload []byte) string {
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:])
}

func validIssueDispatchDigest(digest string) bool {
	decoded, err := hex.DecodeString(digest)
	return err == nil && len(decoded) == sha256.Size && hex.EncodeToString(decoded) == digest
}

func validScyllaIssueDispatchIntent(intent issuestore.DispatchIntent) bool {
	if !validProjectID(intent.IssueID) || !validProjectID(intent.ProjectID) || !validIssueDispatchDigest(intent.Fingerprint) || intent.ActorID <= 0 {
		return false
	}
	if intent.Mode == "scheduled" {
		return validIssueCalendarKey(intent.Key)
	}
	return dispatchKeyPattern.MatchString(intent.Key) && (intent.Mode == "primary" || intent.Mode == "rerun")
}

func validIssueCalendarKey(key string) bool {
	digest, ok := strings.CutPrefix(key, "calendar:")
	return ok && validIssueDispatchDigest(digest)
}

func validIssueReservationKey(key string) bool {
	return dispatchKeyPattern.MatchString(key) || validIssueCalendarKey(key)
}

func (receipt scyllaIssueDispatchReceipt) link() issueExecutionLink {
	return issueExecutionLink{IssueID: receipt.Intent.IssueID, ProjectID: receipt.Intent.ProjectID, RunID: receipt.Task.RunID,
		TaskID: receipt.Task.ID, DispatchKey: receipt.Intent.RunDispatchKey(), Fingerprint: receipt.Intent.Fingerprint}
}

func (receipt scyllaIssueDispatchReceipt) draftRun() (domain.Run, error) {
	var run domain.Run
	if len(receipt.Draft) == 0 || len(receipt.Draft) > maxRunGraphBytes || decodeRunGraph(receipt.Draft, &run) != nil ||
		!receipt.matchesRun(run) || run.Status != "queued" {
		return domain.Run{}, errIssueContentInvalid
	}
	return run, nil
}

func (receipt scyllaIssueDispatchReceipt) matchesRun(run domain.Run) bool {
	target := run.ExecutionContext
	return run.ID == receipt.Task.RunID && target.RunID == run.ID && run.WorkflowID == receipt.Task.WorkflowID &&
		target.IssueID == receipt.Intent.IssueID && target.TaskID == receipt.Task.ID && target.ProjectID == receipt.Intent.ProjectID &&
		target.ParentRunID == "" && !run.IsWorkspace()
}

func (receipt scyllaIssueDispatchReceipt) valid() bool {
	if !validScyllaIssueDispatchIntent(receipt.Intent) || !receipt.link().valid() || receipt.HeadRevision < 1 ||
		!validIssueDispatchDigest(receipt.SourceDigest) || !validIssueDispatchDigest(receipt.Binding.Fingerprint) ||
		receipt.Binding.WorkflowID != "" && !validProjectID(receipt.Binding.WorkflowID) ||
		receipt.Task.IssueID != receipt.Intent.IssueID || !validProjectID(receipt.Task.WorkflowID) ||
		receipt.Task.DispatchMode != receipt.Intent.Mode || receipt.Task.Status != "queued" || receipt.Task.CreatedAt.IsZero() ||
		!receipt.validTaskIdentity() || receipt.WorkflowFence != nil && !receipt.WorkflowFence.valid() {
		return false
	}
	if receipt.Intent.Mode == "scheduled" {
		if receipt.Calendar == nil || !receipt.Calendar.valid(receipt.Intent) ||
			receipt.Task.TriggerOrigin != "timer" || receipt.Task.ScheduleJobID != receipt.Calendar.ID.ScheduleID {
			return false
		}
	} else if receipt.Calendar != nil || receipt.Task.TriggerOrigin != "manual" || receipt.Task.ScheduleJobID != "" {
		return false
	}
	switch receipt.State {
	case issueDispatchReserved, issueDispatchArmed:
		return receipt.Denial == "" && len(receipt.Draft) > 0 && len(receipt.Draft) <= maxRunGraphBytes
	case issueDispatchPublished:
		return receipt.Denial == "" && len(receipt.Draft) == 0
	case issueDispatchDenied:
		return issueDispatchDenial(receipt.Denial) != nil && len(receipt.Draft) == 0
	}
	return false
}

func (receipt scyllaIssueDispatchReceipt) validTaskIdentity() bool {
	task := receipt.Task
	if receipt.ImportedGeneration == nil {
		return task.ID == receipt.Intent.TaskID(task.WorkflowID) && task.DispatchGeneration == 0 && task.DispatchReservedAt == nil && task.UpdatedAt.Equal(task.CreatedAt)
	}
	generation := *receipt.ImportedGeneration
	return receipt.Intent.Mode == "primary" && task.ID != "" && generation >= 0 && generation < math.MaxInt64 &&
		task.DispatchGeneration == generation+1 && task.DispatchReservedAt != nil && task.DispatchReservedAt.Equal(task.UpdatedAt) &&
		!task.UpdatedAt.Before(task.CreatedAt)
}

func issueDispatchDenial(reason string) error {
	switch reason {
	case "scope":
		return issuestore.ErrIssueScopeChanged
	case "actor":
		return runstore.ErrRunDispatchForbidden
	case "source":
		return issuestore.ErrDispatchSourceChanged
	case "blocked", "workflow":
		return issuestore.ErrDispatchBlocked
	case "principal":
		return issuestore.ErrDispatchPrincipal
	case "runner":
		return runstore.ErrRunTargetDenied
	case "calendar":
		return issuestore.ErrCalendarLost
	case "started":
		return issuestore.ErrDispatchAlreadyStarted
	}
	return nil
}

func (r *IssuesRepo) IssueDispatchSource(ctx context.Context, issueID, projectID string) (domain.Issue, string, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	row, found, err := r.issueRecord(ctx, issueID, issuePayload)
	if err != nil {
		return domain.Issue{}, "", err
	}
	if !found {
		return domain.Issue{}, "", issuestore.ErrIssueNotFound
	}
	if row.project == "" || row.project != projectID {
		return domain.Issue{}, "", issuestore.ErrIssueScopeChanged
	}
	if err := row.issueWriteError(); err != nil {
		return domain.Issue{}, "", err
	}
	issue, err := row.issue()
	return issue, issueDispatchDigest(row.payload), err
}

func (r *IssuesRepo) readIssueDispatch(ctx context.Context, issueID, key string) (scyllaIssueDispatchReceipt, bool, error) {
	var raw []byte
	var op gocql.UUID
	query := "SELECT payload,operation_id FROM " + r.authority + " WHERE issue_id=? AND kind=? AND entry_id=?"
	err := r.query(ctx, query, issueID, issueDispatchReceiptKind, key).Consistency(gocql.LocalSerial).Scan(&raw, &op)
	if errors.Is(err, gocql.ErrNotFound) {
		return scyllaIssueDispatchReceipt{}, false, nil
	}
	if err != nil {
		return scyllaIssueDispatchReceipt{}, false, err
	}
	receipt, err := decodeScyllaIssueDispatchReceipt(issueID, key, raw, op)
	if err != nil {
		return scyllaIssueDispatchReceipt{}, false, err
	}
	if receipt.ImportedGeneration != nil {
		history, err := r.readImportedIssueHistory(ctx, issueID, receipt.Intent.ProjectID)
		if err != nil {
			return scyllaIssueDispatchReceipt{}, false, err
		}
		if err := history.verifyReceipt(receipt); err != nil {
			return scyllaIssueDispatchReceipt{}, false, err
		}
	}
	return receipt, true, nil
}

func decodeScyllaIssueDispatchReceipt(issueID, key string, raw []byte, op gocql.UUID) (scyllaIssueDispatchReceipt, error) {
	var receipt scyllaIssueDispatchReceipt
	if op == (gocql.UUID{}) || len(raw) > maxRunGraphBytes+16*1024 || json.Unmarshal(raw, &receipt) != nil || !receipt.valid() ||
		receipt.Intent.IssueID != issueID || receipt.Intent.Key != key {
		return scyllaIssueDispatchReceipt{}, errIssueContentInvalid
	}
	receipt.operation = op
	return receipt, nil
}

func (r *IssuesRepo) readIssueDispatchLane(ctx context.Context, issueID, workflowID string) (issueExecutionLink, bool, error) {
	return r.readIssueExecutionLink(ctx, issueID, issueDispatchLaneKind, workflowID)
}

func (r *IssuesRepo) recoverIssueDispatchCommit(ctx context.Context, expected scyllaIssueDispatchReceipt, commitErr error) (bool, error) {
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	stored, found, err := r.readIssueDispatch(proof, expected.Intent.IssueID, expected.Intent.Key)
	if err == nil && found {
		observed, observedErr := json.Marshal(stored)
		wanted, wantedErr := json.Marshal(expected)
		if observedErr == nil && wantedErr == nil && bytes.Equal(observed, wanted) {
			return true, nil
		}
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, commitErr, err)
}
