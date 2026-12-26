// SPDX-License-Identifier: GPL-3.0-only

package issuestore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"

	"agentflow/internal/domain"
	"agentflow/internal/schedulestore"
)

var (
	ErrDispatchAlreadyStarted = errors.New("issue dispatch lane has already started")
	ErrDispatchRerunMissing   = errors.New("issue dispatch lane has no prior run to rerun")
	ErrDispatchBlocked        = errors.New("issue does not allow new execution")
	ErrDispatchSourceChanged  = errors.New("issue changed while preparing its dispatch")
	ErrDispatchPrincipal      = errors.New("issue execution principal changed while preparing its dispatch")
)

// DispatchSource provides the current scoped snapshot and the digest used to
// fence engine preparation against issue edits.
type DispatchSource interface {
	IssueDispatchSource(ctx context.Context, issueID, projectID string) (domain.Issue, string, error)
}

// Dispatches owns publication of Issue->Task->Run as one command.
type Dispatches interface {
	LookupIssueDispatch(context.Context, DispatchIntent) (DispatchResult, error)
	CreateIssueDispatchedRun(context.Context, DispatchCommand, domain.Run) (DispatchResult, error)
	// IssueDispatchRuns returns the current issue's visible runs newest first.
	IssueDispatchRuns(ctx context.Context, issueID, projectID string) ([]domain.Run, error)
}

// DispatchTaskReader exposes current issue Tasks and their frozen project
// scope independently of keyed dispatch acknowledgements.
type DispatchTaskReader interface {
	IssueDispatchTask(ctx context.Context, taskID string) (ScopedTask, bool, error)
	IssueDispatchTasks(ctx context.Context) ([]ScopedTask, error)
}

type ScopedTask struct {
	Task      domain.Task
	ProjectID string
}

// DispatchIntent identifies an authenticated request independently of mutable
// issue, repository and workflow defaults.
type DispatchIntent struct {
	IssueID, ProjectID string
	Key, Fingerprint   string
	Mode               string
	ActorID            int64
}

type DispatchCommand struct {
	DispatchIntent
	SourceDigest    string
	ScheduleJobID   string
	TriggerOrigin   string
	Calendar        *CalendarLease
	ProjectSchedule *schedulestore.ProjectScheduleLease
}

type DispatchResult struct {
	Task    domain.Task
	Run     domain.Run
	Created bool
}

// RunDispatchKey is internal. Its colon is outside the public Run dispatch
// and seal key grammar.
func (intent DispatchIntent) RunDispatchKey() string {
	digest := sha256.Sum256(fmt.Appendf(nil, "%q/%q", intent.IssueID, intent.Key))
	return fmt.Sprintf("issue:%x", digest)
}

// TaskID is stable across retries. Primary and scheduled dispatches share
// their workflow lane, while a rerun uses its own exact intent.
func (intent DispatchIntent) TaskID(workflowID string) string {
	key := fmt.Appendf(nil, "first/%q/%q", intent.IssueID, workflowID)
	if intent.Mode == "rerun" {
		key = fmt.Appendf(nil, "rerun/%q/%q", intent.IssueID, intent.Key)
	}
	return fmt.Sprintf("task-issue-%x", sha256.Sum256(key))
}

// DispatchPrincipal derives the account whose Runner and credentials may be
// used. The requester's separate project-writer grant does not assign it.
func DispatchPrincipal(issue domain.Issue, workflowID string, projectOwnerID int64) int64 {
	if binding, ok := issue.SOPBindingForWorkflow(workflowID); ok && binding.AssigneeUserID > 0 {
		return binding.AssigneeUserID
	}
	if issue.AssigneeUserID > 0 {
		return issue.AssigneeUserID
	}
	return projectOwnerID
}
