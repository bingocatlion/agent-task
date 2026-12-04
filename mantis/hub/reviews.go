package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func (s *Store) Review(ctx context.Context, actor Actor, in ReviewInput) (TaskDetail, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskReview)
	if err := reviewAccess(actor, in.Project); err != nil {
		return TaskDetail{}, err
	}
	if (in.Verdict != "approve" && in.Verdict != "reject") || (in.Verdict == "reject" && !validateNote(in.Note)) || len(in.Note) > 16*1024 {
		return TaskDetail{}, fault("VALIDATION", "Use approve or reject. Rejection requires feedback.")
	}
	if !actor.Owner && in.ExpectedRevision == nil {
		return TaskDetail{}, fault("VALIDATION", "A Reviewer must provide an inspected submission revision and request ID.")
	}
	if in.ExpectedRevision != nil && (*in.ExpectedRevision <= 0 || !validID(in.RequestID)) ||
		in.ExpectedRevision == nil && in.RequestID != "" {
		return TaskDetail{}, fault("VALIDATION", "Supply both a positive submission revision and a valid review request ID.")
	}
	payload, err := json.Marshal(in)
	if err != nil {
		return TaskDetail{}, err
	}
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "review-task", RequestID: in.RequestID}
	replay := func(tx *sql.Tx) (TaskDetail, bool, error) {
		return replayReturnedPostgresReview(ctx, tx, actor, in)
	}
	return executeTaskCommandWithReplay(ctx, s, actor, key, payload, replay, func(tx *sql.Tx, now int64) (TaskDetail, error) {
		task, err := taskInTx(ctx, tx, in.Project, in.TaskID)
		if err != nil {
			return TaskDetail{}, err
		}
		if task.Status != "review" {
			return TaskDetail{}, fault("CONFLICT", "Only tasks awaiting review can be reviewed.")
		}
		selfReview, err := sqlite.TaskSubmittedBy(ctx, tx, task.ID, actor.ID)
		if err != nil {
			return TaskDetail{}, err
		}
		if selfReview {
			return TaskDetail{}, fault("FORBIDDEN", "The submitter cannot review this task.")
		}
		if in.ExpectedRevision != nil && task.SubmissionRevision != *in.ExpectedRevision {
			return TaskDetail{}, fault("CONFLICT", "This submission has changed. Refresh the task before reviewing.")
		}
		if in.ExpectedRevision == nil {
			previousReview, err := sqlite.TaskHasReview(ctx, tx, task.ID)
			if err != nil {
				return TaskDetail{}, err
			}
			if previousReview {
				return TaskDetail{}, fault("CONFLICT", "A resubmission requires its current submission revision.")
			}
		}
		body := in.Note
		if body == "" {
			role := "Reviewer"
			if actor.Owner {
				role = "Owner"
			}
			body = fmt.Sprintf("%s verdict: %s", role, in.Verdict)
		}
		approved := in.Verdict == "approve"
		if err := sqlite.ApplyTaskReview(ctx, tx, sqlite.TaskReviewUpdate{
			Project: in.Project, TaskID: task.ID, SpecKey: task.SpecKey, Actor: actor.ID, Note: body,
			Approved: approved, OpenSpec: task.Source == "openspec", SubmissionRevision: task.SubmissionRevision,
			At: now, PreferenceUntil: now + s.preference.Milliseconds(),
		}); err != nil {
			return TaskDetail{}, err
		}
		return taskInTx(ctx, tx, in.Project, in.TaskID)
	})
}

// ReviewerInput issues a dedicated non-executing identity for one project.
type ReviewerInput struct {
	Project string `json:"project"`
	Name    string `json:"name"`
}

// CreateReviewer is restricted to the Owner. Existing read, write and admin
// Agent credentials do not inherit this role.
func (s *Store) CreateReviewer(ctx context.Context, actor Actor, in ReviewerInput) (IssuedAgent, error) {
	if err := ownerOnly(actor); err != nil {
		return IssuedAgent{}, err
	}
	if err := projectAccess(actor, in.Project); err != nil {
		return IssuedAgent{}, err
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (IssuedAgent, error) {
		return s.issueInTx(ctx, tx, AgentInput{Project: in.Project, Name: in.Name, Scope: "read"}, true)
	})
}

// reviewAccess separates project review authority from execution scope.
func reviewAccess(actor Actor, project string) error {
	if !actor.Owner && !actor.Reviewer {
		return fault("FORBIDDEN", "A separately authorized Owner or Reviewer is required.")
	}
	return projectAccess(actor, project)
}

// BatchReviewInput evaluates a bounded set of individually inspected submissions.
type BatchReviewInput struct {
	Project string            `json:"project"`
	Items   []BatchReviewItem `json:"items"`
}

// BatchReviewItem carries the stable coordinates of one review decision.
type BatchReviewItem struct {
	TaskID   string `json:"task_id"`
	Verdict  string `json:"verdict"`
	Note     string `json:"note,omitempty"`
	Revision int    `json:"expected_submission_revision"`
	Request  string `json:"review_request_id"`
}

// BatchReviewResult reports one durable decision or a structured item error.
type BatchReviewResult struct {
	TaskID string      `json:"task_id"`
	Task   *TaskDetail `json:"task,omitempty"`
	Error  *Fault      `json:"error,omitempty"`
}

// BatchReviewReport preserves input order, including failed items.
type BatchReviewReport struct {
	Results []BatchReviewResult `json:"results"`
}

// ReviewBatch reuses the versioned review transaction for each item. A stale
// item never rolls back earlier independent decisions.
func (s *Store) ReviewBatch(ctx context.Context, actor Actor, in BatchReviewInput) (BatchReviewReport, error) {
	if err := reviewAccess(actor, in.Project); err != nil {
		return BatchReviewReport{}, err
	}
	if len(in.Items) == 0 || len(in.Items) > storage.MaxReviewBatchSize {
		return BatchReviewReport{}, fault("VALIDATION", "Supply between 1 and 100 review items.")
	}
	report := BatchReviewReport{Results: make([]BatchReviewResult, 0, len(in.Items))}
	for _, item := range in.Items {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		result := BatchReviewResult{TaskID: item.TaskID}
		task, err := s.Review(ctx, actor, ReviewInput{
			Project: in.Project, TaskID: item.TaskID, Verdict: item.Verdict, Note: item.Note,
			ExpectedRevision: &item.Revision, RequestID: item.Request,
		})
		if err != nil {
			result.Error = PublicFault(err)
		} else {
			result.Task = &task
		}
		report.Results = append(report.Results, result)
	}
	return report, nil
}
