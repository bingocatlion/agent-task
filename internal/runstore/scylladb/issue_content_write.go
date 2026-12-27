// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

type issueWriteScope struct {
	project string
	exists  bool
}

func (r *IssuesRepo) PutIssue(value domain.Issue) error {
	_, err := r.writeIssue(context.Background(), value, nil, nil, nil)
	return err
}

func (r *IssuesRepo) PutIssueForScope(ctx context.Context, value domain.Issue, project string, exists bool) error {
	_, err := r.writeIssue(ctx, value, &issueWriteScope{project, exists}, nil, nil)
	return err
}

func (r *IssuesRepo) PatchIssue(id string, patch func(*domain.Issue) error) (domain.Issue, error) {
	if patch == nil {
		return domain.Issue{}, apperr.New(apperr.Invalid, "issue patch is required")
	}
	return r.writeIssue(context.Background(), domain.Issue{ID: id}, nil, nil, patch)
}

func (r *IssuesRepo) writeIssue(ctx context.Context, value domain.Issue, scope *issueWriteScope,
	images []byte, patch func(*domain.Issue) error,
) (domain.Issue, error) {
	if !validProjectID(value.ID) {
		return domain.Issue{}, apperr.New(apperr.Invalid, "invalid issue ID")
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range issueMutationAttempts {
		row, found, err := r.issueRecord(ctx, value.ID, issuePayload|issueExecution)
		if err != nil {
			return domain.Issue{}, err
		}
		if scope != nil {
			if scope.exists && !found {
				return domain.Issue{}, issuestore.ErrIssueNotFound
			}
			if found && (!scope.exists || row.project != scope.project) {
				return domain.Issue{}, issuestore.ErrIssueScopeChanged
			}
		}
		if err := row.issueWriteError(); err != nil {
			return domain.Issue{}, err
		}
		var old domain.Issue
		if found {
			old, err = row.issue()
			if err != nil {
				return domain.Issue{}, err
			}
		}
		proposed := value
		if patch != nil {
			if !found {
				return domain.Issue{}, issuestore.ErrIssueNotFound
			}
			proposed, err = row.issue()
			if err != nil {
				return domain.Issue{}, err
			}
			if err := patch(&proposed); err != nil {
				return proposed, err
			}
		}
		if proposed.ID != value.ID || proposed.ProjectID != "" && !validProjectID(proposed.ProjectID) || proposed.Number < 0 {
			return domain.Issue{}, apperr.New(apperr.Invalid, "invalid issue ID, project or number")
		}
		if found && row.executionLinks != 0 && proposed.ProjectID != row.project {
			return domain.Issue{}, issuestore.ErrIssueScopeChanged
		}
		if found {
			closed := strings.EqualFold(old.Status, "closed")
			willClose := strings.EqualFold(proposed.Status, "closed") || proposed.TrackerClosed()
			if closed != willClose {
				return domain.Issue{}, issuestore.ErrIssueEditStale
			}
			proposed.LatestTaskID = old.LatestTaskID
		}
		proposed, err = r.prepareIssueWrite(ctx, proposed, old, found, row.now)
		if err != nil {
			return domain.Issue{}, err
		}
		payload, err := json.Marshal(proposed)
		if err != nil || len(payload) > issueContentLimit {
			return domain.Issue{}, apperr.New(apperr.Invalid, "issue content exceeds the supported size")
		}
		if !found || row.project != proposed.ProjectID {
			if err := r.stageIssueCandidates(ctx, proposed.ID, proposed.ProjectID); err != nil {
				return domain.Issue{}, err
			}
		}
		if applied, err := r.commitIssue(ctx, row, proposed, payload, images, found); err != nil || applied {
			return proposed, err
		}
	}
	return domain.Issue{}, apperr.New(apperr.Conflict, "issue changed while saving")
}

func (r *IssuesRepo) prepareIssueWrite(ctx context.Context, value, old domain.Issue, found bool, now time.Time) (domain.Issue, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	value, err := issuestore.PrepareIssueForSave(value, old, found, false, now)
	if err != nil {
		return value, err
	}
	var project domain.Project
	if value.ProjectID != "" && (value.AssigneeUserID == 0 || value.WorkflowID == "" && !value.WithoutSOP()) {
		project, _, err = r.projects.ReadProject(ctx, value.ProjectID)
		if err != nil {
			return value, err
		}
	}
	if value.AssigneeUserID == 0 {
		value.AssigneeUserID = project.OwnerID
	}
	value.AssigneeUserID = max(value.AssigneeUserID, 0)
	if !value.WithoutSOP() {
		implicit := value.WorkflowID == ""
		issuestore.BindDefaultWorkflow(&value, project.WorkflowID, "")
		if implicit && r.workflowReferences != nil {
			// An Issue can be created before its default LOOP is installed.
			// Persist it without a primary binding in that case.
			_, found, err := r.workflowReferences.WorkflowContext(ctx, value.WorkflowID)
			if err != nil {
				return value, err
			}
			if !found {
				value.WorkflowID = ""
			}
		}
	}
	if !found || old.ProjectID != value.ProjectID || old.Number != value.Number {
		value.Number, err = r.reserveIssueNumber(ctx, value.ProjectID, value.Number)
	}
	return value, err
}

func (r *IssuesRepo) commitIssue(ctx context.Context, previous scyllaIssueRecord, proposed domain.Issue,
	payload, images []byte, exists bool,
) (bool, error) {
	if previous.revision == math.MaxInt64 {
		return false, errIssueContentInvalid
	}
	// Stage the destination before publishing a new authoritative scope.
	if r.reportCatalog != nil && proposed.ProjectID != "" && (!exists || previous.project != proposed.ProjectID) {
		if err := r.reportCatalog.prepareCandidate(ctx, proposed.ProjectID, proposed.ID); err != nil {
			return false, err
		}
	}
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	mutation, err := r.reserveIssueWorkflowChanges(ctx, previous, proposed, payload, op)
	if err != nil {
		return false, err
	}
	var query string
	var args []any
	if exists {
		query = "UPDATE " + r.authority + " SET project_id=?,issue_number=?,revision=?,operation_id=?,payload=?" +
			" WHERE issue_id=? AND kind=0 AND entry_id='' IF revision=? AND project_id=?"
		args = []any{proposed.ProjectID, int64(proposed.Number), previous.revision + 1, op, payload, proposed.ID, previous.revision, previous.project}
	} else {
		query = "INSERT INTO " + r.authority + " (issue_id,kind,entry_id,project_id,issue_number,revision,operation_id,created_ns,payload,images)" +
			" VALUES (?,0,'',?,?,1,?,?,?,?) IF NOT EXISTS"
		args = []any{proposed.ID, proposed.ProjectID, int64(proposed.Number), op, proposed.CreatedAt.UnixNano(), payload, images}
	}
	if mutation != nil {
		batch := r.issueExecutionBatch(ctx)
		batch.Query(query, args...)
		return r.applyIssueWorkflowMutation(ctx, batch, mutation)
	}
	applied, err := r.cas(ctx, query, args...)
	if err == nil {
		return applied, nil
	}
	proof, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	row, found, readErr := r.issueRecord(proof, proposed.ID, 0)
	if readErr == nil && found && row.operation == op && row.revision == previous.revision+1 {
		return true, nil
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, err)
}
