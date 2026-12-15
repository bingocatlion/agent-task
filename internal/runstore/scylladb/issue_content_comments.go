// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"github.com/gocql/gocql"
)

func (r *IssuesRepo) IssueContentForScope(ctx context.Context, id, project string) ([]issuestore.Image, []domain.IssueComment, error) {
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	for range issueMutationAttempts {
		head, found, err := r.issueRecord(ctx, id, issueImages)
		if err != nil {
			return nil, nil, err
		}
		if !found || head.deletionState == issueDeletionComplete {
			return nil, nil, issuestore.ErrIssueNotFound
		}
		if head.project != project {
			return nil, nil, issuestore.ErrIssueScopeChanged
		}
		images, err := decodeIssueImageManifest(head.images)
		if err != nil {
			return nil, nil, err
		}
		comments, err := r.readIssueComments(ctx, id)
		if err != nil {
			return nil, nil, err
		}
		current, found, err := r.issueRecord(ctx, id, 0)
		if err != nil {
			return nil, nil, err
		}
		if !found || current.project != project {
			return nil, nil, issuestore.ErrIssueScopeChanged
		}
		if current.deletionState == issueDeletionComplete {
			return nil, nil, issuestore.ErrIssueNotFound
		}
		if current.revision == head.revision {
			return issueImageMetadata(images), comments, nil
		}
	}
	return nil, nil, apperr.New(apperr.Conflict, "issue content changed while reading")
}

func (r *IssuesRepo) Comments(id string) []domain.IssueComment {
	ctx, cancel := context.WithTimeout(context.Background(), commandTimeout)
	defer cancel()
	head, found, err := r.issueRecord(ctx, id, 0)
	if err != nil || !found || head.deletionState == issueDeletionComplete {
		return []domain.IssueComment{}
	}
	comments, err := r.readIssueComments(ctx, id)
	if err != nil {
		return []domain.IssueComment{}
	}
	current, found, err := r.issueRecord(ctx, id, 0)
	if err != nil || !found || current.deletionState == issueDeletionComplete {
		return []domain.IssueComment{}
	}
	return comments
}

func (r *IssuesRepo) readIssueComments(ctx context.Context, id string) ([]domain.IssueComment, error) {
	comments := make([]domain.IssueComment, 0)
	if !validProjectID(id) {
		return comments, nil
	}
	query := "SELECT entry_id,created_ns,payload FROM " + r.authority + " WHERE issue_id=? AND kind=1"
	iter := r.query(ctx, query, id).Consistency(gocql.LocalQuorum).PageSize(issueIndexPageSize).Iter()
	var commentID string
	var created int64
	var payload []byte
	for iter.Scan(&commentID, &created, &payload) {
		var comment domain.IssueComment
		if created <= 0 || len(payload) == 0 || len(payload) > issueContentLimit || json.Unmarshal(payload, &comment) != nil ||
			!validProjectID(commentID) || comment.ID != commentID || comment.IssueID != id || comment.CreatedAt.UnixNano() != created {
			_ = iter.Close()
			return nil, errIssueContentInvalid
		}
		comments = append(comments, comment)
	}
	if err := iter.Close(); err != nil {
		return nil, err
	}
	slices.SortFunc(comments, func(a, b domain.IssueComment) int {
		if created := a.CreatedAt.Compare(b.CreatedAt); created != 0 {
			return created
		}
		return cmp.Compare(a.ID, b.ID)
	})
	return comments, nil
}

func (r *IssuesRepo) PutComment(comment domain.IssueComment) error {
	return r.putIssueComment(context.Background(), comment, nil)
}

func (r *IssuesRepo) PutCommentForScope(ctx context.Context, comment domain.IssueComment, project string) error {
	return r.putIssueComment(ctx, comment, &project)
}

func (r *IssuesRepo) putIssueComment(ctx context.Context, comment domain.IssueComment, project *string) error {
	if !validProjectID(comment.ID) || !validProjectID(comment.IssueID) {
		return apperr.New(apperr.Invalid, "invalid issue or comment ID")
	}
	ctx, cancel := context.WithTimeout(ctx, commandTimeout)
	defer cancel()
	reserved := false
	for range issueMutationAttempts {
		issue, found, err := r.issueRecord(ctx, comment.IssueID, 0)
		if err != nil {
			return err
		}
		if !found {
			return issuestore.ErrIssueNotFound
		}
		if project != nil && issue.project != *project {
			return issuestore.ErrIssueScopeChanged
		}
		if err := issue.issueWriteError(); err != nil {
			return err
		}
		if issue.revision == math.MaxInt64 {
			return errIssueContentInvalid
		}
		comment.CreatedAt = issue.now
		payload, err := json.Marshal(comment)
		if err != nil || len(payload) > issueContentLimit {
			return apperr.New(apperr.Invalid, "issue comment exceeds the supported size")
		}
		if !reserved {
			if err := r.reserveIssueCommentID(ctx, comment.IssueID, comment.ID); err != nil {
				return err
			}
			reserved = true
		}
		if applied, err := r.commitIssueComment(ctx, issue, comment, payload); err != nil || applied {
			return err
		}
	}
	return apperr.New(apperr.Conflict, "issue changed while saving comment")
}

func (r *IssuesRepo) reserveIssueCommentID(ctx context.Context, issueID, commentID string) error {
	query := "INSERT INTO " + r.commentIDs + " (comment_id,issue_id) VALUES (?,?) IF NOT EXISTS"
	applied, err := r.cas(ctx, query, commentID, issueID)
	if applied && err == nil {
		return nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	var stored string
	readErr := r.query(proof, "SELECT issue_id FROM "+r.commentIDs+" WHERE comment_id=?", commentID).
		Consistency(gocql.LocalSerial).Scan(&stored)
	if readErr != nil {
		return errors.Join(ErrIssueContentCommitUnknown, err, readErr)
	}
	if stored != issueID {
		return apperr.New(apperr.Conflict, "comment ID already belongs to another issue")
	}
	return nil
}

func (r *IssuesRepo) commitIssueComment(ctx context.Context, issue scyllaIssueRecord, comment domain.IssueComment, payload []byte) (bool, error) {
	op, err := gocql.RandomUUID()
	if err != nil {
		return false, err
	}
	batch := r.session.BatchWithContext(ctx, gocql.LoggedBatch).SerialConsistency(gocql.LocalSerial).
		DefaultTimestamp(false).RetryPolicy(&gocql.SimpleRetryPolicy{NumRetries: 0})
	batch.SetConsistency(gocql.LocalQuorum)
	// A move and a comment contend on the same head revision. Updating it in
	// the comment batch also fences scoped detail reads across result pages.
	batch.Query("UPDATE "+r.authority+" SET revision=?,operation_id=? WHERE issue_id=? AND kind=0 AND entry_id=''"+
		" IF revision=? AND project_id=?", issue.revision+1, op, issue.id, issue.revision, issue.project)
	batch.Query("INSERT INTO "+r.authority+" (issue_id,kind,entry_id,operation_id,created_ns,payload) VALUES (?,1,?,?,?,?)",
		issue.id, comment.ID, op, comment.CreatedAt.UnixNano(), payload)
	applied, iter, err := r.session.MapExecuteBatchCAS(batch, make(map[string]any))
	if iter != nil {
		err = errors.Join(err, iter.Close())
	}
	if err == nil {
		return applied, nil
	}
	proof, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer stop()
	var stored gocql.UUID
	readErr := r.query(proof, "SELECT operation_id FROM "+r.authority+" WHERE issue_id=? AND kind=1 AND entry_id=?", issue.id, comment.ID).
		Consistency(gocql.LocalSerial).Scan(&stored)
	if readErr == nil && stored == op {
		return true, nil
	}
	return false, errors.Join(ErrIssueContentCommitUnknown, err)
}
