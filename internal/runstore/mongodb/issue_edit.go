// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/mongo"
)

var _ issuestore.VersionedEditor = (*IssuesRepo)(nil)

func (r *IssuesRepo) IssueForEdit(ctx context.Context, id string) (domain.Issue, string, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	var doc issueDoc
	err := r.db.Collection(issueEntries).FindOne(ctx, idFilter(id)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.Issue{}, "", issuestore.ErrIssueNotFound
	}
	if err != nil {
		return domain.Issue{}, "", err
	}
	issue, err := doc.issue()
	return issue, digestBytes(doc.Payload), err
}

func (r *IssuesRepo) PutIssueAtVersion(ctx context.Context, issue domain.Issue, sourceProject, version string, writerID int64) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (domain.Issue, error) {
		old, err := r.lockIssue(ctx, issue.ID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return domain.Issue{}, issuestore.ErrIssueNotFound
		}
		if err != nil {
			return domain.Issue{}, err
		}
		if old.ProjectID != sourceProject {
			return domain.Issue{}, issuestore.ErrIssueScopeChanged
		}
		if writerID > 0 {
			projects := ProjectsRepo{db: r.db}
			for _, projectID := range []string{sourceProject, issue.ProjectID} {
				if projectID == "" {
					continue
				}
				project, err := projects.lockProject(ctx, projectID, projectMembershipProjection())
				if errors.Is(err, mongo.ErrNoDocuments) || err == nil && !project.membership().HasWritableMember(writerID) {
					return domain.Issue{}, issuestore.ErrIssueEditForbidden
				}
				if err != nil {
					return domain.Issue{}, err
				}
				if issue.ProjectID == sourceProject {
					break
				}
			}
		}
		if digestBytes(old.Payload) != version {
			return domain.Issue{}, issuestore.ErrIssueEditStale
		}
		current, err := old.issue()
		if err != nil {
			return domain.Issue{}, err
		}
		issue.LatestTaskID = current.LatestTaskID
		if current.LatestTaskID != "" {
			// Once a Task owns progression, content edits cannot reinstate a
			// status from a form opened before dispatch or settlement.
			issue.Status, issue.CloseSource = current.Status, current.CloseSource
		}
		return r.saveIssue(ctx, issue, old, true, false)
	})
	return err
}
