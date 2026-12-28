// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"reflect"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectstore"

	"gorm.io/gorm"
)

// PublishTrackerIssue commits the provider receipt and any draft relocation
// together. Drafts that cannot be deleted by the execution lifecycle stay put.
func (r *IssuesRepo) PublishTrackerIssue(ctx context.Context, created domain.Issue, previous *domain.Issue, writerID int64) error {
	if created.ID == "" || created.ProjectID == "" || !IssueBoundToTracker(created) ||
		previous != nil && (previous.ID == "" || previous.ProjectID != created.ProjectID) {
		return issuestore.ErrIssueScopeChanged
	}
	r.mu.Lock()
	defer r.mu.Unlock()

	var prior domain.Issue
	sameID := previous != nil && created.ID == previous.ID
	if sameID {
		prior = *previous
	}
	issue, err := r.prepareIssueForSaveFrom(created, prior, sameID, false)
	if err != nil {
		return err
	}
	return r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		project, err := r.projects.projectWithMembersInTx(r.locking(tx), issue.ProjectID)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return issuestore.ErrIssueScopeChanged
		}
		if err != nil {
			return err
		}
		if project.ID != issue.ProjectID {
			return issuestore.ErrIssueScopeChanged
		}
		if project.ArchivedAt != nil {
			return projectstore.ErrProjectArchived
		}
		if writerID > 0 && !project.HasWritableMember(writerID) {
			return issuestore.ErrIssueEditForbidden
		}

		var expected issueWriteScope
		if previous != nil {
			row, err := r.loadTrackerPublishSource(tx, *previous)
			if err != nil {
				return err
			}
			if sameID {
				expected = issueWriteScope{exists: true, projectID: previous.ProjectID, payload: row.Payload}
			}
		}
		if err := r.writeIssueInScope(tx, issue, expected); err != nil {
			return err
		}
		if previous == nil || sameID {
			return nil
		}
		if err := copyIssueImages(tx, previous.ID, issue.ID); err != nil {
			return err
		}
		runs, err := r.issueDeletionRuns(tx, previous.ID, IssueDeleteUnsuccessful)
		if errors.Is(err, ErrIssueBusy) || errors.Is(err, ErrIssueSucceeded) || len(runs) > 0 {
			return nil
		}
		if err != nil {
			return err
		}
		return r.deleteIssueRecords(tx, previous.ID)
	}, r.admissionTxOptions()...)
}

func (r *IssuesRepo) loadTrackerPublishSource(tx *gorm.DB, expected domain.Issue) (issueRow, error) {
	var row issueRow
	if err := r.locking(tx).Where("id = ?", expected.ID).Take(&row).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return row, issuestore.ErrIssueScopeChanged
		}
		return row, err
	}
	project, err := row.executionProjectID()
	if err != nil {
		return row, err
	}
	if project != expected.ProjectID {
		return row, issuestore.ErrIssueScopeChanged
	}
	actual, err := row.toIssue()
	if err != nil {
		return row, err
	}
	if !reflect.DeepEqual(actual, expected) {
		return row, issuestore.ErrIssueEditStale
	}
	return row, nil
}
