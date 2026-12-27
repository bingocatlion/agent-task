// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"errors"
	"slices"
	"sort"
	"strings"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"gorm.io/gorm"
)

var _ deliverystore.Conversation = (*DeliveryRepo)(nil)

// DeliveryRecords binds delivery reads and writes to this execution store.
func (r *RunsRepo) DeliveryRecords() *DeliveryRepo {
	return &DeliveryRepo{deps: r.deps, issues: r.issues, tasks: r.issues.tasks, catalog: r.catalog, runs: r}
}

func (r *DeliveryRepo) RegisterConversationMRs(ctx context.Context, projectID, issueID string, mrs []deliverystore.ConversationMR) ([]domain.MRDeliveryKey, error) {
	if len(mrs) == 0 {
		return nil, nil
	}

	// Lock distinct MR rows in a consistent order, while keeping the caller's
	// order when adding them to the issue's delivery list.
	order := make([]int, len(mrs))
	for i := range mrs {
		order[i] = i
	}
	sort.SliceStable(order, func(i, j int) bool {
		a, b := mrs[order[i]], mrs[order[j]]
		if a.Project == b.Project {
			return a.IID < b.IID
		}
		return a.Project < b.Project
	})

	r.issues.mu.Lock()
	defer r.issues.mu.Unlock()
	var registered []domain.MRDeliveryKey
	err := r.DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var row issueRow
		err := r.locking(tx).Where("id = ?", issueID).Take(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return issuestore.ErrIssueNotFound
		}
		if err != nil {
			return err
		}
		if row.ProjectID != projectID {
			return issuestore.ErrIssueScopeChanged
		}
		old, err := row.toIssue()
		if err != nil {
			return err
		}
		issue := old
		issue.RepositoryIDs = slices.Clone(old.RepositoryIDs)
		issue.ID, issue.ProjectID = row.ID, row.ProjectID
		list := issue.DeliveryMRList()
		accepted := make([]bool, len(mrs))
		seen := make(map[domain.MRDeliveryKey]bool, len(mrs))
		for _, i := range order {
			mr := mrs[i]
			key := domain.MRDeliveryKey{Project: mr.Project, IID: mr.IID}
			if seen[key] {
				continue
			}
			seen[key] = true
			linked, newlyLinked, err := r.claimConversationMR(tx, row.ID, mr)
			if err != nil {
				return err
			}
			accepted[i] = linked && (newlyLinked || !issue.HasDeliveryMR(mr.URL))
		}
		for i, mr := range mrs {
			if !accepted[i] {
				continue
			}
			if !issue.HasDeliveryMR(mr.URL) {
				list = append(list, mr.DeliveryMR)
			}
			if mr.RepositoryID != "" && !slices.Contains(issue.RepositoryIDs, mr.RepositoryID) {
				issue.RepositoryIDs = append(issue.RepositoryIDs, mr.RepositoryID)
			}
			registered = append(registered, domain.MRDeliveryKey{Project: mr.Project, IID: mr.IID})
		}
		if len(registered) == 0 {
			return nil
		}
		issue.SetDeliveryMRs(list)
		if issue.RepositoryID == "" && len(issue.RepositoryIDs) > 0 {
			issue.RepositoryID = issue.RepositoryIDs[0]
		}
		if !issue.Completed() && !strings.EqualFold(issue.Status, "in_review") {
			issue.Status = "in_review"
		}
		txDeps := &deps{DB: tx}
		issues := &IssuesRepo{deps: txDeps, projects: &ProjectsRepo{deps: txDeps}}
		issue, err = issues.prepareIssueForSaveFrom(issue, old, true, false)
		if err != nil {
			return err
		}
		return tx.Model(&issueRow{}).Where("id = ?", row.ID).Updates(issueValues(issue)).Error
	})
	if err != nil {
		return nil, err
	}
	return registered, nil
}

// claimConversationMR keeps the existing poll state and first registrant.
func (r *DeliveryRepo) claimConversationMR(tx *gorm.DB, issueID string, mr deliverystore.ConversationMR) (linked, newlyLinked bool, err error) {
	now := time.Now().UTC()
	values := mrDeliveryRowValues(domain.MRDeliveryState{
		MRProject: mr.Project, MRIID: mr.IID, MRURL: mr.URL, State: "unknown",
	}, now)
	// A no-op conflict update takes the write lock on an existing key and
	// avoids competing inserts after a read of a missing key.
	if err := upsertColumns(tx, "mr_delivery_states", values, []string{"mr_iid"}); err != nil {
		return false, false, err
	}

	var row mrDeliveryStateRow
	if err := r.locking(tx).Where("mr_project = ? AND mr_iid = ?", mr.Project, mr.IID).Take(&row).Error; err != nil {
		return false, false, err
	}
	unlinked := strings.TrimSpace(row.IssueID) == ""
	if !unlinked && row.IssueID != issueID {
		return false, false, nil
	}
	updates := map[string]any{}
	if unlinked {
		updates["issue_id"] = issueID
	}
	if mr.URL != "" && row.MRURL != mr.URL {
		updates["mr_url"] = mr.URL
	}
	if len(updates) != 0 {
		updates["updated_at"] = now
	}
	if row.RegisteredBy == nil && mr.RegisteredBy > 0 {
		updates["registered_by"] = mr.RegisteredBy
	}
	if len(updates) == 0 {
		return true, false, nil
	}
	err = tx.Model(&mrDeliveryStateRow{}).Where("mr_project = ? AND mr_iid = ?", row.MRProject, row.MRIID).Updates(updates).Error
	return true, unlinked, err
}
