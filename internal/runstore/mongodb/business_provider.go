// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

type businessRunReviews struct {
	native              bool
	refs                []domain.DeliveryMR
	missingRepositories int
	missingObservations int
}

func (r *DeliveryRepo) businessRunReview(ctx context.Context, cache map[string]businessRunReviews, run domain.Run, issue domain.Issue) (businessRunReviews, error) {
	if e, ok := cache[run.ID]; ok {
		return e, nil
	}
	e, err := r.readBusinessRunReviews(ctx, run, issue)
	if err == nil {
		cache[run.ID] = e
	}
	return e, err
}

// readBusinessRunReviews runs inside the authorized report snapshot. Legacy
// runs keep the compatibility artifact reader. A native dispatch can only
// contribute the exact review from the frozen checkout and successful attempt.
func (r *DeliveryRepo) readBusinessRunReviews(ctx context.Context, run domain.Run, issue domain.Issue) (businessRunReviews, error) {
	var out businessRunReviews
	ec := run.ExecutionContext
	if run.IsWorkspace() {
		return out, nil
	}
	if ec.ParentRunID == "" && ec.TaskID != "" && ec.ExecutionMode == "runner" {
		var d issueDispatchReceipt
		err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.M{"run_id": run.ID}).Decode(&d)
		if err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
			return out, err
		}
		if d.ImportedFrom == nil {
			out.native = true
			if run.Status != "succeeded" {
				return out, nil
			}
			out.missingRepositories = 1
			if err != nil || issue.ID == "" || d.ID.IssueID != issue.ID || d.ProjectID != issue.ProjectID || ec.ProjectID != issue.ProjectID || d.TaskID != ec.TaskID {
				return out, nil
			}
			return r.classifiedBusinessRunReviews(ctx, d, issue)
		}
	}
	if run.ArtifactCount == 0 {
		return out, nil
	}
	refs, err := (&RunsRepo{db: r.db}).businessDeliveryRefs(ctx, run)
	out.refs = refs
	return out, err
}

func (r *DeliveryRepo) classifiedBusinessRunReviews(ctx context.Context, receipt issueDispatchReceipt, issue domain.Issue) (businessRunReviews, error) {
	out := businessRunReviews{native: true}
	claims, err := r.dispatchedMRReferences(ctx, receipt)
	if errors.Is(err, mongo.ErrNoDocuments) {
		out.missingRepositories = 1
		return out, nil
	}
	if err != nil {
		return businessRunReviews{}, err
	}
	for _, binding := range receipt.deliveryBindings() {
		if !binding.Excluded {
			out.missingRepositories++
		}
	}
	seen := map[domain.MRDeliveryKey]bool{}
	for _, candidate := range claims {
		key := domain.MRDeliveryKey{Project: candidate.Row.MRProject, IID: candidate.Row.MRIID}
		if seen[key] {
			continue
		}
		seen[key] = true
		out.missingRepositories--
		ref := domain.DeliveryMR{RepositoryID: candidate.RepositoryID, Project: key.Project, IID: key.IID, URL: candidate.Row.MRURL, State: "unknown"}
		claim, state, valid, err := r.issueMRClassification(ctx, issue, ref, false)
		if err != nil {
			return businessRunReviews{}, err
		}
		if valid && claim.RunID == candidate.RunID && state != "unknown" {
			ref.State, ref.TargetBranch = state, claim.Row.TargetBranch
		} else {
			out.missingObservations++
		}
		out.refs = append(out.refs, ref)
	}
	return out, nil
}

// Conversation review authority belongs to the issue, not the primary
// workspace or the user who registered the link.
func (r *DeliveryRepo) businessConversationReview(ctx context.Context, issue domain.Issue) (businessRunReviews, error) {
	var review businessRunReviews
	for _, ref := range issue.DeliveryMRList() {
		claim, state, valid, err := r.issueMRClassification(ctx, issue, ref, false)
		if err != nil {
			return businessRunReviews{}, err
		}
		if valid && claim.RunID == "" && state != "unknown" {
			review.native = true
			ref.State, ref.TargetBranch = state, claim.Row.TargetBranch
		} else {
			ref.State, ref.TargetBranch = "unknown", ""
			review.missingObservations++
		}
		review.refs = append(review.refs, ref)
	}
	return review, nil
}

func (e businessRunReviews) applyTrackerItem(item *domain.AnalyticsDelivery, issue domain.Issue) {
	item.MRs = e.refs
	item.MRURL, item.MRProject, item.MRIID = "", "", 0
	item.MRState = "none"
	if len(e.refs) > 0 {
		primary := e.refs[0]
		item.MRURL, item.MRProject, item.MRIID = primary.URL, primary.Project, primary.IID
		item.MRState = domain.AggregateDeliveryMRState(e.refs)
	}
	if e.missingRepositories > 0 || (item.MRState == "merged" && (!issue.DeliveryLocked() || issue.ManuallyClosed())) {
		item.MRState = "unknown"
	}
	domain.FinalizeAnalyticsDelivery(item)
}

func (e businessRunReviews) mergeLatencyRefs() []domain.DeliveryMR {
	if !e.native {
		return e.refs
	}
	var out []domain.DeliveryMR
	for _, ref := range e.refs {
		if ref.State == "merged" || ref.State == "integrated" {
			out = append(out, ref)
		}
	}
	return out
}

func (e businessRunReviews) observedMerge(doc mrDeliveryDoc) bool {
	if !e.native {
		return false
	}
	for _, ref := range e.refs {
		if ref.Project == doc.ID.Project && ref.IID == doc.ID.IID && ref.RepositoryID == doc.RepositoryID && (ref.State == "merged" || ref.State == "integrated") {
			return true
		}
	}
	return false
}
