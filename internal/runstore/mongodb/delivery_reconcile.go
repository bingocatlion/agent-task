// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
)

// Called only inside the poll transaction with both Issue and project locked.
// The Issue's displayed state is not proof of any sibling MR's landing.
func (r *DeliveryRepo) reconcilePolledIssue(ctx context.Context, previous issueDoc, c deliverystore.PollClaim, checked time.Time) error {
	issue, err := previous.issue()
	if err != nil {
		return err
	}
	if issue.ManuallyClosed() || strings.EqualFold(issue.DeliveryState, "reopened") ||
		domain.IsBaselinePromoteIssueID(issue.ID) || !checked.After(issue.DeliveryUpdatedAt) {
		return nil
	}
	before := issue
	list := issue.DeliveryMRList()
	if c.RunID != "" && !issue.DeliveryLocked() {
		var receipt issueDispatchReceipt
		if err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.M{"run_id": c.RunID}).Decode(&receipt); err != nil {
			return err
		}
		list, err = r.appendObservedSibling(ctx, list, receipt, c)
		if err != nil {
			return err
		}
	}
	if !slices.ContainsFunc(list, func(m domain.DeliveryMR) bool {
		return m.URL == c.Row.MRURL && m.RepositoryID == c.RepositoryID && m.Project == c.Row.MRProject && m.IID == c.Row.MRIID
	}) {
		return nil
	}

	// Closed MRs are excluded by AggregateDeliveryMRState. Missing, legacy or
	// out-of-scope evidence must never be counted as either closed or merged.
	complete := true
	covered := map[string]bool{}
	native := map[string]bool{}
	runID := c.RunID
	for idx, m := range list {
		claim, classified, ok, err := r.issueMRClassification(ctx, issue, m, !issue.DeliveryLocked())
		if err != nil {
			return err
		}
		if !ok {
			// A client-supplied terminal label cannot complete the displayed
			// aggregate either. Preserve previously locked mainline labels.
			if !issue.DeliveryLocked() && (strings.EqualFold(strings.TrimSpace(m.State), "closed") || strings.EqualFold(strings.TrimSpace(m.State), "merged")) {
				list[idx].State = "unknown"
			}
			complete = false
			continue
		}
		covered[m.RepositoryID] = true
		if claim.RunID != "" {
			if runID == "" {
				runID = claim.RunID
			}
			if runID != claim.RunID {
				complete = false
			}
			native[m.RepositoryID] = true
		}
		if !(issue.DeliveryLocked() && domain.KeepMainlineDeliveryLabel(m.State, classified)) {
			list[idx].State = classified
			list[idx].TargetBranch = claim.Row.TargetBranch
		}
	}
	for _, id := range issue.EffectiveRepositoryIDs() {
		if !covered[id] {
			complete = false
		}
	}
	if runID != "" {
		if c.RunID == "" {
			if err := r.guardDeliveryDispatch(ctx, runID); err != nil {
				return err
			}
		}
		ok, err := r.coversDispatchedRepositories(ctx, runID, native)
		if err != nil {
			return err
		}
		complete = complete && ok
	}
	issue.SetDeliveryMRs(list)
	if !complete && !issue.DeliveryLocked() && issue.DeliveryMRState == "merged" {
		issue.DeliveryMRState = "unknown"
	}
	if complete && !issue.DeliveryLocked() && issue.DeliveryMRState == "merged" {
		// Other provider writes take the same Issue lock. Raw imports do
		// not, so include every sibling in the transaction's write set before
		// making a terminal decision based on the snapshot.
		var siblings []domain.MRDeliveryKey
		for _, mr := range list {
			if mr.URL != c.Row.MRURL {
				siblings = append(siblings, domain.MRDeliveryKey{Project: mr.Project, IID: mr.IID})
			}
		}
		if len(siblings) > 0 {
			filter := bson.M{"_id": bson.M{"$in": siblings}, "issue_id": issue.ID, "registration_project": issue.ProjectID, "poll_verified": true}
			result, err := r.db.Collection(mrDeliveryStates).UpdateMany(ctx, filter, bson.M{"$inc": bson.M{"write_guard": 1}})
			if err != nil {
				return err
			}
			if result.MatchedCount != int64(len(siblings)) {
				return errors.New("inconsistent MR completion evidence")
			}
		}
		issue.DeliveryState = "merged"
		issue.DeliveryUpdatedAt = checked.UTC()
		if issue.Status != "closed" {
			issue.Status = "done"
		}
		issue.AutomationState = "ignored"
	}
	if before.DeliveryState == issue.DeliveryState && before.DeliveryMRState == issue.DeliveryMRState && before.DeliveryMRURL == issue.DeliveryMRURL && slices.Equal(before.DeliveryMRs, issue.DeliveryMRs) {
		return nil
	}
	_, err = (&IssuesRepo{db: r.db}).saveIssue(ctx, issue, previous, true, false)
	return err
}

func (r *DeliveryRepo) issueMRClassification(ctx context.Context, issue domain.Issue, m domain.DeliveryMR, lockAuthority bool) (deliverystore.PollClaim, string, bool, error) {
	var zero deliverystore.PollClaim
	project, iid, canonical, ok := domain.ParseDeliveryMRURL(m.URL)
	if !ok || project != m.Project || iid != m.IID || canonical != m.URL || m.RepositoryID == "" {
		return zero, "", false, nil
	}
	remote := pollRepositoryURL(project)
	if remote == "" {
		return zero, "", false, nil
	}
	var doc mrDeliveryDoc
	key := domain.MRDeliveryKey{Project: project, IID: iid}
	err := r.db.Collection(mrDeliveryStates).FindOne(ctx, idFilter(key)).Decode(&doc)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return zero, "", false, nil
	}
	if err != nil {
		return zero, "", false, err
	}
	if !doc.PollVerified || doc.CheckedAtNS == nil || doc.ProjectID != issue.ProjectID || doc.IssueID != issue.ID || doc.RepositoryID != m.RepositoryID || doc.URL != canonical {
		return zero, "", false, nil
	}
	row, err := doc.state()
	if err != nil {
		return zero, "", false, err
	}
	claim := deliverystore.PollClaim{Integration: doc.Integration, Row: row, ProjectID: doc.ProjectID, RepositoryID: doc.RepositoryID, RunID: doc.RunID, WorkBranch: doc.WorkBranch}
	authorized, err := r.checkMRClaim(ctx, claim, remote)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return zero, "", false, nil
	}
	if err != nil || !authorized {
		return zero, "", false, err
	}
	repo, err := readRepository(ctx, r.db, doc.RepositoryID)
	if err != nil {
		return zero, "", false, err
	}
	def, integ := domain.NormalizeBranchName(repo.DefaultBranch), domain.NormalizeBranchName(repo.IntegrateBranch)
	if doc.RunID != "" {
		var receipt issueDispatchReceipt
		if err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.M{"run_id": doc.RunID}).Decode(&receipt); err != nil {
			return zero, "", false, err
		}
		frozen, found := receipt.deliveryRepository(doc.RepositoryID)
		if !found || def != frozen.DefaultBranch || integ != frozen.IntegrateBranch {
			return claim, "unknown", true, nil
		}
	}
	// Avoid the generic main/master fallback when the selected repository has
	// no declared default branch. A raw host merge alone cannot prove mainline.
	if row.State == "merged" && def == "" {
		return claim, "unknown", true, nil
	}
	state := domain.ClassifyMRDeliveryState(row.State, row.TargetBranch, def, integ)
	// Git ref names are case-sensitive. An integration with a case-only
	// difference must not take the generic case-insensitive direct path.
	if row.State == "merged" && doc.RunID != "" && row.TargetBranch != def && state == "merged" {
		state = "integrated"
	}
	if state == "integrated" && doc.Mainline.ObservedNS == row.CheckedAt.UnixNano() && doc.Mainline.Base == doc.Integration.Merge.MergeSHA && doc.Mainline.Valid(doc.Integration) {
		current, err := r.currentMainlineAuthority(ctx, claim, doc.Mainline, lockAuthority)
		if err != nil {
			return zero, "", false, err
		}
		if current {
			state = "merged"
		}
	}
	return claim, state, true, nil
}

// A newly verified child may join its own dispatch in frozen checkout order.
// Never replace an explicit reference, or fill a gap with an unpolled URL.
func (r *DeliveryRepo) appendObservedSibling(ctx context.Context, list []domain.DeliveryMR, d issueDispatchReceipt, c deliverystore.PollClaim) ([]domain.DeliveryMR, error) {
	order := map[string]int{}
	for i, b := range d.deliveryBindings() {
		if !b.Excluded {
			order[b.RepositoryID] = i
		}
	}
	for _, m := range list {
		if _, ok := order[m.RepositoryID]; !ok || m.RepositoryID == c.RepositoryID || m.URL == c.Row.MRURL {
			return list, nil
		}
	}
	// A matching local repository ID does not prove ownership. Preserve
	// conversation references and links from earlier Runs as supplied.
	for _, m := range list {
		key := domain.MRDeliveryKey{Project: m.Project, IID: m.IID}
		filter := bson.M{"_id": key, "registration_run": c.RunID, "registration_project": c.ProjectID, "registration_repository": m.RepositoryID, "issue_id": c.Row.IssueID, "mr_url": m.URL, "poll_verified": true}
		result, err := r.db.Collection(mrDeliveryStates).UpdateOne(ctx, filter, bson.M{"$inc": bson.M{"write_guard": 1}})
		if err != nil {
			return nil, err
		}
		if result.MatchedCount != 1 {
			return list, nil
		}
	}
	idx := len(list)
	for i, m := range list {
		if order[m.RepositoryID] > order[c.RepositoryID] {
			idx = i
			break
		}
	}
	return slices.Insert(list, idx, domain.DeliveryMR{RepositoryID: c.RepositoryID, Project: c.Row.MRProject, IID: c.Row.MRIID, URL: c.Row.MRURL}), nil
}

// Issue bindings can change or be implicit. Check the dispatch independently
// for both transactional completion and later, read-only attribution.
func (r *DeliveryRepo) coversDispatchedRepositories(ctx context.Context, runID string, covered map[string]bool) (bool, error) {
	var d issueDispatchReceipt
	if err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.M{"run_id": runID}).Decode(&d); err != nil {
		return false, err
	}
	var snap runSnapshot
	if err := r.db.Collection(runSnapshots).FindOne(ctx, idFilter(runID)).Decode(&snap); err != nil {
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		return false, err
	}
	run, err := snap.decodeHeader()
	if err != nil {
		return false, err
	}
	bindings := d.checkedDeliveryDirectories(run)
	if snap.IssueDeletionID != "" || bindings == nil {
		return false, nil
	}
	writable := 0
	for _, b := range bindings {
		if !b.Excluded {
			writable++
		}
		if !b.Excluded && !covered[b.RepositoryID] {
			return false, nil
		}
	}
	return writable > 0 && writable == len(covered), nil
}
