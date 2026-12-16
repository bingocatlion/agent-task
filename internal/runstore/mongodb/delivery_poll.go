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
	"agentflow/internal/gitwork"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ deliverystore.PollLedger = (*DeliveryRepo)(nil)

// Page by the immutable compound key. Never hold a cursor over provider I/O.
func (r *DeliveryRepo) PendingMRPage(ctx context.Context, before time.Time, after domain.MRDeliveryKey, limit int) ([]deliverystore.PollClaim, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if limit <= 0 || limit > projectReadBatchSize {
		return nil, errors.New("invalid MR page size")
	}
	filter := bson.M{
		"registration_project": bson.M{"$gt": ""}, "registration_repository": bson.M{"$gt": ""},
		"registered_by": bson.M{"$gt": 0}, "issue_id": bson.M{"$gt": ""},
		"$and": bson.A{
			bson.M{"$or": bson.A{bson.M{"checked_at_ns": nil}, bson.M{"checked_at_ns": bson.M{"$lt": before.UnixNano()}}}},
			bson.M{"$or": bson.A{
				bson.M{"state": bson.M{"$in": bson.A{"unknown", "opened", "reopened"}}},
				bson.M{"state": "merged", "$or": bson.A{bson.M{"target_branch": ""}, bson.M{"merged_at_ns": nil}}},
				// Recheck observed tips as well as pending integrations. A force
				// push can change current reachability after an earlier landing.
				bson.M{"state": "merged", "integration.merge.project_id": bson.M{"$gt": 0}},
				// Previously terminal rows need a fresh authorized host observation.
				bson.M{"state": bson.M{"$in": bson.A{"merged", "closed"}}, "poll_verified": bson.M{"$ne": true}},
			}},
		},
	}
	if after.Project != "" {
		filter["_id"] = bson.M{"$gt": after}
	}
	cursor, err := r.db.Collection(mrDeliveryStates).Find(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(int64(limit)))
	if err != nil {
		return nil, err
	}
	defer cursor.Close(ctx)
	var docs []mrDeliveryDoc
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	var out []deliverystore.PollClaim
	for _, doc := range docs {
		row, err := doc.state()
		if err != nil {
			return nil, err
		}
		out = append(out, deliverystore.PollClaim{Integration: doc.Integration, Row: row, RunID: doc.RunID, WorkBranch: doc.WorkBranch, ProjectID: doc.ProjectID, RepositoryID: doc.RepositoryID})
	}
	return out, nil
}

// Check the registration and current project grant both before provider I/O
// and when persisting the response. Legacy rows have no proven local scope.
func (r *DeliveryRepo) MRClaimAuthorized(ctx context.Context, c deliverystore.PollClaim, remote string) (bool, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (bool, error) { return r.checkMRClaim(ctx, c, remote) })
}

func pollRepositoryURL(project string) string {
	if strings.HasPrefix(project, "github:") {
		remote := "https://github.com/" + strings.TrimPrefix(project, "github:")
		if info, ok := domain.ParseRepositoryURL(remote); ok && info.Project == project {
			return remote
		}
		return ""
	}
	if _, host, path, valid := domain.ExternalMRProject(project); valid {
		return "https://" + host + "/" + path
	}
	return ""
}

func (r *DeliveryRepo) checkMRClaim(ctx context.Context, c deliverystore.PollClaim, remote string) (bool, error) {
	row := c.Row
	if c.ProjectID == "" || c.RepositoryID == "" || row.RegisteredBy <= 0 || row.IssueID == "" {
		return false, nil
	}
	parsedProject, iid, canonical, valid := domain.ParseDeliveryMRURL(row.MRURL)
	if !valid || parsedProject != row.MRProject || iid != row.MRIID || canonical != row.MRURL || remote == "" || remote != pollRepositoryURL(parsedProject) {
		return false, nil
	}
	key := domain.MRDeliveryKey{Project: row.MRProject, IID: row.MRIID}
	var doc mrDeliveryDoc
	err := r.db.Collection(mrDeliveryStates).FindOne(ctx, idFilter(key)).Decode(&doc)
	if row.State == "" && c.RunID != "" {
		if err == nil || c.Integration != (deliverystore.Integration{}) {
			return false, nil
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return false, err
		}
	} else {
		if err != nil {
			return false, err
		}
		current, err := doc.state()
		if err != nil || current != row || doc.Integration != c.Integration || doc.ProjectID != c.ProjectID || doc.RepositoryID != c.RepositoryID || doc.RunID != c.RunID || doc.WorkBranch != c.WorkBranch {
			return false, err
		}
	}
	var issueRecord issueDoc
	if err := r.db.Collection(issueEntries).FindOne(ctx, idFilter(row.IssueID)).Decode(&issueRecord); err != nil {
		return false, err
	}
	issue, err := issueRecord.issue()
	if err != nil || issueRecord.Deleting || issue.ProjectID != c.ProjectID {
		return false, err
	}
	if c.RunID != "" {
		var receipt issueDispatchReceipt
		if err := r.db.Collection(issueDispatchReceipts).FindOne(ctx, bson.M{"run_id": c.RunID}).Decode(&receipt); err != nil {
			return false, err
		}
		proofs, err := r.dispatchedMRs(ctx, receipt)
		if err != nil || len(proofs) == 0 || issue.LatestTaskID != receipt.TaskID {
			return false, err
		}
		expected := c
		expected.Integration = deliverystore.Integration{}
		expected.Row = domain.MRDeliveryState{MRProject: row.MRProject, MRIID: row.MRIID, MRURL: row.MRURL, IssueID: row.IssueID, RegisteredBy: row.RegisteredBy}
		binding, found := receipt.deliveryRepository(c.RepositoryID)
		if !found || !slices.Contains(proofs, expected) {
			return false, nil
		}
		if i := c.Integration; i != (deliverystore.Integration{}) {
			if !doc.PollVerified || !i.Valid() || row.State != "merged" || row.MergedAt.IsZero() || row.TargetBranch != i.Target || i.Default != domain.NormalizeBranchName(binding.DefaultBranch) || i.Target != domain.NormalizeBranchName(binding.IntegrateBranch) {
				return false, nil
			}
		}
		frozen, _, err := gitwork.GitHTTPRepositoryURL(binding.CloneURL)
		if err != nil || strings.TrimSuffix(frozen, ".git") != remote {
			return false, nil
		}
	} else if !slices.ContainsFunc(issue.DeliveryMRList(), func(m domain.DeliveryMR) bool {
		return m.RepositoryID == c.RepositoryID && m.Project == row.MRProject && m.IID == row.MRIID && m.URL == row.MRURL
	}) {
		return false, nil
	}
	var project projectDoc
	if err := r.db.Collection(projectEntries).FindOne(ctx, idFilter(c.ProjectID)).Decode(&project); err != nil {
		return false, err
	}
	if project.ArchivedAtNS != nil || !project.membership().HasWritableMember(row.RegisteredBy) {
		return false, nil
	}
	repo, err := readRepository(ctx, r.db, c.RepositoryID)
	if err != nil || repo.ProjectID != c.ProjectID {
		return false, err
	}
	if i := c.Integration; i != (deliverystore.Integration{}) && (c.RunID == "" || i.Default != domain.NormalizeBranchName(repo.DefaultBranch) || i.Target != domain.NormalizeBranchName(repo.IntegrateBranch)) {
		return false, nil
	}
	clone, _, err := gitwork.GitHTTPRepositoryURL(repo.CloneURL)
	return err == nil && strings.TrimSuffix(clone, ".git") == remote, nil
}

func (r *DeliveryRepo) RecordMRPoll(ctx context.Context, c deliverystore.PollClaim, remote, state, target string, mergedAt, checkedAt time.Time) error {
	return r.RecordMRObservation(ctx, c, remote, deliverystore.MRObservation{State: state, Target: target, MergedAt: mergedAt, CheckedAt: checkedAt})
}

func (r *DeliveryRepo) RecordMRObservation(ctx context.Context, c deliverystore.PollClaim, remote string, o deliverystore.MRObservation) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (bool, error) {
		checkedAt := o.CheckedAt
		ok, err := r.checkMRClaim(ctx, c, remote)
		if !ok || err != nil {
			return false, err
		}
		if checkedAt.IsZero() || !checkedAt.After(c.Row.CheckedAt) {
			return false, nil
		}
		integration, err := r.integrationFor(ctx, c, o)
		if err != nil {
			return false, err
		}
		checking := c.Integration != (deliverystore.Integration{})
		if checking {
			if integration != c.Integration || !o.MergedAt.Equal(c.Row.MergedAt) || o.Check.ObservedNS < checkedAt.UnixNano() {
				return false, nil
			}
			if ok, err := r.currentMainlineAuthority(ctx, c, o.Check, true); err != nil || !ok {
				return false, err
			}
		} else if o.Check != (deliverystore.MainlineCheck{}) {
			return false, nil
		}
		if c.RunID != "" {
			if err := r.guardDeliveryDispatch(ctx, c.RunID); err != nil {
				return false, err
			}
		}
		// The Issue and project checks above are snapshot reads. Serialize a successful write
		// with Issue reassignment and the project guard shared by membership,
		// archive and repository moves. A change after snapshot creation makes
		// the transaction retry all authorization checks. Denials take no locks.
		previous, err := (&IssuesRepo{db: r.db}).lockIssue(ctx, c.Row.IssueID)
		if err != nil {
			return false, err
		}
		if _, err := (&ProjectsRepo{db: r.db}).lockProject(ctx, c.ProjectID, projectMembershipProjection()); err != nil {
			return false, err
		}
		if c.Row.State == "" {
			doc := mrDeliveryDoc{ID: domain.MRDeliveryKey{Project: c.Row.MRProject, IID: c.Row.MRIID}, IssueID: c.Row.IssueID, URL: c.Row.MRURL, RegisteredBy: c.Row.RegisteredBy, ProjectID: c.ProjectID, RepositoryID: c.RepositoryID, RunID: c.RunID, WorkBranch: c.WorkBranch, State: "unknown", UpdatedAtNS: checkedAt.UnixNano()}
			if _, err := r.db.Collection(mrDeliveryStates).InsertOne(ctx, doc); err != nil {
				return false, err
			}
		}
		key := domain.MRDeliveryKey{Project: c.Row.MRProject, IID: c.Row.MRIID}
		if checking {
			checkedAt = time.Unix(0, o.Check.ObservedNS).UTC()
			fields := bson.M{"mainline": o.Check, "checked_at_ns": o.Check.ObservedNS, "updated_at_ns": o.Check.ObservedNS}
			if o.Check.Base == integration.Merge.MergeSHA {
				fields["last_landing"] = o.Check
			}
			result, err := r.db.Collection(mrDeliveryStates).UpdateOne(ctx, bson.M{"_id": key, "poll_verified": true, "checked_at_ns": c.Row.CheckedAt.UnixNano(), "integration": integration}, bson.M{"$set": fields})
			if err != nil {
				return false, err
			}
			if result.MatchedCount != 1 {
				return false, mongo.ErrNoDocuments
			}
		} else if err := r.recordMRState(ctx, key, o.State, o.Target, o.MergedAt, checkedAt, true, integration); err != nil {
			return false, err
		}
		return true, r.reconcilePolledIssue(ctx, previous, c, checkedAt)
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	return err
}

func (r *DeliveryRepo) guardDeliveryDispatch(ctx context.Context, runID string) error {
	// A replaced receipt or Run must invalidate the provider response.
	for _, guard := range []struct {
		collection string
		filter     any
	}{
		{runSnapshots, idFilter(runID)}, {issueDispatchReceipts, bson.M{"run_id": runID}},
	} {
		result, err := r.db.Collection(guard.collection).UpdateOne(ctx, guard.filter, bson.M{"$inc": bson.M{"write_guard": 1}})
		if err != nil {
			return err
		}
		if result.MatchedCount != 1 {
			return mongo.ErrNoDocuments
		}
	}
	return nil
}
