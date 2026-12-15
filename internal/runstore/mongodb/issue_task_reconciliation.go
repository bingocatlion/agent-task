// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/issuestore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	issueTaskRepairPageSize = 32
	issueTaskRepairPageTime = 2 * time.Second
	issueTaskRepairNextPage = 250 * time.Millisecond
	issueTaskRepairRetry    = 5 * time.Second
	issueTaskRepairInterval = 15 * time.Minute
)

type issueTaskRepairPage struct {
	after        *issueDispatchID
	more         bool
	scanned      int
	repaired     int
	missing      int
	inconsistent int
}

// ReconcileIssueTaskProgress fills historical terminal Task progress after a
// worker upgrade. This job runs independently of readiness and admission.
func (r *RunsRepo) ReconcileIssueTaskProgress(ctx context.Context) {
	var after *issueDispatchID
	var summary issueTaskRepairPage
	for ctx.Err() == nil {
		page, err := r.reconcileIssueTaskProgressPage(ctx, after)
		if ctx.Err() != nil {
			return
		}
		after = page.after
		summary.scanned += page.scanned
		summary.repaired += page.repaired
		summary.missing += page.missing
		summary.inconsistent += page.inconsistent
		delay := issueTaskRepairNextPage
		switch {
		case err != nil:
			log.Printf("MongoDB Issue Task reconciliation page interrupted: %v", err)
			delay = issueTaskRepairRetry
		case !page.more:
			if summary.repaired > 0 || summary.missing > 0 || summary.inconsistent > 0 {
				log.Printf("MongoDB Issue Task reconciliation scanned=%d repaired=%d missing_run=%d inconsistent=%d",
					summary.scanned, summary.repaired, summary.missing, summary.inconsistent)
			}
			// Another pass can find receipts written or settled by an older
			// process during a rolling upgrade, including keys behind this cursor.
			after, summary, delay = nil, issueTaskRepairPage{}, issueTaskRepairInterval
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (r *RunsRepo) reconcileIssueTaskProgressPage(ctx context.Context, after *issueDispatchID) (issueTaskRepairPage, error) {
	page := issueTaskRepairPage{after: after}
	ctx, cancel := context.WithTimeout(ctx, issueTaskRepairPageTime)
	defer cancel()
	filter := bson.D{}
	if after != nil {
		filter = bson.D{{Key: "_id", Value: bson.D{{Key: "$gt", Value: *after}}}}
	}
	// Page the existing _id index itself. A limit on a progress predicate
	// could still scan every already-reconciled document to fill one page.
	opts := options.Find().SetHint("_id_").SetSort(bson.D{{Key: "_id", Value: 1}}).SetLimit(issueTaskRepairPageSize).
		SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "run_id", Value: 1}, {Key: "progress.status", Value: 1}})
	rows, err := r.db.Collection(issueDispatchReceipts).Find(ctx, filter, opts)
	if err != nil {
		return page, err
	}
	var receipts []struct {
		ID       issueDispatchID    `bson:"_id"`
		RunID    string             `bson:"run_id"`
		Progress *issueTaskProgress `bson:"progress,omitempty"`
	}
	if err := rows.All(ctx, &receipts); err != nil || len(receipts) == 0 {
		return page, err
	}
	ids := make([]string, 0, len(receipts))
	for _, receipt := range receipts {
		ids = append(ids, receipt.RunID)
	}
	statuses, err := r.issueTaskRepairRunStatuses(ctx, ids)
	if err != nil {
		return page, err
	}
	for _, receipt := range receipts {
		if err := ctx.Err(); err != nil {
			return page, err
		}
		status, found := statuses[receipt.RunID]
		switch {
		case !found:
			page.missing++
		case domain.TerminalRunStatus(status) && (receipt.Progress == nil || receipt.Progress.Status != issuestore.TaskStatusFromRun(status)):
			changed, err := r.reconcileIssueTaskProgress(ctx, receipt.ID, receipt.RunID)
			if errors.Is(err, errIssueTaskProgressMismatch) {
				page.inconsistent++
			} else if err != nil {
				return page, err
			} else if changed {
				page.repaired++
			}
		}
		last := receipt.ID
		page.after = &last
		page.scanned++
	}
	page.more = len(receipts) == issueTaskRepairPageSize
	return page, nil
}

func (r *RunsRepo) issueTaskRepairRunStatuses(ctx context.Context, runIDs []string) (map[string]string, error) {
	filter := bson.D{{Key: "_id", Value: bson.D{{Key: "$in", Value: runIDs}}}}
	opts := options.Find().SetHint("_id_").SetProjection(bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: 1}})
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, opts)
	if err != nil {
		return nil, err
	}
	var snapshots []struct {
		ID     string `bson:"_id"`
		Status string `bson:"status"`
	}
	if err := rows.All(ctx, &snapshots); err != nil {
		return nil, err
	}
	statuses := make(map[string]string, len(snapshots))
	for _, snapshot := range snapshots {
		statuses[snapshot.ID] = snapshot.Status
	}
	return statuses, nil
}

func (r *RunsRepo) reconcileIssueTaskProgress(ctx context.Context, receiptID issueDispatchID, runID string) (bool, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) (bool, error) {
		var snapshot runSnapshot
		if err := r.lockRun(ctx, runID, nil, &snapshot); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return false, nil
			}
			return false, err
		}
		if !domain.TerminalRunStatus(snapshot.LeaseState.Status) {
			return false, nil
		}
		run, err := snapshot.decodeHeader()
		if err != nil {
			return false, fmt.Errorf("%w: invalid terminal Run header", errIssueTaskProgressMismatch)
		}
		var receipt issueDispatchReceipt
		err = r.db.Collection(issueDispatchReceipts).FindOne(ctx, idFilter(receiptID)).Decode(&receipt)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return r.storeIssueTaskProgress(ctx, receipt, run, true)
	})
}
