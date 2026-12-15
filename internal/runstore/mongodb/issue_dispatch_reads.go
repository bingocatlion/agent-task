// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"cmp"
	"context"
	"slices"

	"agentflow/internal/domain"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// IssueDispatchRuns returns original runs in the authorized issue scope. A
// project move cannot expose history with a different frozen project.
func (r *FixedTargetLifecycle) IssueDispatchRuns(ctx context.Context, issueID, projectID string) ([]domain.Run, error) {
	return transaction(ctx, r.db.Client(), func(ctx context.Context) ([]domain.Run, error) {
		issues := IssuesRepo{db: r.db}
		if _, err := issues.issueContentHeader(ctx, issueID, &projectID); err != nil {
			return nil, err
		}
		filter := bson.D{
			{Key: "access.issue_id", Value: issueID},
			{Key: "parent_run_id", Value: ""},
			{Key: "project_id", Value: bson.D{{Key: "$in", Value: bson.A{projectID, ""}}}},
		}
		rows, err := r.db.Collection(runSnapshots).Find(ctx, filter)
		if err != nil {
			return nil, err
		}
		defer rows.Close(ctx)
		runs := make([]domain.Run, 0)
		for rows.Next(ctx) {
			var doc runSnapshot
			if err := rows.Decode(&doc); err != nil {
				return nil, err
			}
			run, err := doc.decodeHeader()
			if err != nil {
				return nil, err
			}
			if run.ExecutionContext.IssueID == issueID && run.ExecutionContext.ParentRunID == "" && !run.IsWorkspace() {
				runs = append(runs, run)
			}
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		slices.SortFunc(runs, func(a, b domain.Run) int {
			if order := b.CreatedAt.Compare(a.CreatedAt); order != 0 {
				return order
			}
			return cmp.Compare(b.ID, a.ID)
		})
		return runs, nil
	})
}
