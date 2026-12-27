// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/issuestore"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

var _ runstore.WorkflowRunReader = (*RunsRepo)(nil)
var _ issuestore.WorkflowBindingReader = (*IssuesRepo)(nil)
var _ workflowstore.SnapshotDeleter = (*WorkflowsRepo)(nil)

func (r *RunsRepo) ActiveWorkflowRunCount(ctx context.Context, id string) (int, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	filter := bson.D{{Key: "status", Value: bson.D{{Key: "$in", Value: bson.A{"running", "waiting", "queued"}}}}}
	opts := options.Find().SetProjection(bson.D{{Key: "payload", Value: 1}, {Key: "_id", Value: 0}})
	rows, err := r.db.Collection(runSnapshots).Find(ctx, filter, opts)
	if err != nil {
		return 0, err
	}
	defer rows.Close(ctx)
	count := 0
	for rows.Next(ctx) {
		var entry struct {
			Payload []byte `bson:"payload"`
		}
		var run struct {
			WorkflowID string `json:"workflowId"`
		}
		if err := rows.Decode(&entry); err != nil {
			return 0, err
		}
		if err := json.Unmarshal(entry.Payload, &run); err != nil {
			return 0, err
		}
		if run.WorkflowID == id {
			count++
		}
	}
	return count, rows.Err()
}

func openIssueWorkflowIDs(issue domain.Issue) []string {
	if issue.Status == "closed" {
		return nil
	}
	ids := make([]string, 0, len(issue.SOPBindings)+1)
	if id := strings.TrimSpace(issue.WorkflowID); id != "" {
		ids = append(ids, id)
	}
	for _, binding := range issue.SOPBindings {
		if id := strings.TrimSpace(binding.WorkflowID); id != "" && !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func (r *IssuesRepo) OpenWorkflowIssueIDs(ctx context.Context, workflowID string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	opts := options.Find().SetProjection(bson.D{{Key: "images", Value: 0}})
	rows, err := r.db.Collection(issueEntries).Find(ctx, bson.D{}, opts)
	if err != nil {
		return nil, err
	}
	defer rows.Close(ctx)
	var ids []string
	for rows.Next(ctx) {
		var doc issueDoc
		if err := rows.Decode(&doc); err != nil {
			return nil, err
		}
		issue, err := doc.issue()
		if err != nil {
			return nil, err
		}
		if slices.Contains(openIssueWorkflowIDs(issue), workflowID) {
			ids = append(ids, doc.ID)
		}
	}
	slices.Sort(ids)
	return ids, rows.Err()
}

func (r *WorkflowsRepo) DeleteWorkflowForSnapshot(ctx context.Context, expected domain.WorkflowDefinition) error {
	_, err := transaction(ctx, r.db.Client(), func(ctx context.Context) (struct{}, error) {
		var zero struct{}
		if expected.ProjectID != "" {
			projects := ProjectsRepo{db: r.db}
			if _, err := projects.lockProject(ctx, expected.ProjectID, bson.D{{Key: "_id", Value: 1}}); err != nil {
				if errors.Is(err, mongo.ErrNoDocuments) {
					return zero, apperr.New(apperr.Conflict, "LOOP 所属项目已变更")
				}
				return zero, err
			}
		}
		effective, err := r.resolveWorkflowDoc(ctx, expected.ID)
		if errors.Is(err, mongo.ErrNoDocuments) {
			return zero, apperr.New(apperr.NotFound, "workflow not found")
		}
		if err != nil {
			return zero, err
		}
		doc, current, err := r.lockLiveWorkflow(ctx, effective.ID)
		if err != nil {
			return zero, err
		}
		if err := workflowstore.CheckSnapshot(&expected, current); err != nil {
			return zero, err
		}
		if current.Generic {
			return zero, apperr.New(apperr.Conflict, "通用模板不可删除")
		}
		runs := RunsRepo{db: r.db}
		active, err := runs.ActiveWorkflowRunCount(ctx, current.ID)
		if err != nil {
			return zero, err
		}
		if active > 0 {
			return zero, apperr.New(apperr.Conflict, "该 LOOP 还有进行中的运行，请先终止后再删除")
		}
		issues := IssuesRepo{db: r.db}
		bound, err := issues.OpenWorkflowIssueIDs(ctx, current.ID)
		if err != nil {
			return zero, err
		}
		if len(bound) > 0 {
			return zero, apperr.New(apperr.Conflict, "该 LOOP 仍被未关闭的需求绑定")
		}
		return zero, r.tombstoneWorkflow(ctx, doc)
	})
	return err
}

// Private workflows share the dispatch project's write fence with deletion.
// Shared and unscoped workflows instead use the workflow document's fence
// when a reference is admitted outside the owning project.
func (r *WorkflowsRepo) workflowForReference(ctx context.Context, id, projectID string) (domain.WorkflowDefinition, bool, error) {
	doc, err := r.resolveWorkflowDoc(ctx, id)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.WorkflowDefinition{}, false, nil
	}
	if err != nil {
		return domain.WorkflowDefinition{}, false, err
	}
	wf, err := doc.definition()
	if errors.Is(err, mongo.ErrNoDocuments) {
		return domain.WorkflowDefinition{}, false, apperr.New(apperr.Conflict, "该 LOOP 已删除")
	}
	if err != nil {
		return domain.WorkflowDefinition{}, false, err
	}
	if !wf.Generic && (wf.ProjectID == "" || wf.ProjectID != projectID) {
		_, wf, err = r.lockLiveWorkflow(ctx, doc.ID)
	}
	return wf, true, err
}

func (r *IssuesRepo) fenceNewWorkflowBindings(ctx context.Context, issue, previous domain.Issue) error {
	ids := openIssueWorkflowIDs(issue)
	if len(ids) == 0 {
		return nil
	}
	if issue.ProjectID == previous.ProjectID {
		old := openIssueWorkflowIDs(previous)
		ids = slices.DeleteFunc(ids, func(id string) bool { return slices.Contains(old, id) })
	}
	if len(ids) == 0 {
		return nil
	}
	// Legacy internal imports may supply a default LOOP before seeding the
	// catalog. Only fence projects present in the catalog, and still reject
	// bindings to a known workflow tombstone.
	projects := ProjectsRepo{db: r.db}
	if _, err := projects.lockProject(ctx, issue.ProjectID, bson.D{{Key: "_id", Value: 1}}); err != nil && !errors.Is(err, mongo.ErrNoDocuments) {
		return err
	}
	workflows := WorkflowsRepo{db: r.db}
	for _, id := range ids {
		if _, _, err := workflows.workflowForReference(ctx, id, issue.ProjectID); err != nil {
			return err
		}
	}
	return nil
}

type dispatchWorkflowFenceKey struct {
	id, project, ownerProject string
	revision                  int
	shared                    bool
}

func (r *RunsRepo) fenceNewDispatchWorkflow(ctx context.Context, run domain.Run, cache map[dispatchWorkflowFenceKey]bool) error {
	proposed := run.WorkflowSnapshot
	if proposed.ID == "" || proposed.Generic || proposed.Revision == 0 {
		return nil
	}
	if proposed.ID != run.WorkflowID {
		return runstore.ErrRunDispatchConflict
	}
	key := dispatchWorkflowFenceKey{id: proposed.ID, project: run.ExecutionContext.ProjectID,
		ownerProject: proposed.ProjectID, revision: proposed.Revision, shared: proposed.Shared}
	if cache[key] {
		return nil
	}
	workflows := WorkflowsRepo{db: r.db}
	current, found, err := workflows.workflowForReference(ctx, proposed.ID, key.project)
	if problem, ok := apperr.As(err); ok && (problem.Kind == apperr.NotFound || problem.Kind == apperr.Conflict) {
		return runstore.ErrRunDispatchConflict
	}
	if err != nil {
		return err
	}
	if !found || workflowstore.CheckSnapshot(&proposed, current) != nil {
		return runstore.ErrRunDispatchConflict
	}
	if cache != nil {
		cache[key] = true
	}
	return nil
}
