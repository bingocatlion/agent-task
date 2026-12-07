// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const reviewKind = "review-task"
const writebackCollection = "task_writebacks"

type writebackID struct {
	Scope  projectID `bson:",inline"`
	Change string    `bson:"change"`
	Task   string    `bson:"task"`
}

type writebackIntent struct {
	ID       writebackID `bson:"_id"`
	SpecKey  string      `bson:"spec_key"`
	Revision int64       `bson:"revision"`
}

// Review decides one inspected submission and commits its event, note and request receipt.
func (s *Store) Review(ctx context.Context, in storage.TaskReview) (storage.TaskReviewResult, error) {
	var empty storage.TaskReviewResult
	if err := validateTaskAccess(in.TaskAccess); err != nil {
		return empty, err
	}
	if (in.Verdict != "approve" && in.Verdict != "reject") || len(in.Note) > 16*1024 ||
		!storage.ValidTaskText(in.Note) || (in.Verdict == "reject" && strings.TrimSpace(in.Note) == "") {
		return empty, fault("VALIDATION", "Supply an approval or rejection. A rejection requires feedback.")
	}
	if in.Revision < 0 || (in.Revision == 0 && in.RequestID != "") || (in.Revision > 0 && !identifier.MatchString(in.RequestID)) {
		return empty, fault("VALIDATION", "Supply both a positive submission revision and a valid review request ID.")
	}
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskReview)
	fingerprint, err := in.ReceiptFingerprint()
	if err != nil {
		return empty, err
	}
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(in.ProjectKey), in.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.TaskReviewResult, error) {
		actor, project, err := s.fenceReviewProject(ctx, in.ProjectKey, in.Credential)
		if err != nil {
			return empty, err
		}
		key := receiptID{Scope: project.ID, Principal: actor.ID, Kind: reviewKind, Request: in.RequestID}
		if in.RequestID != "" {
			if prior, found, err := readTaskResultReceipt[storage.TaskReviewResult](ctx, s, key, fingerprint); found || err != nil {
				if err == nil && (prior.TaskID != in.TaskID || prior.Revision != in.Revision || prior.Task == nil) {
					return empty, errors.New("MongoDB review receipt does not match the original submission")
				}
				return prior, err
			}
		} else if !actor.Owner {
			return empty, fault("VALIDATION", "A Reviewer must provide the inspected submission revision and request ID.")
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		out, err := s.publishReview(ctx, &project, in, actor)
		if err != nil || in.RequestID == "" {
			return out, err
		}
		return out, saveTaskResultReceipt(ctx, s, key, fingerprint, out)
	})
}

// fenceReviewProject checks current Reviewer authority before it accesses any receipt.
func (s *Store) fenceReviewProject(ctx context.Context, key storage.ProjectKey, credential string) (storage.RuntimeActor, projectState, error) {
	actor, err := s.fenceActor(ctx, key.Tenant, key.Project, credential)
	if err != nil {
		return actor, projectState{}, err
	}
	if !actor.Owner && !actor.Reviewer {
		return actor, projectState{}, fault("FORBIDDEN", "A separately authorized Owner or Reviewer is required.")
	}
	project, err := s.fenceLeaseProject(ctx, key)
	if err != nil || actor.Owner {
		return actor, project, err
	}
	_, err = s.workerCredentialDeadline(ctx, project, credential)
	return actor, project, err
}

// ReviewBatch commits each independently inspected item and reports outcomes in input order.
func (s *Store) ReviewBatch(ctx context.Context, in storage.TaskReviewBatch) ([]storage.TaskReviewItemResult, error) {
	if !identifier.MatchString(in.Tenant) || !identifier.MatchString(in.Project) || len(in.Items) < 1 ||
		len(in.Items) > storage.MaxReviewBatchSize {
		return nil, fault("VALIDATION", "Supply a valid project and between 1 and 100 review items.")
	}
	authority := storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	if _, err := runTransaction(authority, s.db.Client(), "", func(ctx context.Context) (bool, error) {
		_, _, err := s.fenceReviewProject(ctx, in.ProjectKey, in.Credential)
		return err == nil, err
	}); err != nil {
		return nil, err
	}
	out := make([]storage.TaskReviewItemResult, 0, len(in.Items))
	for _, item := range in.Items {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		result := storage.TaskReviewItemResult{TaskID: item.TaskID}
		if item.Revision <= 0 {
			result.Error = &storage.TaskClaimError{Code: "VALIDATION", Message: "A submission revision is required for each batch item."}
		} else {
			decision, err := s.Review(ctx, storage.TaskReview{
				TaskAccess: storage.TaskAccess{ProjectKey: in.ProjectKey, TaskID: item.TaskID, Credential: in.Credential},
				Verdict:    item.Verdict, Note: item.Note, Revision: item.Revision, RequestID: item.RequestID})
			if err == nil {
				result.Decision = &decision
			} else if !errors.As(err, &result.Error) {
				if ctx.Err() != nil {
					return out, ctx.Err()
				}
				result.Error = &storage.TaskClaimError{Code: "INTERNAL", Message: "Could not complete this review."}
			}
		}
		out = append(out, result)
	}
	return out, nil
}

// publishReview checks submission provenance and atomically applies the review effects.
func (s *Store) publishReview(ctx context.Context, project *projectState, in storage.TaskReview, actor storage.RuntimeActor) (storage.TaskReviewResult, error) {
	var empty storage.TaskReviewResult
	task, err := s.readClaimTask(ctx, project.ID, in.TaskID)
	if err != nil {
		return empty, err
	}
	row := &task.Value
	if row.Status != "review" || (in.Revision > 0 && in.Revision != row.Revision) {
		return empty, fault("CONFLICT", "This submission is no longer awaiting review at the inspected version.")
	}
	submission := task.Submission
	if submission == nil || submission.Agent == "" || submission.Revision <= 0 || submission.Revision != row.Revision || row.Version == math.MaxInt64 {
		return empty, errors.New("MongoDB task has inconsistent submission provenance")
	}
	if submission.Agent == actor.ID {
		return empty, fault("FORBIDDEN", "The submitter cannot review this task.")
	}
	if in.Revision == 0 && slices.ContainsFunc(row.Notes, func(note storage.RuntimeNote) bool {
		return note.Kind == "review_approve" || note.Kind == "review_reject"
	}) {
		return empty, fault("CONFLICT", "A resubmission requires its current submission revision.")
	}
	row.Version++
	task.Preference = nil
	if in.Verdict == "approve" {
		row.Status = "done"
		if err := s.queueApprovedWriteback(ctx, *project, task); err != nil {
			return empty, err
		}
		if row.Source == "openspec" {
			row.SyncStatus = "pending"
		}
	} else {
		row.Status = "todo"
		task.Preference = &taskPreference{Agent: submission.Agent, Until: project.LeaseClock.Add(storage.DefaultTaskPreference)}
		if err := s.reopenDependentTasks(ctx, project, *row, actor.ID); err != nil {
			return empty, err
		}
	}
	note := in.Note
	if note == "" {
		note = "Reviewer verdict: " + in.Verdict
		if actor.Owner {
			note = "Owner verdict: " + in.Verdict
		}
	}
	kind := "review_" + in.Verdict
	if err := s.appendTaskTimeline(ctx, project, row, actor.ID, actor.ID, kind, kind, note); err != nil {
		return empty, err
	}
	if err := s.writeLeaseTask(ctx, task); err != nil {
		return empty, err
	}
	if err := s.readReviewedTaskDependencies(ctx, *project, row); err != nil {
		return empty, err
	}
	return storage.TaskReviewResult{TaskID: row.ID, Status: row.Status, Version: row.Version, Revision: row.Revision, Task: row}, nil
}

// queueApprovedWriteback records pending Git work inside the review transaction.
func (s *Store) queueApprovedWriteback(ctx context.Context, project projectState, task taskDocument) error {
	row := task.Value
	if row.Source != "openspec" {
		return nil
	}
	if !identifier.MatchString(row.Change) || !identifier.MatchString(row.Key) || !storage.ValidSHA256(task.Fingerprint) {
		return errors.New("MongoDB approved task has invalid OpenSpec coordinates")
	}
	intent := writebackIntent{ID: writebackID{Scope: project.ID, Change: row.Change, Task: row.ID}, SpecKey: row.Key, Revision: row.Revision}
	_, err := s.db.Collection(writebackCollection).InsertOne(ctx, intent)
	return err
}

// reopenDependentTasks records a dependency change while preserving any downstream lease.
func (s *Store) reopenDependentTasks(ctx context.Context, project *projectState, upstream storage.RuntimeTask, reviewer string) error {
	filter := append(activeDependencyFilter(project.ID), bson.E{Key: "_id.prerequisite", Value: upstream.ID})
	query := options.Find().SetSort(bson.D{{Key: "_id.task", Value: 1}})
	edges, err := s.readDependencyEdges(ctx, filter, query)
	if err != nil {
		return err
	}
	for _, edge := range edges {
		dependent, err := s.readClaimTask(ctx, project.ID, edge.ID.TaskRef.Task)
		if err != nil {
			return err
		}
		row := &dependent.Value
		if row.Status != "doing" && row.Status != "review" {
			continue
		}
		if err := s.appendTaskTimeline(ctx, project, row, reviewer, "system", "dependency_reopened", "dependency_reopened", "Dependency returned for review: "+upstream.Key); err != nil {
			return err
		}
		if err := s.writeLeaseTask(ctx, dependent); err != nil {
			return err
		}
	}
	return nil
}

// appendTaskTimeline uses the same cursor for the project event and its timeline note.
func (s *Store) appendTaskTimeline(ctx context.Context, project *projectState, row *storage.RuntimeTask, actor, author, event, kind, body string) error {
	if err := s.appendLeaseEvent(ctx, project, row.ID, actor, event, row.Status); err != nil {
		return err
	}
	row.Notes = append(row.Notes, storage.RuntimeNote{ID: project.EventCursor, Author: author, Kind: kind, Body: body, Created: project.LeaseClock.UTC()})
	return nil
}

// readReviewedTaskDependencies returns current prerequisites in the original review result.
func (s *Store) readReviewedTaskDependencies(ctx context.Context, project projectState, row *storage.RuntimeTask) error {
	filter := append(activeDependencyFilter(project.ID), bson.E{Key: "_id.task", Value: row.ID})
	edges, err := s.readDependencyEdges(ctx, filter, options.Find().SetSort(bson.D{{Key: "_id.prerequisite", Value: 1}}))
	if err != nil {
		return err
	}
	row.Dependencies = nil
	for _, edge := range edges {
		prior, err := s.readClaimTask(ctx, project.ID, edge.ID.Prerequisite)
		if err != nil {
			return err
		}
		row.Dependencies = append(row.Dependencies, runtimeDependency(prior.Value, project.UnblockOn))
	}
	return nil
}
