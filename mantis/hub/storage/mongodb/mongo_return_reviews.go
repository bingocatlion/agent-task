// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"maps"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

type mongoReturnReviewProjection struct {
	tasks []taskDocument
}

// StagePostgresReturnReviews attaches the original submission and pending checklist records in one frozen transaction.
func (s *Store) StagePostgresReturnReviews(ctx context.Context, targetID string, core storage.MongoReturnCore) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	documents, _, err := mongoReturnCoreDocuments(ctx, core)
	if err != nil {
		return empty, err
	}
	frozen := core.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: core.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnReviews(ctx, wanted, documents, core)
	})
}

func (s *Store) stageMongoReturnReviews(ctx context.Context, wanted storage.MongoReturnReservation, base map[string][]any,
	core storage.MongoReturnCore) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Authority == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return authority before staging reviews.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	// A transaction retry starts with the original task documents again.
	documents := maps.Clone(base)
	projection, err := projectMongoReturnReviews(documents, wanted.Tenant, core.Reviews)
	if err != nil {
		return empty, err
	}
	receipt, err := mongoReturnReviewReceipt(gate.Authority.Deferred, core.Reviews)
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if err := s.checkMongoReturnReviewCredentials(ctx, projection.tasks); err != nil {
		return empty, err
	}
	if gate.Reviews != nil {
		if !maps.Equal(gate.Reviews.Copied, receipt.Copied) || !maps.Equal(gate.Reviews.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return reviews receipt differs from the verified source.")
		}
		if gate.History != nil {
			if _, err := projectMongoReturnHistory(documents, wanted.Tenant, core.History); err != nil {
				return empty, err
			}
		}
		if gate.Runner != nil {
			if _, err := projectMongoReturnRunner(ctx, documents, wanted.Tenant, core.Runner); err != nil {
				return empty, err
			}
		}
		if err := s.checkMongoReturnRows(ctx, mongoReturnCoreCollections, documents); err != nil {
			return empty, err
		}
		return result, s.checkMongoReturnRows(ctx, []string{writebackCollection}, documents)
	}
	gate, err = s.lockMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnRows(ctx, mongoReturnCoreCollections, base); err != nil {
		return empty, err
	}
	if err := s.replaceMongoReturnTasks(ctx, projection.tasks); err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnRows(ctx, []string{taskCollection}, documents); err != nil {
		return empty, err
	}
	return result, s.writeMongoReturnRows(ctx, gate, "reviews", []string{writebackCollection}, documents, receipt)
}

func projectMongoReturnReviews(documents map[string][]any, tenant string, reviews storage.MongoReturnReviews) (mongoReturnReviewProjection, error) {
	var projection mongoReturnReviewProjection
	invalid := fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid review or checklist writeback.")
	tasks := make(map[taskID]taskDocument, len(documents[taskCollection]))
	for _, value := range documents[taskCollection] {
		doc := value.(taskDocument)
		tasks[doc.ID] = doc
	}
	for _, proof := range reviews.Submissions {
		id := returnReviewTaskID(tenant, proof.Project, proof.TaskID)
		doc, found := tasks[id]
		if !found || doc.Submission != nil || !identifier.MatchString(proof.Author) || !storage.ValidSHA256(proof.CredentialDigest) ||
			proof.Revision < 1 || proof.Revision != doc.Value.Revision {
			return projection, invalid
		}
		doc.Submission = &taskSubmission{Agent: proof.Author, CredentialDigest: proof.CredentialDigest, Revision: proof.Revision}
		tasks[id] = doc
	}
	for _, preference := range reviews.Preferences {
		id := returnReviewTaskID(tenant, preference.Project, preference.TaskID)
		doc := tasks[id]
		if doc.Submission == nil || doc.Preference != nil || doc.Submission.Agent != preference.AgentID ||
			doc.Submission.CredentialDigest != preference.CredentialDigest ||
			(doc.Value.Status != "todo" && doc.Value.Status != "blocked") || preference.Until.IsZero() {
			return projection, invalid
		}
		until, beforeMillis := authorityClockTime(preference.Until)
		doc.Preference = &taskPreference{Agent: preference.AgentID, Until: until, UntilBeforeMillisecond: beforeMillis}
		tasks[id] = doc
	}
	seen := make(map[writebackID]bool, len(reviews.Writebacks))
	for _, item := range reviews.Writebacks {
		id := returnReviewTaskID(tenant, item.Project, item.TaskID)
		doc, found := tasks[id]
		plan := planID{Scope: id.Scope, Change: item.Change}
		key := writebackID{Scope: plan.Scope, Change: plan.Change, Task: item.TaskID}
		intent := writebackIntent{ID: key, SpecKey: item.SpecKey, Revision: item.Revision}
		if !found || seen[key] || doc.Fingerprint != item.Fingerprint || !matchesWritebackIntent(plan, doc, intent) {
			return projection, invalid
		}
		seen[key] = true
		documents[writebackCollection] = append(documents[writebackCollection], intent)
	}
	enriched := make([]any, 0, len(tasks))
	for _, value := range documents[taskCollection] {
		doc := tasks[value.(taskDocument).ID]
		enriched = append(enriched, doc)
		if doc.Submission != nil {
			projection.tasks = append(projection.tasks, doc)
		}
	}
	documents[taskCollection] = enriched
	return projection, nil
}

func returnReviewTaskID(tenant, project, task string) taskID {
	return taskID{Scope: projectID{Tenant: tenant, Project: project}, Task: task}
}

func mongoReturnReviewReceipt(previous map[string]int64, reviews storage.MongoReturnReviews) (mongoReturnDataReceipt, error) {
	submissions, preferences, writebacks := int64(len(reviews.Submissions)), int64(len(reviews.Preferences)), int64(len(reviews.Writebacks))
	deferred := make(map[string]int64, len(previous))
	maps.Copy(deferred, previous)
	for relation, count := range map[string]int64{"tasks.submission_provenance": submissions, "tasks.rework_preference": preferences,
		"scylla_task_credential_provenance": reviews.StoredProvenanceRows, "writeback_outbox": writebacks} {
		if deferred[relation] < count {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return review counts do not match the verified source.")
		}
		if deferred[relation] == count {
			delete(deferred, relation)
		} else {
			deferred[relation] -= count
		}
	}
	copied := map[string]int64{"task_submissions": submissions, "task_rework_preferences": preferences, writebackCollection: writebacks}
	if reviews.RunnerRecovered > 0 {
		copied["runner_submissions_recovered_from_history"] = reviews.RunnerRecovered
	}
	return mongoReturnDataReceipt{Copied: copied, Deferred: deferred}, nil
}

func (s *Store) checkMongoReturnReviewCredentials(ctx context.Context, tasks []taskDocument) error {
	checked := make(map[credentialID]credentialAuthority)
	for _, task := range tasks {
		submission := task.Submission
		id := credentialID{Tenant: task.ID.Scope.Tenant, Digest: submission.CredentialDigest}
		authority, found := checked[id]
		if !found {
			var row credentialDocument
			err := s.db.Collection(credentialCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return mongoReturnCoreMismatch(credentialCollection)
			}
			if err != nil {
				return err
			}
			authority = row.Authority
			checked[id] = authority
		}
		if authority.Actor != submission.Agent || authority.Project != task.ID.Scope.Project {
			return mongoReturnCoreMismatch(credentialCollection)
		}
	}
	return nil
}
