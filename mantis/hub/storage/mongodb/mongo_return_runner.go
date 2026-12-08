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

var mongoReturnRunnerCollections = []string{runnerBindingCollection, runnerDispatchCollection}

// StagePostgresReturnRunner restores settled executions and scheduler policy without starting any runs.
func (s *Store) StagePostgresReturnRunner(ctx context.Context, targetID string, core storage.MongoReturnCore) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	frozen := core.Source.PostgresReturn
	base, _, err := mongoReturnCoreDocuments(ctx, core)
	if err != nil {
		return empty, err
	}
	if _, err := projectMongoReturnReviews(base, frozen.Tenant, core.Reviews); err != nil {
		return empty, err
	}
	if _, err := projectMongoReturnHistory(base, frozen.Tenant, core.History); err != nil {
		return empty, err
	}
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: core.Source.SourceSHA256}
	documents := maps.Clone(base)
	rows, err := projectMongoReturnRunner(ctx, documents, frozen.Tenant, core.Runner)
	if err != nil {
		return empty, err
	}
	return s.runMongoReturnStage(ctx, wanted, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnRunner(ctx, wanted, core.Source.Rows, base, documents, &rows)
	})
}

func (s *Store) stageMongoReturnRunner(ctx context.Context, wanted storage.MongoReturnReservation, source map[string]int64,
	base, documents map[string][]any, rows *mongoReturnRunnerRows) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Registrations == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return registrations before staging Runner history.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	receipt, err := mongoReturnRunnerReceipt(source, gate.Registrations.Deferred, rows)
	if err != nil {
		return empty, err
	}
	if err := s.validateMongoReturnRunnerReferences(ctx, rows.archive); err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	checked := []string{projectCollection, taskCollection, runnerBindingCollection, runnerDispatchCollection}
	if gate.Runner != nil {
		if !maps.Equal(gate.Runner.Copied, receipt.Copied) || !maps.Equal(gate.Runner.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return Runner receipt differs from the verified source.")
		}
		return result, s.checkMongoReturnRows(ctx, checked, documents)
	}
	gate, err = s.lockMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnHistoryRows(ctx, base); err != nil {
		return empty, err
	}
	if err := s.writeMongoReturnRunnerState(ctx, rows); err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnRows(ctx, []string{projectCollection, taskCollection}, documents); err != nil {
		return empty, err
	}
	return result, s.writeMongoReturnRows(ctx, gate, "runner", mongoReturnRunnerCollections, documents, receipt)
}

func mongoReturnRunnerReceipt(source, previous map[string]int64, rows *mongoReturnRunnerRows) (mongoReturnDataReceipt, error) {
	if source["runner_dispatch_outbox"] != 0 || source["task_dispatch_occupancy"] != 0 {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return has outstanding Runner work.")
	}
	counts := map[string]int64{runnerBindingCollection: int64(len(rows.archive.runnerBindings)),
		runnerDispatchCollection: int64(len(rows.archive.runnerDispatches)), "runner_auto_policies": int64(len(rows.projects))}
	deferred := maps.Clone(previous)
	for name, count := range counts {
		if count != source[name] || count != previous[name] {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return Runner count differs for "+name+".")
		}
		delete(deferred, name)
	}
	var responses int64
	for _, row := range rows.archive.runnerDispatches {
		if len(row.TerminalResponse) != 0 {
			responses++
		}
	}
	if responses > 0 {
		remaining := deferred["command_receipts"] - responses
		if remaining < 0 {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return has fewer command receipts than Runner terminal responses.")
		}
		if remaining == 0 {
			delete(deferred, "command_receipts")
		} else {
			deferred["command_receipts"] = remaining
		}
		counts["runner_terminal_receipts"] = responses
	}
	counts["tasks.runner_retry_required"] = int64(len(rows.tasks))
	return mongoReturnDataReceipt{Copied: counts, Deferred: deferred}, nil
}

func (s *Store) validateMongoReturnRunnerReferences(ctx context.Context, projection mongoArchiveRows) error {
	grantKeys := make(map[grantID]bool)
	credentialKeys := make(map[credentialID]bool)
	for id, project := range projection.projects {
		if policy := project.State.RunnerPolicy; policy != nil {
			grantKeys[grantID{Tenant: id.Tenant, Project: id.Project, Actor: policy.Value.AgentID}] = true
		}
	}
	for id, row := range projection.runnerDispatches {
		credentialKeys[credentialID{Tenant: id.Scope.Tenant, Digest: row.CredentialDigest}] = true
	}
	projection.grants = make(map[grantID]managedGrant)
	projection.credentials = make(map[credentialID]archivedMongoCredential)
	for id := range grantKeys {
		var row managedGrant
		if err := s.readAuthority(ctx, grantCollection, bson.D{{Key: "_id", Value: id}}, &row); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return mongoReturnCoreMismatch(grantCollection)
			}
			return err
		}
		projection.grants[id] = row
	}
	for id := range credentialKeys {
		var row archivedMongoCredential
		if err := s.readAuthority(ctx, credentialCollection, bson.D{{Key: "_id", Value: id}}, &row); err != nil {
			if errors.Is(err, mongo.ErrNoDocuments) {
				return mongoReturnCoreMismatch(credentialCollection)
			}
			return err
		}
		projection.credentials[id] = row
	}
	projection.unmapped = make(map[string]int)
	if _, err := projection.projectRunner(ctx); err != nil {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return Runner records are inconsistent: "+err.Error())
	}
	if len(projection.unmapped) != 0 {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return Runner records have unsettled work or unverifiable retry state.")
	}
	return nil
}

func (s *Store) writeMongoReturnRunnerState(ctx context.Context, rows *mongoReturnRunnerRows) error {
	for _, row := range rows.projects {
		result, err := s.db.Collection(projectCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: row.State.ID}}, row)
		if err != nil {
			return err
		}
		if result.MatchedCount != 1 {
			return mongoReturnCoreMismatch(projectCollection)
		}
	}
	return s.replaceMongoReturnTasks(ctx, rows.tasks)
}
