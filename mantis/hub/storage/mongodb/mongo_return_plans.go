// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"maps"
	"strconv"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnPlanRelations = []string{planPreviewCollection, planStageCollection, "plan_stage_files", planConflictCollection}

type mongoReturnLinkedPreview struct {
	expected, published int64
	manifest            string
}

type mongoReturnStageFiles struct {
	preview string
	proofs  map[string]storage.PlanStageFileProof
	seen    map[string]bool
}

type mongoReturnPlanRows struct {
	tenant    string
	write     bool
	projects  map[projectID]bool
	versions  map[planID]int64
	previews  map[planResourceID]mongoReturnLinkedPreview
	stages    map[planResourceID]mongoReturnStageFiles
	conflicts map[planResourceID]bool
	copied    map[string]int64
}

// StagePostgresReturnPlans restores protected OpenSpec drafts behind the reserved target's write fence.
func (s *Store) StagePostgresReturnPlans(ctx context.Context, targetID string, source storage.MongoReturnPlans) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	if s.contentKeys == nil {
		return empty, fault("VALIDATION", "The MongoDB return destination requires its content keyring.")
	}
	if source.Previews == nil || source.Stages == nil || source.Files == nil || source.Conflicts == nil {
		return empty, fault("SOURCE_MISMATCH", "The PostgreSQL return plan streams are incomplete.")
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnPlans(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnPlans(ctx context.Context, wanted storage.MongoReturnReservation, source storage.MongoReturnPlans) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Graphs == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return graphs before staging OpenSpec history.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	write := gate.Plans == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	}
	rows := mongoReturnPlanRows{tenant: wanted.Tenant, write: write, projects: make(map[projectID]bool), versions: make(map[planID]int64),
		previews: make(map[planResourceID]mongoReturnLinkedPreview), stages: make(map[planResourceID]mongoReturnStageFiles), conflicts: make(map[planResourceID]bool),
		copied: map[string]int64{planBundlePartCollection: 0}}
	if err := s.walkMongoReturnPlans(ctx, source, &rows); err != nil {
		return empty, err
	}
	receipt, err := mongoReturnPlansReceipt(source.Source.Rows, gate.Graphs.Deferred, rows)
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		if !maps.Equal(gate.Plans.Copied, receipt.Copied) || !maps.Equal(gate.Plans.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return plan receipt differs from the verified source.")
		}
		return result, nil
	}
	return result, s.writeMongoReturnRows(ctx, gate, "plans", nil, nil, receipt)
}

func (s *Store) walkMongoReturnPlans(ctx context.Context, source storage.MongoReturnPlans, rows *mongoReturnPlanRows) error {
	if err := source.Previews(ctx, func(value storage.MongoReturnPlanPreview) error {
		return s.stageMongoReturnPlanPreview(ctx, rows, value)
	}); err != nil {
		return err
	}
	if err := source.Stages(ctx, func(value storage.MongoReturnPlanStage) error {
		return s.stageMongoReturnPlanManifest(ctx, rows, value)
	}); err != nil {
		return err
	}
	if err := source.Files(ctx, func(value storage.MongoReturnPlanFile) error { return s.stageMongoReturnPlanFile(ctx, rows, value) }); err != nil {
		return err
	}
	if err := source.Conflicts(ctx, func(value storage.MongoReturnPlanConflict) error {
		return s.stageMongoReturnPlanConflict(ctx, rows, value)
	}); err != nil {
		return err
	}
	for _, name := range []string{planPreviewCollection, planStageCollection, planBundlePartCollection, planConflictCollection} {
		if err := s.checkMongoReturnRowCount(ctx, name, bson.D{}, rows.copied[name]); err != nil {
			return err
		}
	}
	return nil
}

func mongoReturnPlansReceipt(source, previous map[string]int64, rows mongoReturnPlanRows) (mongoReturnDataReceipt, error) {
	deferred := maps.Clone(previous)
	for _, name := range mongoReturnPlanRelations {
		count := rows.copied[name]
		if count != source[name] || count != previous[name] {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return plan count differs for "+name+".")
		}
		rows.copied[name] = count
		delete(deferred, name)
	}
	return mongoReturnDataReceipt{Copied: rows.copied, Deferred: deferred}, nil
}

func (s *Store) checkedMongoReturnPlan(ctx context.Context, rows *mongoReturnPlanRows, ref storage.MongoReturnPlanRef) (planResourceID, error) {
	id := planResourceID{Plan: planID{Scope: projectID{Tenant: rows.tenant, Project: ref.Project}, Change: ref.Change}, Reference: ref.ID}
	if !identifier.MatchString(ref.Project) || !identifier.MatchString(ref.Change) || !identifier.MatchString(ref.ID) {
		return id, fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec record has invalid coordinates.")
	}
	project := id.Plan.Scope
	if !rows.projects[project] {
		if err := s.checkMongoReturnMemoryReference(ctx, projectCollection, project); err != nil {
			return id, err
		}
		if err := s.stageMongoReturnContentKey(ctx, project, rows.write); err != nil {
			return id, err
		}
		rows.projects[project] = true
	}
	if _, found := rows.versions[id.Plan]; !found {
		plan, err := s.readChecklistPlan(ctx, id.Plan)
		if err != nil {
			return id, err
		}
		rows.versions[id.Plan] = plan.ImportVersion
	}
	return id, nil
}

func mongoReturnPlanStageID(version int64, manifest []byte) string {
	return "stage_" + digestCredential(strconv.FormatInt(version, 10)+"\n"+string(manifest))
}
