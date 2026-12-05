// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"reflect"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

func (s *Store) stageMongoReturnPlanManifest(ctx context.Context, rows *mongoReturnPlanRows, source storage.MongoReturnPlanStage) error {
	defer clear(source.Manifest)
	id, err := s.checkedMongoReturnPlan(ctx, rows, source.MongoReturnPlanRef)
	if err != nil {
		return err
	}
	if _, duplicate := rows.stages[id]; duplicate || source.Expected < 0 || source.Expected > rows.versions[id.Plan] ||
		id.Reference != mongoReturnPlanStageID(source.Expected, source.Manifest) {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec stage has invalid identity or version.")
	}
	manifest, err := decodeArchivePlanManifest(id, source.Manifest)
	if err != nil {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec stage has an invalid manifest.")
	}
	if source.Preview != "" {
		linked, found := rows.previews[planResourceID{Plan: id.Plan, Reference: source.Preview}]
		manifest.Bundle.Files = nil
		canonical, err := json.Marshal(manifest)
		if err != nil {
			return err
		}
		digest := bytesDigest(canonical)
		clear(canonical)
		if !found || (linked.expected != source.Expected && linked.published != source.Expected) || linked.manifest != digest {
			return fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec stage does not match its completed preview.")
		}
	}
	rows.stages[id] = mongoReturnStageFiles{preview: source.Preview, proofs: manifest.FileProofs, seen: make(map[string]bool)}
	rows.copied[planStageCollection]++
	row := planStageDocument{ID: id, ExpectedVersion: source.Expected, PreviewID: source.Preview}
	if rows.write {
		row.Manifest, err = s.sealPlanBytes(id, "manifest", "", source.Manifest)
		if err != nil {
			return err
		}
		return s.insertMongoReturnPlanRow(ctx, planStageCollection, row)
	}
	var actual planStageDocument
	err = s.db.Collection(planStageCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&actual)
	sealed := actual.Manifest
	actual.Manifest = nil
	if err != nil || !reflect.DeepEqual(actual, row) || !s.matchesMongoReturnPlanBytes(id, "manifest", "", source.Manifest, sealed) {
		return mongoReturnCoreMismatch(planStageCollection)
	}
	return nil
}

func (s *Store) stageMongoReturnPlanFile(ctx context.Context, rows *mongoReturnPlanRows, source storage.MongoReturnPlanFile) error {
	defer clear(source.Body)
	id := planResourceID{Plan: planID{Scope: projectID{Tenant: rows.tenant, Project: source.Project}, Change: source.Change}, Reference: source.ID}
	stage, found := rows.stages[id]
	proof, declared := stage.proofs[source.Path]
	if !found || !declared || stage.preview != "" || stage.seen[source.Path] || !matchesPlanFileProof(source.Body, proof) ||
		!storage.ValidTaskText(string(source.Body)) {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return stage file does not match its pending manifest.")
	}
	stage.seen[source.Path] = true
	rows.copied["plan_stage_files"]++
	rows.copied[planBundlePartCollection]++
	if !rows.write {
		return s.compareMongoReturnPlanFile(ctx, id, planPartStageFile, source.Path, source.Body)
	}
	part, err := s.newPlanFilePart(id, planPartStageFile, source.Path, source.Body)
	if err != nil {
		return err
	}
	return s.insertMongoReturnPlanRow(ctx, planBundlePartCollection, part)
}

func (s *Store) compareMongoReturnPlanFile(ctx context.Context, id planResourceID, kind, path string, expected []byte) error {
	key := planBundlePartID{Resource: id, Kind: kind, Part: digestCredential(path)}
	var actual planBundlePart
	err := s.db.Collection(planBundlePartCollection).FindOne(ctx, bson.D{{Key: "_id", Value: key}}).Decode(&actual)
	if err != nil || actual.ID != key || actual.Path != path || !s.matchesMongoReturnPlanBytes(id, kind, path, expected, actual.Content) {
		return mongoReturnCoreMismatch(planBundlePartCollection)
	}
	return nil
}

func (s *Store) stageMongoReturnPlanConflict(ctx context.Context, rows *mongoReturnPlanRows, source storage.MongoReturnPlanConflict) error {
	defer clear(source.Message)
	id, err := s.checkedMongoReturnPlan(ctx, rows, source.MongoReturnPlanRef)
	if err != nil {
		return err
	}
	if rows.conflicts[id] || source.LastSeen.IsZero() || !validConflictDetails(source.Phase, source.Source, source.Code) ||
		!validConflictMessage(string(source.Message)) || (source.ReviewedAt == nil) != (source.ReviewedBy == nil) ||
		(source.ReviewedAt != nil && (source.ReviewedAt.Before(source.LastSeen) || *source.ReviewedBy != archiveOwner)) {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return OpenSpec conflict has invalid diagnostic or review provenance.")
	}
	row := archivedPlanConflict{Conflict: planConflictDocument{ID: id, Phase: source.Phase, SourceID: source.Source, Code: source.Code,
		LastSeen: source.LastSeen.UTC().Truncate(time.Millisecond), LastSeenSubmillis: timelineRemainder(source.LastSeen)},
		ReviewedBy: source.ReviewedBy}
	if source.ReviewedAt != nil {
		reviewed := source.ReviewedAt.UTC().Truncate(time.Millisecond)
		row.ReviewedAt, row.ReviewedSubmillis = &reviewed, timelineRemainder(*source.ReviewedAt)
	}
	rows.conflicts[id] = true
	rows.copied[planConflictCollection]++
	binding := conflictContentBinding(source.Phase, source.Source, source.Code)
	if rows.write {
		row.Conflict.Content, err = s.sealPlanBytes(id, planConflictContent, binding, source.Message)
		if err != nil {
			return err
		}
		return s.insertMongoReturnPlanRow(ctx, planConflictCollection, row)
	}
	var actual archivedPlanConflict
	err = s.db.Collection(planConflictCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&actual)
	sealed := actual.Conflict.Content
	actual.Conflict.Content, actual.Conflict.LastSeen = nil, actual.Conflict.LastSeen.UTC()
	if actual.ReviewedAt != nil {
		stamp := actual.ReviewedAt.UTC()
		actual.ReviewedAt = &stamp
	}
	if err != nil || !reflect.DeepEqual(actual, row) || !s.matchesMongoReturnPlanBytes(id, planConflictContent, binding, source.Message, sealed) {
		return mongoReturnCoreMismatch(planConflictCollection)
	}
	return nil
}
