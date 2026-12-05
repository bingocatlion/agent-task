// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"bytes"
	"context"
	"maps"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// StagePostgresReturnCatalog reconciles tenant metadata, content keys and derived search behind the target fence.
func (s *Store) StagePostgresReturnCatalog(ctx context.Context, targetID string, source storage.MongoReturnCatalog) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	if s.contentKeys == nil {
		return empty, fault("VALIDATION", "The MongoDB return destination requires its content keyring.")
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, wanted.ReturnID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnCatalog(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnCatalog(ctx context.Context, wanted storage.MongoReturnReservation,
	source storage.MongoReturnCatalog) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.TaskReceipts == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return task receipts before verifying the tenant catalog.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	receipt, err := mongoReturnCatalogReceipt(gate.TaskReceipts.Deferred, source)
	if err != nil {
		return empty, err
	}
	write := gate.Catalog == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	} else if !maps.Equal(gate.Catalog.Copied, receipt.Copied) || !maps.Equal(gate.Catalog.Deferred, receipt.Deferred) ||
		gate.Catalog.SourceAuthorizationVersion != receipt.SourceAuthorizationVersion {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return catalog receipt differs from the verified source.")
	}
	if err := s.checkMongoReturnCatalogKeys(ctx, wanted.Tenant, source.ContentProjects, write); err != nil {
		return empty, err
	}
	if err := s.checkMongoReturnSearchHeads(ctx, wanted.Tenant, source.Search); err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		return result, nil
	}
	return result, s.writeMongoReturnRows(ctx, gate, "catalog", nil, nil, receipt)
}

func mongoReturnCatalogReceipt(previous map[string]int64, source storage.MongoReturnCatalog) (mongoReturnDataReceipt, error) {
	const mismatch = "The PostgreSQL return catalog has inconsistent counts or revision coordinates."
	if source.AuthorizationVersion < 1 {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", mismatch)
	}
	copied := map[string]int64{"tenants": 1, "plan_content_keys": 0, "memory_search_outbox": 0, "memory_search_projection": 0}
	var planKeys, graphKeys int64
	seen := make(map[string]bool, len(source.ContentProjects))
	for _, project := range source.ContentProjects {
		if project.SourceKeys < 0 || !identifier.MatchString(project.Project) || seen[project.Project] ||
			(project.SourceKeys == 0 && (!project.HasPlanContent || project.HasGraph)) {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", mismatch)
		}
		seen[project.Project] = true
		copied["plan_content_keys"] += project.SourceKeys
		if project.HasPlanContent || !project.HasGraph {
			planKeys++
		}
		if project.HasGraph {
			graphKeys++
		}
	}
	for _, head := range source.Search {
		if head.OutboxVersion != 0 {
			if head.OutboxVersion != head.Version {
				return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", mismatch)
			}
			copied["memory_search_outbox"]++
		}
		if head.ProjectionVersion != 0 {
			if head.ProjectionVersion != head.Version {
				return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", mismatch)
			}
			copied["memory_search_projection"]++
		}
	}
	deferred := maps.Clone(previous)
	for relation, count := range copied {
		// Earlier memory receipts already retire the original projection after rebuilding it.
		// Reconcile its physical source count against the frozen manifest even on those receipts.
		previousCount, carried := previous[relation]
		if source.Source.Rows[relation] != count || ((carried || relation != "memory_search_projection") && previousCount != count) {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", mismatch)
		}
		delete(deferred, relation)
	}
	copied["target_plan_key_registrations"] = planKeys
	copied["target_graph_key_registrations"] = graphKeys
	copied["target_memory_search_heads"] = int64(len(source.Search))
	return mongoReturnDataReceipt{Copied: copied, Deferred: deferred, SourceAuthorizationVersion: source.AuthorizationVersion}, nil
}

func (s *Store) checkMongoReturnCatalogKeys(ctx context.Context, tenant string, projects []storage.MongoReturnContentProject, write bool) error {
	keyID := s.contentKeys.ActiveID()
	documents := make(map[string][]any)
	for _, item := range projects {
		project := projectID{Tenant: tenant, Project: item.Project}
		if err := s.checkMongoReturnMemoryReference(ctx, projectCollection, project); err != nil {
			return err
		}
		// PostgreSQL shares its ledger. MongoDB records graph and plan keys separately.
		if item.HasGraph {
			key, err := s.mongoReturnCatalogKey(project, keyID, graphContentNamespace(project))
			if err != nil {
				return err
			}
			documents[graphKeyCollection] = append(documents[graphKeyCollection], key)
		}
		if item.HasPlanContent || !item.HasGraph {
			if write && !item.HasPlanContent {
				if err := s.usePlanContentKey(ctx, project); err != nil {
					return err
				}
			}
			key, err := s.mongoReturnCatalogKey(project, keyID, planContentNamespace(project))
			if err != nil {
				return err
			}
			documents[planContentKeyCollection] = append(documents[planContentKeyCollection], key)
		}
	}
	return s.checkMongoReturnRows(ctx, []string{planContentKeyCollection, graphKeyCollection}, documents)
}

func (s *Store) mongoReturnCatalogKey(project projectID, id, namespace string) (contentKeyDocument, error) {
	tag, err := s.contentKeys.VerificationTag(id, namespace+"\x00"+project.Project)
	return contentKeyDocument{ID: contentKeyID{Project: project, KeyID: id}, Tag: tag}, err
}

func (s *Store) checkMongoReturnSearchHeads(ctx context.Context, tenant string, source []storage.MongoReturnSearchHead) error {
	seen := make(map[memoryID]bool, len(source))
	verified := make(map[string]bool)
	for _, expected := range source {
		p := storage.ProjectKey{Tenant: tenant, Project: expected.Project}
		id := memoryKey(keyForProject(p), expected.MemoryRef)
		if !validRuntimeMemoryRef(p, expected.MemoryRef) || !memorySearchable(id.Scope) || expected.Version < 1 ||
			!archiveDigest(expected.BodySHA256) || seen[id] {
			return fault("SOURCE_MISMATCH", "A PostgreSQL return search head has invalid or duplicate coordinates.")
		}
		seen[id] = true
		if err := s.checkMongoReturnSearchHead(ctx, id, expected, verified); err != nil {
			return err
		}
	}
	filter := bson.D{{Key: "search", Value: bson.D{{Key: "$exists", Value: true}}}}
	return s.checkMongoReturnRowCount(ctx, memoryHeadCollection, filter, int64(len(source)))
}

func (s *Store) checkMongoReturnSearchHead(ctx context.Context, id memoryID, expected storage.MongoReturnSearchHead,
	verified map[string]bool) error {
	var stored mongoReturnMemoryHead
	if err := s.findMongoReturnReceiptReference(ctx, memoryHeadCollection, id, &stored); err != nil {
		return err
	}
	head := stored.Archive.Head
	if head.ID != id || !head.valid() || head.Version != expected.Version || head.Retired >= head.Version || stored.Search == nil {
		return mongoReturnCoreMismatch(memoryHeadCollection)
	}
	var row memoryRevision
	if err := s.findMongoReturnReceiptReference(ctx, memoryRevisionCollection, memoryRevisionID{Memory: id, Version: head.Version}, &row); err != nil {
		return err
	}
	record, err := s.openMemoryVersion(ctx, row, verified)
	if err != nil {
		return mongoReturnCoreMismatch(memoryRevisionCollection)
	}
	if bytesDigest([]byte(record.Body)) != expected.BodySHA256 {
		return mongoReturnCoreMismatch(memoryRevisionCollection)
	}
	key, err := s.memorySearchKey(id.Project)
	if err != nil {
		return err
	}
	defer clear(key.Secret)
	want, actual := key.project(record.Body, head.Version), stored.Search
	if want.Version != actual.Version || want.KeyID != actual.KeyID || want.Complete != actual.Complete ||
		!bytes.Equal(want.KeyTag, actual.KeyTag) || !slices.EqualFunc(want.Terms, actual.Terms, bytes.Equal) {
		return mongoReturnCoreMismatch(memoryHeadCollection)
	}
	return nil
}
