// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"maps"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnRefCollections = []string{repositoryBranchCollection, repositoryRefPolicyCollection}

type mongoReturnRefRows struct {
	refs      map[repositoryID]storage.RuntimeArchiveRepositoryRefs
	documents map[string][]any
	copied    map[string]int64
}

// StagePostgresReturnRefs restores the observations, current grants and exact historical responses behind the target fence.
func (s *Store) StagePostgresReturnRefs(ctx context.Context, targetID string, source storage.MongoReturnRefs) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnRefs(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnRefs(ctx context.Context, wanted storage.MongoReturnReservation, source storage.MongoReturnRefs) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Files == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return files before staging repository refs.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	write := gate.Refs == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	}
	rows, err := s.projectMongoReturnRefs(ctx, wanted.Tenant, source)
	if err != nil {
		return empty, err
	}
	if err := s.stageMongoReturnRefReceipts(ctx, wanted.Tenant, source.Receipts, rows.refs, write); err != nil {
		return empty, err
	}
	receipt, err := mongoReturnRefsReceipt(gate.Files.Deferred, rows, int64(len(source.Receipts)))
	if err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		if !maps.Equal(gate.Refs.Copied, receipt.Copied) || !maps.Equal(gate.Refs.Deferred, receipt.Deferred) {
			return empty, fault("TARGET_MISMATCH", "The MongoDB return refs receipt differs from the verified source.")
		}
		return result, s.checkMongoReturnRows(ctx, mongoReturnRefCollections, rows.documents)
	}
	return result, s.writeMongoReturnRows(ctx, gate, "refs", mongoReturnRefCollections, rows.documents, receipt)
}

func (s *Store) projectMongoReturnRefs(ctx context.Context, tenant string, source storage.MongoReturnRefs) (mongoReturnRefRows, error) {
	rows := mongoReturnRefRows{refs: make(map[repositoryID]storage.RuntimeArchiveRepositoryRefs, len(source.Repositories)),
		documents: make(map[string][]any), copied: map[string]int64{repositoryBranchCollection: 0, repositoryRefPolicyCollection: 0, "repository_ref_grants": 0}}
	members := make(map[grantID]bool)
	for _, repo := range source.Repositories {
		p := projectID{Tenant: tenant, Project: repo.Project}
		id := repositoryID{Scope: p, Repo: repo.RepositoryID}
		if _, duplicate := rows.refs[id]; duplicate || !identifier.MatchString(repo.Project) || !identifier.MatchString(repo.RepositoryID) {
			return rows, fault("SOURCE_MISMATCH", "The PostgreSQL return projection has invalid repository coordinates.")
		}
		if err := s.checkMongoReturnMemoryReference(ctx, repositoryCollection, id); err != nil {
			return rows, err
		}
		rows.refs[id] = repo.RuntimeArchiveRepositoryRefs
		if repo.Inventory != nil {
			if err := rows.addInventory(id, *repo.Inventory); err != nil {
				return rows, err
			}
		}
		if repo.Policy != nil {
			if err := s.addMongoReturnRefPolicy(ctx, id, *repo.Policy, &rows, members); err != nil {
				return rows, err
			}
		}
	}
	for relation, count := range rows.copied {
		if count != source.Source.Rows[relation] {
			return rows, fault("SOURCE_MISMATCH", "The PostgreSQL return branch and policy counts do not match the verified source.")
		}
	}
	return rows, nil
}

func (rows *mongoReturnRefRows) addInventory(id repositoryID, inventory storage.RuntimeBranchInventory) error {
	if !validArchiveBranchInventory(inventory) {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid branch observation.")
	}
	rows.documents[repositoryBranchCollection] = append(rows.documents[repositoryBranchCollection], repositoryBranchInventory{
		ID: id, Version: inventory.Version, DefaultBranch: inventory.DefaultBranch, Branches: inventory.Branches, ObservedAt: inventory.ObservedAt.UTC()})
	rows.copied[repositoryBranchCollection]++
	return nil
}

func (s *Store) addMongoReturnRefPolicy(ctx context.Context, id repositoryID, policy storage.RuntimeRefPolicy, rows *mongoReturnRefRows,
	members map[grantID]bool) error {
	if policy.Version < 1 || storage.ValidateRuntimeRefPolicy(policy) != nil {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return projection has an invalid branch policy.")
	}
	grants := make([]repositoryRefGrant, 0, len(policy.Grants))
	for _, actor := range slices.Sorted(maps.Keys(policy.Grants)) {
		member := grantID{Tenant: id.Scope.Tenant, Project: id.Scope.Project, Actor: actor}
		if !members[member] {
			collection, coordinate := grantCollection, any(member)
			if actor == archiveOwner {
				// The target represents Owner access with the tenant identity.
				collection, coordinate = agentCollection, agentID{Tenant: id.Scope.Tenant, Actor: actor}
			}
			if err := s.checkMongoReturnMemoryReference(ctx, collection, coordinate); err != nil {
				return err
			}
			members[member] = true
		}
		branches := policy.Grants[actor]
		if !slices.IsSorted(branches) {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return branch grants are out of order.")
		}
		grants = append(grants, repositoryRefGrant{Agent: actor, Branches: branches})
		rows.copied["repository_ref_grants"] += int64(len(branches))
	}
	row := repositoryRefPolicy{ID: id, Version: policy.Version, Mode: policy.Mode, Grants: grants}
	raw, err := bson.Marshal(row)
	if err != nil {
		return err
	}
	if len(raw) > 15<<20 {
		return fault("SOURCE_MISMATCH", "The PostgreSQL return branch grant set exceeds the MongoDB policy size limit.")
	}
	rows.documents[repositoryRefPolicyCollection] = append(rows.documents[repositoryRefPolicyCollection], bson.Raw(raw))
	rows.copied[repositoryRefPolicyCollection]++
	return nil
}

func (s *Store) stageMongoReturnRefReceipts(ctx context.Context, tenant string, receipts []storage.RuntimeArchiveReceipt,
	refs map[repositoryID]storage.RuntimeArchiveRepositoryRefs, write bool) error {
	seen := make(map[receiptID]bool, len(receipts))
	for _, receipt := range receipts {
		p := projectID{Tenant: tenant, Project: receipt.Project}
		key := projectCommandReceiptID(p, receipt.CommandKey)
		row := taskResultReceipt{ID: key, Fingerprint: receipt.Receipt.Fingerprint,
			CredentialFingerprint: receipt.Receipt.CredentialFingerprint, Count: 1, Body: receipt.Receipt.Body}
		_, err := decodeArchiveRepositoryReceipt(key, row, refs, func(binding storage.RuntimeRepository) (storage.RuntimeRepository, error) {
			repo, err := s.readRepositoryBinding(ctx, repositoryID{Scope: p, Repo: binding.ID})
			return repo.runtimeRepository(), err
		})
		if err != nil || seen[key] {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return branch receipt does not match the verified observation or policy.")
		}
		seen[key] = true
		if err := s.storeMongoReturnResultReceipt(ctx, key, receipt.Receipt, write); err != nil {
			return err
		}
	}
	filter := bson.D{{Key: "_id.kind", Value: bson.D{{Key: "$in", Value: bson.A{storage.BranchInventoryKind, storage.RefPolicyKind, storage.RepositoryLinkKind}}}}}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, filter, int64(len(receipts)))
}

func mongoReturnRefsReceipt(previous map[string]int64, rows mongoReturnRefRows, receipts int64) (mongoReturnDataReceipt, error) {
	if previous["command_receipts"] < receipts {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return branch receipt count does not match the verified source.")
	}
	deferred := make(map[string]int64, len(previous)+1)
	maps.Copy(deferred, previous)
	for relation, count := range rows.copied {
		if previous[relation] != count {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return branch counts do not match the preceding receipt.")
		}
		delete(deferred, relation)
	}
	if remaining := deferred["command_receipts"] - receipts; remaining > 0 {
		deferred["command_receipts"] = remaining
	} else {
		delete(deferred, "command_receipts")
	}
	rows.copied["repository_ref_receipts"] = receipts
	return mongoReturnDataReceipt{Copied: rows.copied, Deferred: deferred}, nil
}
