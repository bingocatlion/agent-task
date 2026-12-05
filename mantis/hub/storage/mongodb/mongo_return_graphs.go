// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

var mongoReturnGraphCollections = []string{graphBuildCollection, graphTargetCollection, graphSnapshotCollection, graphKeyCollection}

type mongoReturnGraphRows struct {
	archive   mongoArchiveGraphs
	documents map[string][]any
	sources   map[graphSnapshotID]map[string]bool
}

// StagePostgresReturnGraphs writes protected blobs before publishing their metadata and receipt atomically.
func (s *Store) StagePostgresReturnGraphs(ctx context.Context, targetID string, source storage.MongoReturnGraphs) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	if err := s.requireGraphObjects(); err != nil {
		return empty, err
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	guard, err := s.graphBlobs.TryLock(ctx, "return_"+targetID, true)
	if errors.Is(err, graphblob.ErrLockBusy) {
		return empty, fault("CONFLICT", "A graph staging operation is already using this MongoDB target. Retry the original request.")
	}
	if err != nil {
		return empty, probeError(ctx, "MongoDB return graph storage lock could not be acquired")
	}
	defer func() { _ = guard.Close() }()
	gate, _, err := s.readMongoGraphReturn(ctx, wanted)
	if err != nil {
		return empty, err
	}
	write := gate.Graphs == nil
	rows, err := s.projectMongoReturnGraphLinks(ctx, wanted.Tenant, source)
	if err != nil {
		return empty, err
	}
	// Only object I/O happens here. A failure can leave unreferenced encrypted
	// objects for normal retention, while the retrying MongoDB callback changes only database rows.
	if err := s.prepareMongoReturnGraphObjects(ctx, wanted.Tenant, source.Open, &rows, write); err != nil {
		return empty, err
	}
	receipt, err := mongoReturnGraphsReceipt(source, gate.Refs.Deferred, rows)
	if err != nil {
		return empty, err
	}
	return s.runMongoReturnStage(ctx, wanted.ReturnID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.commitMongoReturnGraphs(ctx, wanted, rows, source.Receipts, receipt)
	})
}

func (s *Store) readMongoGraphReturn(ctx context.Context, wanted storage.MongoReturnReservation) (mongoReturnGate, storage.MongoReturnReservation, error) {
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return gate, storage.MongoReturnReservation{}, err
	}
	if gate.Reservation == nil || gate.Refs == nil {
		return gate, storage.MongoReturnReservation{}, fault("TARGET_MISMATCH", "Stage the MongoDB return repository refs before staging their graphs.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	return gate, reservation, err
}

func (s *Store) commitMongoReturnGraphs(ctx context.Context, wanted storage.MongoReturnReservation, rows mongoReturnGraphRows,
	receipts []storage.RuntimeArchiveReceipt, receipt mongoReturnDataReceipt) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, reservation, err := s.readMongoGraphReturn(ctx, wanted)
	if err != nil {
		return empty, err
	}
	write := gate.Graphs == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	} else if gate.Graphs.ObjectSHA256 != receipt.ObjectSHA256 || !maps.Equal(gate.Graphs.Copied, receipt.Copied) || !maps.Equal(gate.Graphs.Deferred, receipt.Deferred) {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return graph receipt differs from the verified projection.")
	}
	if err := s.stageMongoReturnGraphReceipts(ctx, wanted.Tenant, receipts, rows.archive, write); err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if write {
		return result, s.writeMongoReturnRows(ctx, gate, "graphs", mongoReturnGraphCollections, rows.documents, receipt)
	}
	return result, s.checkMongoReturnRows(ctx, mongoReturnGraphCollections, rows.documents)
}

func (s *Store) projectMongoReturnGraphLinks(ctx context.Context, tenant string, source storage.MongoReturnGraphs) (mongoReturnGraphRows, error) {
	rows := mongoReturnGraphRows{archive: newMongoGraphArchive(), documents: make(map[string][]any),
		sources: make(map[graphSnapshotID]map[string]bool)}
	if int64(len(source.Builds)) != source.Source.Rows[graphBuildCollection] || int64(len(source.Targets)) != source.Source.Rows[graphTargetCollection] {
		return rows, fault("SOURCE_MISMATCH", "The PostgreSQL return graph build or target count is invalid.")
	}
	repositories := make(map[repositoryID]bool)
	for _, item := range source.Builds {
		repo := repositoryID{Scope: projectID{Tenant: tenant, Project: item.Project}, Repo: item.RepositoryID}
		id := graphBuildID{Repository: repo, Build: item.ID}
		row := graphBuildDocument{ID: id, Branch: item.Branch, Commit: item.Commit, Profile: item.Profile,
			State: item.State, SnapshotID: item.SnapshotID, FailureCode: item.FailureCode, Created: item.CreatedAt.UTC()}
		if _, duplicate := rows.archive.builds[id]; duplicate || !identifier.MatchString(item.Project) || !identifier.MatchString(item.RepositoryID) ||
			!identifier.MatchString(item.ID) || !storage.ValidRepositoryBranch(row.Branch) || !storage.ValidRepositoryCommit(row.Commit) ||
			!validGraphProfile(row.Profile) || !row.validState() || row.Created.IsZero() {
			return rows, fault("SOURCE_MISMATCH", "A PostgreSQL return graph build has invalid scope, coordinates or state.")
		}
		if !repositories[repo] {
			if err := s.checkMongoReturnMemoryReference(ctx, repositoryCollection, repo); err != nil {
				return rows, err
			}
			repositories[repo] = true
		}
		rows.archive.builds[id] = row
		rows.documents[graphBuildCollection] = append(rows.documents[graphBuildCollection], row)
		if row.State == "ready" {
			id := graphSnapshotID{Repository: repo, Snapshot: row.SnapshotID}
			if rows.sources[id] == nil {
				rows.sources[id] = make(map[string]bool)
			}
			rows.sources[id][row.Branch] = true
		}
	}
	inventories := make(map[repositoryID]storage.RuntimeBranchInventory)
	for _, item := range source.Targets {
		repo := repositoryID{Scope: projectID{Tenant: tenant, Project: item.Project}, Repo: item.RepositoryID}
		id := graphTargetID{Repository: repo, Branch: item.Branch}
		build, exists := rows.archive.builds[graphBuildID{Repository: repo, Build: item.DesiredBuildID}]
		current := graphSnapshotID{Repository: repo, Snapshot: item.CurrentSnapshotID}
		if _, duplicate := rows.archive.targets[id]; duplicate || !exists || build.Branch != item.Branch ||
			(item.CurrentSnapshotID != "" && !rows.sources[current][id.Branch]) {
			return rows, fault("SOURCE_MISMATCH", "A PostgreSQL return graph pointer has an invalid build or branch snapshot.")
		}
		inventory, found := inventories[repo]
		if !found {
			var err error
			inventory, err = s.readRepositoryBranchInventory(ctx, repo)
			if err != nil {
				return rows, err
			}
			inventories[repo] = inventory
		}
		if graphBranchHead(inventory, item.Branch) == "" {
			return rows, mongoReturnCoreMismatch(repositoryBranchCollection)
		}
		row := graphTarget{ID: id, Desired: item.DesiredBuildID, Current: item.CurrentSnapshotID}
		rows.archive.targets[id] = row
		rows.documents[graphTargetCollection] = append(rows.documents[graphTargetCollection], row)
	}
	return rows, nil
}

func (s *Store) stageMongoReturnGraphReceipts(ctx context.Context, tenant string, receipts []storage.RuntimeArchiveReceipt,
	archive mongoArchiveGraphs, write bool) error {
	archive.receipts = make(map[receiptID]taskResultReceipt, len(receipts))
	for _, receipt := range receipts {
		project := projectID{Tenant: tenant, Project: receipt.Project}
		id := projectCommandReceiptID(project, receipt.CommandKey)
		if _, duplicate := archive.receipts[id]; duplicate || id.Kind != storage.GraphPublicationKind {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return graph publication receipt has invalid coordinates.")
		}
		archive.receipts[id] = taskResultReceipt{ID: id, Fingerprint: receipt.Receipt.Fingerprint,
			CredentialFingerprint: receipt.Receipt.CredentialFingerprint, Count: 1, Body: receipt.Receipt.Body}
		if _, err := archive.publicationReceipt(id); err != nil {
			return fault("SOURCE_MISMATCH", "The PostgreSQL return graph publication receipt has an invalid original build or snapshot.")
		}
		if err := s.storeMongoReturnResultReceipt(ctx, id, receipt.Receipt, write); err != nil {
			return err
		}
	}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, bson.D{{Key: "_id.kind", Value: storage.GraphPublicationKind}}, int64(len(receipts)))
}

func mongoReturnGraphsReceipt(source storage.MongoReturnGraphs, previous map[string]int64, rows mongoReturnGraphRows) (mongoReturnDataReceipt, error) {
	deferred := maps.Clone(previous)
	copied := make(map[string]int64, len(mongoReturnGraphCollections)+1)
	for _, name := range mongoReturnGraphCollections {
		copied[name] = int64(len(rows.documents[name]))
		if name != graphKeyCollection {
			if copied[name] != source.Source.Rows[name] || copied[name] != previous[name] {
				return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return graph count does not match the preceding receipt for "+name+".")
			}
			delete(deferred, name)
		}
	}
	receipts := int64(len(source.Receipts))
	if previous["command_receipts"] < receipts {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return graph receipt count does not match the preceding receipt.")
	}
	if remaining := previous["command_receipts"] - receipts; remaining > 0 {
		deferred["command_receipts"] = remaining
	} else {
		delete(deferred, "command_receipts")
	}
	copied["graph_publication_receipts"] = receipts
	objects := make([]string, 0, len(rows.archive.snapshots))
	for id, row := range rows.archive.snapshots {
		objects = append(objects, strings.Join([]string{id.Repository.Scope.Project, id.Repository.Repo, id.Snapshot, row.Object.Digest}, "\x00"))
	}
	slices.Sort(objects)
	raw, err := json.Marshal(objects)
	if err != nil {
		return mongoReturnDataReceipt{}, err
	}
	return mongoReturnDataReceipt{Copied: copied, Deferred: deferred, ObjectSHA256: bytesDigest(raw)}, nil
}
