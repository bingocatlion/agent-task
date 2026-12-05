// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"maps"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

var mongoReturnRegistrationCollections = []string{enrollmentCollection, registrationCollection}

var mongoReturnRegistrationReceiptKinds = bson.A{storage.RegistrationSubmissionKind, storage.RegistrationDecisionKind,
	storage.RegistrationClaimKind, storage.DirectEnrollmentKind}

// StagePostgresReturnRegistrations restores invitation and registration history behind the target write fence.
func (s *Store) StagePostgresReturnRegistrations(ctx context.Context, targetID string, source storage.MongoReturnRegistrations) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	frozen := source.Source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.Source.SourceSHA256}
	return s.runMongoReturnStage(ctx, wanted.ReturnID, func(ctx context.Context) (storage.MongoReturnDataStage, error) {
		return s.stageMongoReturnRegistrations(ctx, wanted, source)
	})
}

func (s *Store) stageMongoReturnRegistrations(ctx context.Context, wanted storage.MongoReturnReservation, source storage.MongoReturnRegistrations) (storage.MongoReturnDataStage, error) {
	var empty storage.MongoReturnDataStage
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil || gate.Rules == nil {
		return empty, fault("TARGET_MISMATCH", "Stage the MongoDB return rule sets before staging Agent registrations.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	documents, rows, err := s.projectMongoReturnRegistrations(ctx, wanted.Tenant, source.Registrations)
	if err != nil {
		return empty, err
	}
	receipt, err := mongoReturnRegistrationStageReceipt(source.Source.Rows, gate.Rules.Deferred, documents, len(rows))
	if err != nil {
		return empty, err
	}
	write := gate.Registrations == nil
	if write {
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
	} else if !maps.Equal(gate.Registrations.Copied, receipt.Copied) || !maps.Equal(gate.Registrations.Deferred, receipt.Deferred) {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return registration receipt differs from the verified source.")
	}
	if err := s.writeMongoReturnRegistrationReceipts(ctx, rows, write); err != nil {
		return empty, err
	}
	result := storage.MongoReturnDataStage{Reservation: reservation, Copied: receipt.Copied, Deferred: receipt.Deferred}
	if !write {
		return result, s.checkMongoReturnRows(ctx, mongoReturnRegistrationCollections, documents)
	}
	return result, s.writeMongoReturnRows(ctx, gate, "registrations", mongoReturnRegistrationCollections, documents, receipt)
}

func (s *Store) projectMongoReturnRegistrations(ctx context.Context, tenant string, source storage.RuntimeArchiveRegistrations) (map[string][]any, map[receiptID]taskResultReceipt, error) {
	archive := mongoArchiveRows{tenant: tenant, projects: make(map[projectID]archivedMongoProject), enrollments: make(map[enrollmentID]enrollmentDocument),
		registrations: make(map[registrationID]registrationDocument), credentials: make(map[credentialID]archivedMongoCredential), agents: make(map[agentID]archivedMongoAgent),
		registrationReceipts: make(map[receiptID]taskResultReceipt)}
	filter := bson.D{{Key: "_id.tenant", Value: tenant}}
	projects, err := findRuntimeRows[archivedMongoProject](ctx, s.db.Collection(projectCollection), filter, options.Find().SetProjection(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return nil, nil, err
	}
	for _, row := range projects {
		archive.projects[row.State.ID] = row
	}
	documents, err := s.projectMongoReturnRegistrationRows(ctx, &archive, source)
	if err != nil {
		return nil, nil, err
	}
	for _, receipt := range source.Receipts {
		if err := s.addMongoReturnRegistrationReceipt(ctx, &archive, receipt); err != nil {
			return nil, nil, err
		}
	}
	if _, err := archive.projectRegistrations(ctx); err != nil {
		return nil, nil, fault("SOURCE_MISMATCH", "The PostgreSQL return registration projection is inconsistent: "+err.Error())
	}
	return documents, archive.registrationReceipts, nil
}

func (s *Store) projectMongoReturnRegistrationRows(ctx context.Context, archive *mongoArchiveRows, source storage.RuntimeArchiveRegistrations) (map[string][]any, error) {
	documents := make(map[string][]any, len(mongoReturnRegistrationCollections))
	for _, item := range source.Invitations {
		id := enrollmentID{Tenant: archive.tenant, Digest: item.CodeDigest}
		if _, duplicate := archive.enrollments[id]; duplicate || !archiveDigest(item.CodeDigest) {
			return nil, fault("SOURCE_MISMATCH", "A PostgreSQL return invitation has invalid or duplicate coordinates.")
		}
		expires := mongoReturnClockFloor(item.Expires.UTC())
		row := enrollmentDocument{ID: id, Project: item.Project, Scope: item.Scope, Approval: item.Approval, Expires: expires,
			ExpiresBeforeMillisecond: int(expires.Sub(item.Expires))}
		if item.Used != nil {
			used := item.Used.UTC().Truncate(time.Millisecond)
			row.Used, row.UsedSubmillis = &used, int(item.Used.Sub(used))
		}
		archive.enrollments[id] = row
		documents[enrollmentCollection] = append(documents[enrollmentCollection], row)
	}
	for _, item := range source.Applications {
		id := registrationID{Tenant: archive.tenant, Registration: item.ID}
		if _, duplicate := archive.registrations[id]; duplicate || !archiveDigest(item.ProofDigest) {
			return nil, fault("SOURCE_MISMATCH", "A PostgreSQL return registration has invalid or duplicate coordinates.")
		}
		if item.State == registrationClaimed {
			if err := s.checkMongoReturnMemoryReference(ctx, agentCollection, agentID{Tenant: archive.tenant, Actor: item.ID}); err != nil {
				return nil, err
			}
		}
		value := item.RuntimeRegistration
		value.Created, value.Updated = value.Created.UTC().Truncate(time.Millisecond), value.Updated.UTC().Truncate(time.Millisecond)
		value.Expires = mongoReturnClockFloor(value.Expires.UTC())
		row := registrationDocument{ID: id, Value: value, ProofDigest: item.ProofDigest, NeedsReview: value.State == registrationPending,
			CreatedSubmillis: int(item.Created.Sub(value.Created)), UpdatedSubmillis: int(item.Updated.Sub(value.Updated)),
			ExpiresBeforeMillisecond: int(value.Expires.Sub(item.Expires))}
		archive.registrations[id] = row
		documents[registrationCollection] = append(documents[registrationCollection], row)
	}
	return documents, nil
}

func (s *Store) addMongoReturnRegistrationReceipt(ctx context.Context, archive *mongoArchiveRows, item storage.RuntimeArchiveReceipt) error {
	id := projectCommandReceiptID(projectID{Tenant: archive.tenant, Project: item.Project}, item.CommandKey)
	if _, duplicate := archive.registrationReceipts[id]; duplicate || id.Request == "" {
		return fault("SOURCE_MISMATCH", "A PostgreSQL return registration receipt has invalid or duplicate coordinates.")
	}
	if id.Kind == storage.RegistrationClaimKind || id.Kind == storage.DirectEnrollmentKind {
		credential := credentialID{Tenant: archive.tenant, Digest: item.Receipt.CredentialFingerprint}
		if _, known := archive.credentials[credential]; !known {
			var row archivedMongoCredential
			err := s.db.Collection(credentialCollection).FindOne(ctx, bson.D{{Key: "_id", Value: credential}}).Decode(&row)
			if errors.Is(err, mongo.ErrNoDocuments) {
				return mongoReturnCoreMismatch(credentialCollection)
			}
			if err != nil {
				return err
			}
			archive.credentials[credential] = row
		}
		if id.Kind == storage.DirectEnrollmentKind {
			agent := agentID{Tenant: archive.tenant, Actor: archive.credentials[credential].Token.Authority.Actor}
			if _, known := archive.agents[agent]; !known {
				var row archivedMongoAgent
				err := s.db.Collection(agentCollection).FindOne(ctx, bson.D{{Key: "_id", Value: agent}}).Decode(&row)
				if errors.Is(err, mongo.ErrNoDocuments) {
					return mongoReturnCoreMismatch(agentCollection)
				}
				if err != nil {
					return err
				}
				archive.agents[agent] = row
			}
		}
	}
	archive.registrationReceipts[id] = taskResultReceipt{ID: id, Fingerprint: item.Receipt.Fingerprint,
		CredentialFingerprint: item.Receipt.CredentialFingerprint, Body: item.Receipt.Body, Count: 1}
	return nil
}

func (s *Store) writeMongoReturnRegistrationReceipts(ctx context.Context, rows map[receiptID]taskResultReceipt, write bool) error {
	for id, prior := range rows {
		if err := s.storeMongoReturnResultReceipt(ctx, id, storage.Receipt{Fingerprint: prior.Fingerprint,
			CredentialFingerprint: prior.CredentialFingerprint, Body: prior.Body}, write); err != nil {
			return err
		}
	}
	filter := bson.D{{Key: "_id.kind", Value: bson.D{{Key: "$in", Value: mongoReturnRegistrationReceiptKinds}}}}
	return s.checkMongoReturnRowCount(ctx, receiptCollection, filter, int64(len(rows)))
}

func mongoReturnRegistrationStageReceipt(source, previous map[string]int64, documents map[string][]any, receipts int) (mongoReturnDataReceipt, error) {
	deferred := make(map[string]int64, len(previous))
	maps.Copy(deferred, previous)
	copied := make(map[string]int64, len(mongoReturnRegistrationCollections)+1)
	for _, name := range mongoReturnRegistrationCollections {
		count := int64(len(documents[name]))
		if count != source[name] || count != previous[name] {
			return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return registration count differs for "+name+".")
		}
		delete(deferred, name)
		copied[name] = count
	}
	remaining := previous["command_receipts"] - int64(receipts)
	if remaining < 0 {
		return mongoReturnDataReceipt{}, fault("SOURCE_MISMATCH", "The PostgreSQL return registration receipt count differs from the preceding receipt.")
	}
	if remaining == 0 {
		delete(deferred, "command_receipts")
	} else {
		deferred["command_receipts"] = remaining
	}
	copied["registration_receipts"] = int64(receipts)
	return mongoReturnDataReceipt{Copied: copied, Deferred: deferred}, nil
}
