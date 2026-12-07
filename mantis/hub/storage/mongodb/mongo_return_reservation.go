// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

const (
	mongoReturnGateCollection = "mongo_return_gate"
	mongoReturnGateID         = "database"
	mongoReturnGateVersion    = 29
	mongoReturnPhaseReserved  = "reserved"
)

type mongoReturnGate struct {
	ID              string                          `bson:"_id"`
	Revision        int64                           `bson:"revision"`
	Reservation     *storage.MongoReturnReservation `bson:"reservation,omitempty"`
	Core            *mongoReturnDataReceipt         `bson:"core,omitempty"`
	Authority       *mongoReturnDataReceipt         `bson:"authority,omitempty"`
	Reviews         *mongoReturnDataReceipt         `bson:"reviews,omitempty"`
	History         *mongoReturnDataReceipt         `bson:"history,omitempty"`
	Documents       *mongoReturnDataReceipt         `bson:"documents,omitempty"`
	Memory          *mongoReturnDataReceipt         `bson:"memory,omitempty"`
	Files           *mongoReturnDataReceipt         `bson:"files,omitempty"`
	Refs            *mongoReturnDataReceipt         `bson:"refs,omitempty"`
	Graphs          *mongoReturnDataReceipt         `bson:"graphs,omitempty"`
	Plans           *mongoReturnDataReceipt         `bson:"plans,omitempty"`
	LegacyRules     *mongoReturnDataReceipt         `bson:"legacy_rules,omitempty"`
	Rules           *mongoReturnDataReceipt         `bson:"rules,omitempty"`
	Registrations   *mongoReturnDataReceipt         `bson:"registrations,omitempty"`
	Runner          *mongoReturnDataReceipt         `bson:"runner,omitempty"`
	ControlReceipts *mongoReturnDataReceipt         `bson:"control_receipts,omitempty"`
	TaskReceipts    *mongoReturnDataReceipt         `bson:"task_receipts,omitempty"`
	Catalog         *mongoReturnDataReceipt         `bson:"catalog,omitempty"`
}

func (gate mongoReturnGate) valid() bool {
	if gate.ID != mongoReturnGateID || gate.Revision < 1 {
		return false
	}
	if gate.Reservation == nil {
		return gate.Core == nil && gate.Authority == nil && gate.Reviews == nil && gate.History == nil && gate.Documents == nil &&
			gate.Memory == nil && gate.Files == nil && gate.Refs == nil && gate.Graphs == nil && gate.Plans == nil && gate.LegacyRules == nil && gate.Rules == nil &&
			gate.Registrations == nil && gate.Runner == nil && gate.ControlReceipts == nil && gate.TaskReceipts == nil && gate.Catalog == nil
	}
	if gate.Authority != nil && gate.Core == nil {
		return false
	}
	if gate.Reviews != nil && gate.Authority == nil {
		return false
	}
	if gate.History != nil && gate.Reviews == nil {
		return false
	}
	if gate.Documents != nil && gate.History == nil {
		return false
	}
	if gate.Memory != nil && gate.Documents == nil {
		return false
	}
	if gate.Files != nil && gate.Memory == nil {
		return false
	}
	if gate.Refs != nil && gate.Files == nil {
		return false
	}
	if gate.Graphs != nil && (gate.Refs == nil || !archiveDigest(gate.Graphs.ObjectSHA256)) {
		return false
	}
	if gate.Plans != nil && gate.Graphs == nil {
		return false
	}
	if gate.LegacyRules != nil && gate.Plans == nil {
		return false
	}
	if gate.Rules != nil && gate.LegacyRules == nil {
		return false
	}
	if gate.Registrations != nil && gate.Rules == nil {
		return false
	}
	if gate.Runner != nil && gate.Registrations == nil {
		return false
	}
	if gate.ControlReceipts != nil && gate.Runner == nil {
		return false
	}
	if gate.TaskReceipts != nil && gate.ControlReceipts == nil {
		return false
	}
	if gate.Catalog != nil && (gate.TaskReceipts == nil || gate.Catalog.SourceAuthorizationVersion < 1) {
		return false
	}
	row := gate.Reservation
	physicalID, err := hex.DecodeString(row.TargetID)
	return err == nil && len(physicalID) == 16 && hex.EncodeToString(physicalID) == row.TargetID &&
		row.Phase == mongoReturnPhaseReserved && identifier.MatchString(row.Tenant) && identifier.MatchString(row.PostgresTargetID) &&
		identifier.MatchString(row.ReturnID) && row.ReturnEpoch > 2 && storage.ValidSHA256(row.SourceSHA256) &&
		strings.ToLower(row.SourceSHA256) == row.SourceSHA256 && !row.ReservedAt.IsZero()
}

func mongoReturnReserved() error {
	return fault("STORAGE_FROZEN", "This MongoDB database is reserved for a PostgreSQL return.")
}

func (s *Store) readMongoReturnGate(ctx context.Context) (mongoReturnGate, error) {
	var row mongoReturnGate
	err := s.db.Collection(mongoReturnGateCollection).FindOne(ctx, bson.D{{Key: "_id", Value: mongoReturnGateID}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return mongoReturnGate{}, nil
	}
	if err == nil && !row.valid() {
		err = errors.New("MongoDB return destination gate is invalid")
	}
	return row, err
}

// Both reservation and first-time Owner bootstrap write this gate before
// touching any tenant rows, so only one can claim the empty database.
func (s *Store) lockMongoReturnGate(ctx context.Context) (mongoReturnGate, error) {
	if _, ok := s.mongoReturnVerification(ctx); ok {
		return mongoReturnGate{}, fault("CUTOVER_INCOMPLETE", "The MongoDB return destination still requires staging.")
	}
	var row mongoReturnGate
	err := s.db.Collection(mongoReturnGateCollection).FindOneAndUpdate(ctx, bson.D{{Key: "_id", Value: mongoReturnGateID}},
		bson.D{{Key: "$inc", Value: bson.D{{Key: "revision", Value: int64(1)}}}},
		options.FindOneAndUpdate().SetUpsert(true).SetReturnDocument(options.After)).Decode(&row)
	if mongo.IsDuplicateKeyError(err) {
		return mongoReturnGate{}, fault("CONFLICT", "The MongoDB destination gate changed concurrently. Replay the original request.")
	}
	if err == nil && !row.valid() {
		err = errors.New("MongoDB return destination gate is invalid")
	}
	return row, err
}

// ReservePostgresReturnTarget records an isolated MongoDB target and its frozen lanes.
// Callers keep the verified PostgreSQL source frozen until this operation returns.
func (s *Store) ReservePostgresReturnTarget(ctx context.Context, source storage.MongoReturnSource) (storage.MongoReturnReservation, error) {
	var empty storage.MongoReturnReservation
	frozen := source.PostgresReturn
	if source.Format != storage.MongoReturnSourceFormat || frozen.Phase != tenantWriteFrozen ||
		!source.MongoSeal.Valid() || frozen.Tenant != source.MongoSeal.Tenant || frozen.TargetID != source.MongoSeal.TargetID ||
		!identifier.MatchString(frozen.CutoverID) || frozen.Epoch <= source.MongoSeal.SealedEpoch ||
		!storage.ValidSHA256(source.SourceSHA256) || strings.ToLower(source.SourceSHA256) != source.SourceSHA256 {
		return empty, fault("VALIDATION", "A verified frozen PostgreSQL source is required for MongoDB return reservation.")
	}
	plans, err := readCatalogs()
	if err != nil {
		return empty, err
	}
	status, err := s.auditCatalog(ctx, plans)
	if err != nil {
		return empty, err
	}
	if status.Version < mongoReturnGateVersion || status.Version != status.TargetVersion {
		return empty, fault("TARGET_MISMATCH", "Initialize and audit the dedicated MongoDB return destination first.")
	}
	targetID, err := s.freezeSourceID(ctx)
	if err != nil {
		return empty, err
	}
	if targetID == source.MongoSeal.Source.SourceID {
		return empty, fault("TARGET_MISMATCH", "The original sealed MongoDB source cannot be a return destination.")
	}
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.SourceSHA256}
	collections := catalogSnapshotCollections(plans)
	result, err := runTransaction(ctx, s.db.Client(), frozen.CutoverID, func(ctx context.Context) (storage.MongoReturnReservation, error) {
		gate, err := s.readMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
		if gate.Reservation != nil {
			return s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
		}
		gate, err = s.lockMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
		if gate.Reservation != nil {
			return s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
		}
		if err := s.requireEmptyMongoReturnTarget(ctx, collections); err != nil {
			return empty, err
		}
		if err := s.insertTenantWriteLanes(ctx, TenantWriteFreeze{Tenant: frozen.Tenant, Phase: tenantWriteFrozen,
			Epoch: frozen.Epoch, Operation: frozen.CutoverID}); err != nil {
			return empty, err
		}
		return s.recordMongoReturnReservation(ctx, gate, wanted)
	})
	return recoverMongoCutoverCommit(ctx, s, wanted.TargetID, result, err, func(ctx context.Context) (storage.MongoReturnReservation, error) {
		gate, err := s.readMongoReturnGate(ctx)
		if err != nil {
			return empty, err
		}
		if gate.Reservation == nil {
			return empty, fault("CUTOVER_INCOMPLETE", "The MongoDB return reservation is missing.")
		}
		return s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	})
}

func (s *Store) requireEmptyMongoReturnTarget(ctx context.Context, collections []string) error {
	for _, name := range collections {
		filter := bson.D{}
		if name == mongoReturnGateCollection {
			filter = bson.D{{Key: "_id", Value: bson.D{{Key: "$ne", Value: mongoReturnGateID}}}}
		}
		err := s.db.Collection(name).FindOne(ctx, filter, options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})).Err()
		if err == nil {
			return fault("TARGET_MISMATCH", "MongoDB return reservation requires an empty dedicated database.")
		}
		if !errors.Is(err, mongo.ErrNoDocuments) {
			return err
		}
	}
	return nil
}

func (s *Store) recordMongoReturnReservation(ctx context.Context, gate mongoReturnGate, wanted storage.MongoReturnReservation) (storage.MongoReturnReservation, error) {
	filter := bson.D{{Key: "_id", Value: gate.ID}, {Key: "revision", Value: gate.Revision},
		{Key: "reservation", Value: bson.D{{Key: "$exists", Value: false}}}}
	fields := bson.D{{Key: "$mergeObjects", Value: bson.A{
		bson.D{{Key: "$literal", Value: wanted}}, bson.D{{Key: "reserved_at", Value: "$$NOW"}},
	}}}
	update := mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "reservation", Value: fields}}}}}
	var recorded mongoReturnGate
	err := s.db.Collection(mongoReturnGateCollection).FindOneAndUpdate(ctx, filter, update,
		options.FindOneAndUpdate().SetReturnDocument(options.After)).Decode(&recorded)
	if err != nil {
		return storage.MongoReturnReservation{}, err
	}
	if !recorded.valid() || recorded.Reservation == nil {
		return storage.MongoReturnReservation{}, errors.New("MongoDB return reservation could not be confirmed")
	}
	return *recorded.Reservation, nil
}

func (s *Store) replayMongoReturnReservation(ctx context.Context, saved *storage.MongoReturnReservation, wanted storage.MongoReturnReservation) (storage.MongoReturnReservation, error) {
	wanted.ReservedAt = saved.ReservedAt
	if *saved != wanted {
		return storage.MongoReturnReservation{}, fault("TARGET_MISMATCH", "The MongoDB destination reservation belongs to a different database or source.")
	}
	state, err := s.tenantWriteState(ctx, wanted.Tenant)
	if err != nil {
		return storage.MongoReturnReservation{}, err
	}
	if state.Phase != tenantWriteFrozen || state.Epoch != wanted.ReturnEpoch || state.Operation != wanted.ReturnID {
		return storage.MongoReturnReservation{}, fault("TARGET_MISMATCH", "The MongoDB destination write fences do not match the reservation.")
	}
	return *saved, nil
}
