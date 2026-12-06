// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"io"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/graphblob"
)

const mongoReturnActivationCollection = "mongo_return_activations"

type mongoReturnActivationDocument struct {
	ID                            string `bson:"_id"`
	storage.MongoReturnActivation `bson:",inline"`
	SealedSubmillis               int `bson:"sealed_submillis,omitempty"`
}

func (row mongoReturnActivationDocument) activation() (storage.MongoReturnActivation, error) {
	out := row.MongoReturnActivation
	at, err := restoreTimelineTime(out.Seal.SealedAt, row.SealedSubmillis)
	if err != nil {
		return storage.MongoReturnActivation{}, err
	}
	out.Seal.SealedAt = at
	if row.ID != mongoReturnGateID || row.WriteEpoch < 4 || row.ActivatedAt.IsZero() ||
		checkMongoReturnSeal(out.Reservation, out.Seal) != nil || row.WriteEpoch-1 != out.Reservation.ReturnEpoch {
		return storage.MongoReturnActivation{}, errors.New("MongoDB return activation receipt is invalid")
	}
	return out, nil
}

func checkMongoReturnSeal(reserved storage.MongoReturnReservation, seal storage.ReturnSeal) error {
	expected := storage.CutoverReturn{Tenant: reserved.Tenant, TargetID: reserved.PostgresTargetID, CutoverID: reserved.ReturnID, Epoch: reserved.ReturnEpoch}
	if reserved.Phase != mongoReturnPhaseReserved || reserved.ReturnEpoch < 3 || reserved.ReturnEpoch == math.MaxInt64 ||
		seal.TargetID != "mongodb-"+reserved.TargetID || seal.SourceSHA256 != reserved.SourceSHA256 ||
		!archiveDigest(seal.TargetSHA256) || !archiveDigest(seal.SourceSHA256) || seal.SealedAt.IsZero() || seal.SealedBy == "" ||
		seal.WitnessSHA256 != storage.MongoReturnWitness(expected, seal.SourceSHA256, reserved.TargetID, seal.TargetSHA256) {
		return fault("TARGET_MISMATCH", "The live PostgreSQL seal does not authorize this MongoDB return destination.")
	}
	return nil
}

func authorizeMongoReturnBootstrap(reservation *storage.MongoReturnReservation, active *storage.MongoReturnActivation,
	tenant, physicalID string) error {
	if active == nil || active.Reservation != *reservation || reservation.TargetID != physicalID || reservation.Tenant != tenant {
		return mongoReturnReserved()
	}
	return nil
}

func (s *Store) readMongoReturnActivation(ctx context.Context) (*storage.MongoReturnActivation, error) {
	var row mongoReturnActivationDocument
	err := s.db.Collection(mongoReturnActivationCollection).FindOne(ctx, bson.D{{Key: "_id", Value: mongoReturnGateID}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	active, err := row.activation()
	return &active, err
}

type mongoReturnGraphLock struct {
	store    *Store
	targetID string
}

func (s *Store) lockMongoReturnGraphs(ctx context.Context, targetID string) (io.Closer, error) {
	if scope, ok := ctx.Value(mongoReturnGraphLock{}).(mongoReturnGraphLock); ok && scope.store == s && scope.targetID == targetID {
		return nil, nil
	}
	guard, err := s.graphBlobs.TryLock(ctx, "return_"+targetID, true)
	if errors.Is(err, graphblob.ErrLockBusy) {
		return nil, fault("CONFLICT", "A graph return operation is already using this MongoDB target. Retry the original request.")
	}
	if err != nil {
		return nil, probeError(ctx, "MongoDB return graph storage lock could not be acquired")
	}
	return guard, nil
}

// ActivatePostgresReturnTarget opens the original destination only after it
// revalidates the sealed snapshot. Exact retries read the durable receipt.
func (s *Store) ActivatePostgresReturnTarget(ctx context.Context, expected storage.CutoverReturn, targetID string, seal storage.ReturnSeal,
	verify func(context.Context) (storage.MongoReturnReady, error)) (storage.MongoReturnActivation, error) {
	var empty storage.MongoReturnActivation
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: expected.Tenant,
		PostgresTargetID: expected.TargetID, ReturnID: expected.CutoverID, ReturnEpoch: expected.Epoch, SourceSHA256: seal.SourceSHA256}
	if err := checkMongoReturnSeal(wanted, seal); err != nil {
		return empty, err
	}
	if active, err := s.readMongoReturnActivation(ctx); err != nil {
		return empty, err
	} else if active != nil {
		return reconcileMongoReturnActivation(*active, wanted, seal)
	}
	if err := s.requireGraphObjects(); err != nil {
		return empty, err
	}
	guard, err := s.lockMongoReturnGraphs(ctx, targetID)
	if err != nil {
		return empty, err
	}
	defer func() { _ = guard.Close() }()
	ctx = context.WithValue(ctx, mongoReturnGraphLock{}, mongoReturnGraphLock{store: s, targetID: targetID})
	// Another process may have committed while we came through the initial reads.
	if active, err := s.readMongoReturnActivation(ctx); err != nil {
		return empty, err
	} else if active != nil {
		return reconcileMongoReturnActivation(*active, wanted, seal)
	}
	ready, err := verify(ctx)
	if err != nil {
		return empty, err
	}
	wanted.ReservedAt = ready.Reservation.ReservedAt
	if ready.Reservation != wanted || ready.TargetSHA256 != seal.TargetSHA256 {
		return empty, fault("TARGET_MISMATCH", "The staged MongoDB target changed after PostgreSQL sealing.")
	}
	plans, err := readCatalogs()
	if err != nil {
		return empty, err
	}
	out, err := runTransaction(ctx, s.db.Client(), wanted.ReturnID, func(ctx context.Context) (storage.MongoReturnActivation, error) {
		return s.commitMongoReturnActivation(ctx, plans, ready, seal)
	})
	return s.recoverMongoReturnActivation(ctx, wanted, seal, out, err)
}

// The activation receipt commits with the write fences. A majority read of
// that receipt can confirm the original result after the staged data changes.
func (s *Store) recoverMongoReturnActivation(ctx context.Context, wanted storage.MongoReturnReservation, seal storage.ReturnSeal,
	out storage.MongoReturnActivation, err error) (storage.MongoReturnActivation, error) {
	var uncertain *storage.TaskClaimError
	if !errors.As(err, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return out, err
	}
	readCtx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	physicalID, readErr := s.freezeSourceID(readCtx)
	if readErr != nil || physicalID != wanted.TargetID {
		return out, err
	}
	active, readErr := s.readMongoReturnActivation(readCtx)
	if readErr != nil || active == nil {
		return out, err
	}
	return reconcileMongoReturnActivation(*active, wanted, seal)
}

func reconcileMongoReturnActivation(active storage.MongoReturnActivation, expected storage.MongoReturnReservation, seal storage.ReturnSeal) (storage.MongoReturnActivation, error) {
	expected.ReservedAt = active.Reservation.ReservedAt
	seal.SealedAt = seal.SealedAt.UTC()
	if active.Reservation != expected || active.Seal != seal {
		return storage.MongoReturnActivation{}, fault("TARGET_MISMATCH", "MongoDB already activated different return coordinates.")
	}
	return active, nil
}

func (s *Store) commitMongoReturnActivation(ctx context.Context, plans []migrationCatalog, ready storage.MongoReturnReady,
	seal storage.ReturnSeal) (storage.MongoReturnActivation, error) {
	var empty storage.MongoReturnActivation
	wanted := ready.Reservation
	if active, err := s.readMongoReturnActivation(ctx); err != nil {
		return empty, err
	} else if active != nil {
		return reconcileMongoReturnActivation(*active, wanted, seal)
	}
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil {
		return empty, fault("TARGET_MISMATCH", "MongoDB return activation requires the original reservation.")
	}
	reserved, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	if err := requireMongoReturnCoverage(gate); err != nil {
		return empty, err
	}
	actual := storage.MongoReturnReady{Reservation: reserved, SchemaVersion: len(plans)}
	if err := s.fingerprintMongoReturnTarget(ctx, plans, &actual, ready.Rows[receiptCollection]); err != nil {
		return empty, err
	}
	if actual.TargetSHA256 != seal.TargetSHA256 {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return target changed before opening writes.")
	}
	now, err := s.mongoReturnActivationClock(ctx, wanted.Tenant)
	if err != nil {
		return empty, err
	}
	prior := tenantWriteState{TenantWriteFreeze: TenantWriteFreeze{Tenant: wanted.Tenant, Phase: tenantWriteFrozen, Epoch: wanted.ReturnEpoch, Operation: wanted.ReturnID}}
	next := tenantWriteState{TenantWriteFreeze: TenantWriteFreeze{Tenant: wanted.Tenant, Phase: tenantWriteOpen, Epoch: wanted.ReturnEpoch + 1}}
	if err := s.applyTenantWriteTransition(ctx, prior, next); err != nil {
		return empty, err
	}
	out := storage.MongoReturnActivation{Reservation: reserved, Seal: seal, WriteEpoch: next.Epoch, ActivatedAt: now}
	row := mongoReturnActivationDocument{ID: mongoReturnGateID, MongoReturnActivation: out, SealedSubmillis: timelineRemainder(seal.SealedAt)}
	if _, err := s.db.Collection(mongoReturnActivationCollection).InsertOne(ctx, row); err != nil {
		return empty, err
	}
	return out, nil
}

func (s *Store) mongoReturnActivationClock(ctx context.Context, tenant string) (time.Time, error) {
	var clock struct {
		Now time.Time `bson:"now"`
	}
	query := options.FindOne().SetProjection(bson.D{{Key: "now", Value: "$$NOW"}})
	if err := s.db.Collection(mongoReturnGateCollection).FindOne(ctx, bson.D{{Key: "_id", Value: mongoReturnGateID}}, query).Decode(&clock); err != nil {
		return time.Time{}, err
	}
	if clock.Now.IsZero() {
		return time.Time{}, errors.New("MongoDB could not read the activation clock")
	}
	err := s.db.Collection(projectCollection).FindOne(ctx, bson.D{{Key: "_id.tenant", Value: tenant},
		{Key: "lease_clock", Value: bson.D{{Key: "$gt", Value: clock.Now}}}}).Err()
	if err == nil {
		return time.Time{}, fault("TARGET_CLOCK_BEHIND", "The MongoDB clock has not reached the last imported lease observation.")
	}
	if !errors.Is(err, mongo.ErrNoDocuments) {
		return time.Time{}, err
	}
	return clock.Now.UTC(), nil
}
