// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

type mongoReturnVerificationKey struct{}

type mongoReturnVerification struct {
	store    *Store
	session  *mongo.Session
	targetID string
}

func (s *Store) mongoReturnVerification(ctx context.Context) (mongoReturnVerification, bool) {
	scope, ok := ctx.Value(mongoReturnVerificationKey{}).(mongoReturnVerification)
	return scope, ok && scope.store == s && mongo.SessionFromContext(ctx) == scope.session
}

func (s *Store) runMongoReturnStage(ctx context.Context, wanted storage.MongoReturnReservation,
	apply func(context.Context) (storage.MongoReturnDataStage, error)) (storage.MongoReturnDataStage, error) {
	if _, ok := s.mongoReturnVerification(ctx); ok {
		result, err := apply(ctx)
		if err != nil {
			return storage.MongoReturnDataStage{}, publicTransactionError(ctx, err)
		}
		return result, nil
	}
	result, err := runTransaction(ctx, s.db.Client(), wanted.ReturnID, apply)
	// The snapshot shares readiness verification's write guard. A missing
	// receipt cannot advance the gate or repeat a staged write.
	return recoverMongoReturnCommit(ctx, s, wanted.TargetID, result, err, apply)
}

// recoverMongoReturnCommit confirms the operation only on the original
// physical database and only if its matching receipt is readable.
func recoverMongoReturnCommit[T any](ctx context.Context, s *Store, targetID string, result T, commitErr error,
	readReceipt func(context.Context) (T, error)) (T, error) {
	var uncertain *storage.TaskClaimError
	if !errors.As(commitErr, &uncertain) || uncertain.Code != "COMMIT_UNKNOWN" || ctx.Err() != nil {
		return result, commitErr
	}
	ctx, cancel := context.WithTimeout(ctx, taskTransactionTimeout)
	defer cancel()
	physicalID, err := s.freezeSourceID(ctx)
	if err != nil || physicalID != targetID {
		return result, commitErr
	}
	ctx, end, err := s.startMongoReturnSnapshot(ctx, targetID)
	if err != nil {
		return result, commitErr
	}
	defer end()
	confirmed, err := readReceipt(ctx)
	if err != nil {
		return result, commitErr
	}
	return confirmed, nil
}

func (s *Store) startMongoReturnSnapshot(ctx context.Context, targetID string) (context.Context, func(), error) {
	session, err := s.db.Client().StartSession(options.Session().SetSnapshot(true))
	if err != nil {
		return nil, nil, probeError(ctx, "MongoDB return verification session could not be started")
	}
	scope := mongoReturnVerification{store: s, session: session, targetID: targetID}
	scoped := context.WithValue(mongo.NewSessionContext(ctx, session), mongoReturnVerificationKey{}, scope)
	return scoped, func() { session.EndSession(ctx) }, nil
}

func requireMongoReturnCoverage(gate mongoReturnGate) error {
	if gate.Catalog == nil || len(gate.Catalog.Deferred) != 0 {
		return fault("CUTOVER_INCOMPLETE", "The MongoDB return destination still has missing stages or deferred data.")
	}
	return nil
}

// VerifyPostgresReturnTarget checks the existing projections in one read-only
// majority snapshot. The caller supplies replays from the same verified source.
func (s *Store) VerifyPostgresReturnTarget(ctx context.Context, targetID string, source storage.MongoReturnSource,
	replay func(context.Context) error) (storage.MongoReturnReady, error) {
	var empty storage.MongoReturnReady
	if err := s.auditMongoReturnTarget(ctx, targetID); err != nil {
		return empty, err
	}
	plans, err := readCatalogs()
	if err != nil {
		return empty, err
	}
	ctx, end, err := s.startMongoReturnSnapshot(ctx, targetID)
	if err != nil {
		return empty, err
	}
	defer end()
	frozen := source.PostgresReturn
	wanted := storage.MongoReturnReservation{Phase: mongoReturnPhaseReserved, TargetID: targetID, Tenant: frozen.Tenant,
		PostgresTargetID: frozen.TargetID, ReturnID: frozen.CutoverID, ReturnEpoch: frozen.Epoch, SourceSHA256: source.SourceSHA256}
	gate, err := s.readMongoReturnGate(ctx)
	if err != nil {
		return empty, err
	}
	if gate.Reservation == nil {
		return empty, fault("TARGET_MISMATCH", "The MongoDB return destination has no reservation.")
	}
	reservation, err := s.replayMongoReturnReservation(ctx, gate.Reservation, wanted)
	if err != nil {
		return empty, err
	}
	if err := requireMongoReturnCoverage(gate); err != nil {
		return empty, err
	}
	if err := replay(ctx); err != nil {
		return empty, err
	}
	report := storage.MongoReturnReady{Format: storage.MongoReturnReadyFormat, Reservation: reservation, SchemaVersion: len(plans)}
	receiptCount := source.Rows["command_receipts"] + source.Rows["rule_catalog_receipts"] + source.Rows["legacy_rule_publish_receipts"]
	if err := s.fingerprintMongoReturnTarget(ctx, plans, &report, receiptCount); err != nil {
		return empty, err
	}
	return report, nil
}

func (s *Store) fingerprintMongoReturnTarget(ctx context.Context, plans []migrationCatalog,
	report *storage.MongoReturnReady, receiptCount int64) error {
	tenant := report.Reservation.Tenant
	digest := newTenantCatalogDigest(tenant)
	digest.Write([]byte(storage.MongoReturnReadyFormat + "\x00"))
	collections := catalogSnapshotCollections(plans)
	report.Rows = make(map[string]int64, len(collections))
	verified := mongoReturnVerifiedCollections()
	for _, name := range collections {
		count, err := s.digestMongoReturnCollection(ctx, digest, name, tenant, verified[name])
		if err != nil {
			return err
		}
		report.Rows[name] = count
	}
	if report.Rows[mongoReturnGateCollection] != 1 || report.Rows[tenantWriteCollection] != tenantWriteLanes {
		return fault("TARGET_MISMATCH", "The MongoDB return destination gate or write fences contain unexpected rows.")
	}
	if report.Rows[receiptCollection] != receiptCount {
		return mongoReturnCoreMismatch(receiptCollection)
	}
	// BSON 030 adds an empty activation receipt collection to staged targets.
	// Existing v1 readiness digests retain their BSON 029 domain.
	report.TargetSHA256 = digest.finish(mongoReturnGateVersion)
	return nil
}

func mongoReturnVerifiedCollections() map[string]bool {
	collections := make(map[string]bool)
	for _, name := range slices.Concat(mongoReturnCoreCollections, mongoReturnAuthorityCollections, mongoReturnRefCollections,
		mongoReturnGraphCollections, mongoReturnLegacyCollections, mongoReturnRuleCollections, mongoReturnRegistrationCollections,
		mongoReturnRunnerCollections, []string{mongoReturnGateCollection, tenantWriteCollection, checkpointCollection,
			writebackCollection, receiptCollection, receiptItemCollection, planDocumentCollection, planContentKeyCollection,
			planStageCollection, planPreviewCollection, planBundlePartCollection, planConflictCollection, memoryHeadCollection,
			memoryRevisionCollection, memoryFileConflictCollection, memoryFilePinCollection}) {
		collections[name] = true
	}
	return collections
}

func (s *Store) digestMongoReturnCollection(ctx context.Context, digest tenantCatalogDigest, name, tenant string, verified bool) (count int64, err error) {
	cursor, err := s.db.Collection(name).Find(ctx, bson.D{}, options.Find().SetSort(bson.D{{Key: "_id", Value: 1}}))
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, cursor.Close(ctx)) }()
	for cursor.Next(ctx) {
		if !verified {
			return 0, mongoReturnCoreMismatch(name)
		}
		if name == mongoReturnGateCollection {
			if id, ok := cursor.Current.Lookup("_id").StringValueOK(); !ok || id != mongoReturnGateID {
				return 0, mongoReturnCoreMismatch(name)
			}
		} else if scope, err := archiveRowTenant(name, cursor.Current); err != nil || scope != tenant {
			return 0, mongoReturnCoreMismatch(name)
		}
		digest.add(name, cursor.Current)
		count++
	}
	return count, cursor.Err()
}
