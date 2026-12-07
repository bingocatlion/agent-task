// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

const tenantCutoverSealCollection = "tenant_cutover_seals"

type mongoCutoverSealDocument struct {
	ID                       mongoFreezeOriginID `bson:"_id"`
	storage.MongoCutoverSeal `bson:",inline"`
}

func (row mongoCutoverSealDocument) matches(state tenantWriteState) bool {
	seal := row.MongoCutoverSeal
	return seal.Valid() && row.ID.Tenant == state.Tenant && seal.Tenant == state.Tenant &&
		seal.Operation == state.Operation && seal.SealedEpoch == state.Epoch && seal.Source.SourceID == state.SourceID &&
		state.Phase == tenantWriteSealed
}

func (s *Store) requireCutoverSeal(ctx context.Context, state tenantWriteState) (storage.MongoCutoverSeal, error) {
	var row mongoCutoverSealDocument
	filter := bson.D{{Key: "_id", Value: mongoFreezeOriginID{Tenant: state.Tenant}}}
	err := s.db.Collection(tenantCutoverSealCollection).FindOne(ctx, filter).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && !row.matches(state)) {
		return storage.MongoCutoverSeal{}, errors.New("MongoDB sealed tenant has a missing or invalid source seal")
	}
	return row.MongoCutoverSeal, err
}

// ReadTenantCutoverSeal returns the persisted proof only from the original source.
func (s *Store) ReadTenantCutoverSeal(ctx context.Context, tenant, owner string) (*storage.MongoCutoverSeal, error) {
	if !identifier.MatchString(tenant) {
		return nil, fault("VALIDATION", "Supply a valid tenant.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	metadataCtx := ctx
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (*storage.MongoCutoverSeal, error) {
		if err := s.authorizeTenantFreeze(ctx, tenant, owner); err != nil {
			return nil, err
		}
		state, err := s.tenantWriteState(ctx, tenant)
		if err != nil || state.Phase == tenantWriteOpen {
			return nil, err
		}
		state.SourceID, err = s.verifyFreezeOrigin(ctx, metadataCtx, state)
		if err != nil || state.Phase == tenantWriteFrozen {
			return nil, err
		}
		seal, err := s.requireCutoverSeal(ctx, state)
		if err != nil {
			return nil, err
		}
		return &seal, nil
	})
}

// SealTenantCutover rechecks the original snapshot in the transaction that
// replaces all thawable lanes with a durable binding to the verified target.
func (s *Store) SealTenantCutover(ctx context.Context, owner string, target storage.MongoCutoverTarget) (storage.MongoCutoverSeal, error) {
	var empty storage.MongoCutoverSeal
	if !target.Valid() || target.Source.Epoch == math.MaxInt64 {
		return empty, fault("VALIDATION", "Supply the exact verified MongoDB backup, freeze and staged target.")
	}
	plans, err := readCatalogs()
	if err != nil {
		return empty, err
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	metadataCtx := ctx
	result, err := runTransaction(ctx, s.db.Client(), target.Operation, func(ctx context.Context) (storage.MongoCutoverSeal, error) {
		if err := s.authorizeTenantFreeze(ctx, target.Tenant, owner); err != nil {
			return empty, err
		}
		prior, err := s.tenantWriteState(ctx, target.Tenant)
		if err != nil {
			return empty, err
		}
		if prior.Phase == tenantWriteOpen {
			return empty, fault("SOURCE_MISMATCH", "The MongoDB source tenant is no longer frozen.")
		}
		prior.SourceID, err = s.verifyFreezeOrigin(ctx, metadataCtx, prior)
		if err != nil {
			return empty, err
		}
		if prior.Phase == tenantWriteSealed {
			return s.matchCutoverSeal(ctx, prior, target)
		}
		if prior.SourceID != target.Source.SourceID || prior.Operation != target.Operation || prior.Epoch != target.Source.Epoch {
			return empty, fault("SOURCE_MISMATCH", "The MongoDB source freeze does not match the staged target.")
		}
		_, catalog, err := s.snapshotLedger(ctx, plans)
		if err != nil {
			return empty, err
		}
		if catalog.Version != target.Source.CatalogVersion || len(catalog.Pending) != 0 {
			return empty, fault("SOURCE_MISMATCH", "The MongoDB backup and source catalog versions differ.")
		}
		if err := s.requireFrozenCatalogDigest(ctx, plans, target.Tenant, catalog.Version, target.Source.TenantSHA256); err != nil {
			return empty, err
		}
		next := prior
		next.Phase, next.Epoch = tenantWriteSealed, prior.Epoch+1
		if err := s.applyTenantWriteTransition(ctx, prior, next); err != nil {
			return empty, err
		}
		seal := storage.MongoCutoverSeal{MongoCutoverTarget: target, SealedEpoch: next.Epoch, SealedAt: time.Now().UTC().Truncate(time.Millisecond)}
		row := mongoCutoverSealDocument{ID: mongoFreezeOriginID{Tenant: target.Tenant}, MongoCutoverSeal: seal}
		if _, err := s.db.Collection(tenantCutoverSealCollection).InsertOne(ctx, row); err != nil {
			return empty, err
		}
		return seal, nil
	})
	return recoverMongoCutoverCommit(ctx, s, target.Source.SourceID, result, err, func(ctx context.Context) (storage.MongoCutoverSeal, error) {
		if err := s.authorizeTenantFreeze(ctx, target.Tenant, owner); err != nil {
			return empty, err
		}
		state, err := s.tenantWriteState(ctx, target.Tenant)
		if err != nil {
			return empty, err
		}
		id, err := s.readFreezeOrigin(ctx, state)
		if err != nil {
			return empty, err
		}
		if id != target.Source.SourceID {
			return empty, fault("SOURCE_MISMATCH", "The MongoDB freeze belongs to a different source.")
		}
		state.SourceID = id
		return s.matchCutoverSeal(ctx, state, target)
	})
}

func (s *Store) matchCutoverSeal(ctx context.Context, state tenantWriteState, target storage.MongoCutoverTarget) (storage.MongoCutoverSeal, error) {
	seal, err := s.requireCutoverSeal(ctx, state)
	if err != nil {
		return storage.MongoCutoverSeal{}, err
	}
	if seal.MongoCutoverTarget != target {
		return storage.MongoCutoverSeal{}, fault("SOURCE_SEALED", "The MongoDB source is already sealed for different target coordinates.")
	}
	return seal, nil
}
