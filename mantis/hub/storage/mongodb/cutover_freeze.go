// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"math"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// TenantWriteFreeze describes one source tenant's persisted admission state.
type TenantWriteFreeze struct {
	Tenant    string `json:"tenant"`
	Phase     string `json:"phase"`
	Epoch     int64  `json:"epoch"`
	Operation string `json:"operation,omitempty"`
	SourceID  string `json:"source_id,omitempty"`
}

// InspectTenantWriteFreeze reads the existing admission state under the tenant Owner.
func (s *Store) InspectTenantWriteFreeze(ctx context.Context, tenant, credential string) (TenantWriteFreeze, error) {
	if !identifier.MatchString(tenant) {
		return TenantWriteFreeze{}, fault("VALIDATION", "Supply a valid tenant.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	metadataCtx := ctx
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) (TenantWriteFreeze, error) {
		if err := s.authorizeTenantFreeze(ctx, tenant, credential); err != nil {
			return TenantWriteFreeze{}, err
		}
		state, err := s.tenantWriteState(ctx, tenant)
		if err == nil && state.Phase != tenantWriteOpen {
			state.SourceID, err = s.verifyFreezeOrigin(ctx, metadataCtx, state)
		}
		if err != nil {
			return TenantWriteFreeze{}, err
		}
		if state.Phase == tenantWriteSealed {
			if _, err := s.requireCutoverSeal(ctx, state); err != nil {
				return TenantWriteFreeze{}, err
			}
		}
		return state.TenantWriteFreeze, nil
	})
}

// BeginTenantWriteFreeze starts the source stop-write window after work has drained.
func (s *Store) BeginTenantWriteFreeze(ctx context.Context, tenant, credential, operation string, epoch int64) (TenantWriteFreeze, error) {
	return s.changeTenantWriteFreeze(ctx, tenant, credential, operation, epoch, true)
}

// CancelTenantWriteFreeze reopens the source only for the same freeze operation and epoch.
func (s *Store) CancelTenantWriteFreeze(ctx context.Context, tenant, credential, operation string, epoch int64) (TenantWriteFreeze, error) {
	return s.changeTenantWriteFreeze(ctx, tenant, credential, operation, epoch, false)
}

// changeTenantWriteFreeze locks all mutation lanes in the same transaction
// that verifies quiescence. Each admitted business transaction owns one lane.
func (s *Store) changeTenantWriteFreeze(ctx context.Context, tenant, credential, operation string, epoch int64, freeze bool) (TenantWriteFreeze, error) {
	var empty TenantWriteFreeze
	if !identifier.MatchString(tenant) || !identifier.MatchString(operation) || epoch < 1 {
		return empty, fault("VALIDATION", "Supply a valid tenant, cutover operation ID and current epoch.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	metadataCtx := ctx // listCollections must run outside the transaction.
	var originalSourceID string
	result, err := runTransaction(ctx, s.db.Client(), operation, func(ctx context.Context) (TenantWriteFreeze, error) {
		if err := s.authorizeTenantFreeze(ctx, tenant, credential); err != nil {
			return empty, err
		}
		prior, err := s.tenantWriteState(ctx, tenant)
		if err != nil {
			return empty, err
		}
		next, changed, err := nextTenantWriteState(prior, operation, epoch, freeze)
		if err != nil {
			return empty, err
		}
		if changed {
			if err := s.applyTenantWriteTransition(ctx, prior, next); err != nil {
				return empty, err
			}
		}
		var sourceID string
		if freeze && changed {
			if err := s.requireQuiescentMongoTenant(ctx, tenant); err != nil {
				return empty, err
			}
			sourceID, err = s.freezeSourceID(metadataCtx)
			if err == nil {
				next.SourceID = sourceID
				err = s.recordFreezeOrigin(ctx, next.TenantWriteFreeze)
			}
		} else {
			sourceID, err = s.verifyFreezeOrigin(ctx, metadataCtx, prior)
			if freeze {
				next.SourceID = sourceID
			}
		}
		if err != nil {
			return empty, err
		}
		originalSourceID = sourceID
		return next.TenantWriteFreeze, nil
	})
	return recoverMongoCutoverCommit(ctx, s, originalSourceID, result, err, func(ctx context.Context) (TenantWriteFreeze, error) {
		if err := s.authorizeTenantFreeze(ctx, tenant, credential); err != nil {
			return empty, err
		}
		state, err := s.tenantWriteState(ctx, tenant)
		if err != nil {
			return empty, err
		}
		if _, requiresWrite, err := nextTenantWriteState(state, operation, epoch, freeze); err != nil || requiresWrite {
			return empty, fault("VERSION_CONFLICT", "The original MongoDB source transition could not be confirmed.")
		}
		id, err := s.readFreezeOrigin(ctx, state)
		if err != nil {
			return empty, err
		}
		if id != originalSourceID {
			return empty, fault("SOURCE_MISMATCH", "The MongoDB freeze belongs to a different source.")
		}
		if freeze {
			state.SourceID = id
		}
		return state.TenantWriteFreeze, nil
	})
}

type tenantWriteState struct {
	TenantWriteFreeze
	LastCancelled string
}

func nextTenantWriteState(prior tenantWriteState, operation string, epoch int64, freeze bool) (tenantWriteState, bool, error) {
	if prior.Phase == tenantWriteSealed {
		return tenantWriteState{}, false, fault("SOURCE_SEALED", "The MongoDB source is sealed for one PostgreSQL target.")
	}
	expectedPhase, nextPhase := tenantWriteOpen, tenantWriteFrozen
	lastOperation := prior.Operation
	if !freeze {
		expectedPhase, nextPhase = tenantWriteFrozen, tenantWriteOpen
		lastOperation = prior.LastCancelled
	}
	if prior.Phase == nextPhase && prior.Epoch-1 == epoch && lastOperation == operation {
		return prior, false, nil
	}
	if prior.Phase != expectedPhase || prior.Epoch != epoch || (!freeze && prior.Operation != operation) {
		return tenantWriteState{}, false, fault("VERSION_CONFLICT", "The MongoDB source freeze has changed.")
	}
	if prior.Epoch == math.MaxInt64 {
		return tenantWriteState{}, false, errors.New("MongoDB source freeze epoch is exhausted")
	}
	next := tenantWriteState{TenantWriteFreeze: TenantWriteFreeze{Tenant: prior.Tenant, Phase: nextPhase, Epoch: prior.Epoch + 1}}
	if freeze {
		next.Operation = operation
	} else {
		next.LastCancelled = operation
	}
	return next, true, nil
}

func (s *Store) authorizeTenantFreeze(ctx context.Context, tenant, credential string) error {
	actor, err := lookupRuntimeActor(ctx, tenant, "", credential, s.readAuthority, true)
	if err == nil && !actor.Owner {
		return fault("FORBIDDEN", "Owner access is required for MongoDB storage cutover.")
	}
	return err
}

func (s *Store) tenantWriteState(ctx context.Context, tenant string) (tenantWriteState, error) {
	filter := bson.D{{Key: "_id.tenant", Value: tenant}}
	query := options.Find().SetSort(bson.D{{Key: "_id.lane", Value: 1}}).SetLimit(tenantWriteLanes + 1)
	rows, err := findRuntimeRows[mongoWriteLane](ctx, s.db.Collection(tenantWriteCollection), filter, query)
	if err != nil {
		return tenantWriteState{}, err
	}
	return foldTenantWriteLanes(tenant, rows)
}

func foldTenantWriteLanes(tenant string, rows []mongoWriteLane) (tenantWriteState, error) {
	if len(rows) != tenantWriteLanes {
		return tenantWriteState{}, errors.New("MongoDB source has an incomplete write admission catalog")
	}
	first := rows[0]
	for lane, row := range rows {
		if !row.valid(mongoWriteLaneID{Tenant: tenant, Lane: lane}) || row.Phase != first.Phase || row.Epoch != first.Epoch ||
			row.Operation != first.Operation || row.LastCancelled != first.LastCancelled {
			return tenantWriteState{}, errors.New("MongoDB source write admission lanes disagree")
		}
	}
	return tenantWriteState{TenantWriteFreeze: TenantWriteFreeze{Tenant: tenant, Phase: first.Phase, Epoch: first.Epoch, Operation: first.Operation},
		LastCancelled: first.LastCancelled}, nil
}

func (s *Store) applyTenantWriteTransition(ctx context.Context, prior, next tenantWriteState) error {
	filter := bson.D{{Key: "_id.tenant", Value: prior.Tenant}, {Key: "phase", Value: prior.Phase},
		{Key: "epoch", Value: prior.Epoch}, {Key: "operation", Value: prior.Operation},
		{Key: "last_cancelled", Value: prior.LastCancelled}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "phase", Value: next.Phase}, {Key: "epoch", Value: next.Epoch},
		{Key: "operation", Value: next.Operation}, {Key: "last_cancelled", Value: next.LastCancelled}}}}
	out, err := s.db.Collection(tenantWriteCollection).UpdateMany(ctx, filter, update)
	if err == nil && out.ModifiedCount != tenantWriteLanes {
		return fault("VERSION_CONFLICT", "The MongoDB source write admission moved during the cutover request.")
	}
	return err
}

func (s *Store) requireQuiescentMongoTenant(ctx context.Context, tenant string) error {
	tenantFilter := bson.D{{Key: "_id.tenant", Value: tenant}}
	checks := []struct {
		collection string
		predicate  bson.E
		message    string
	}{
		{taskCollection, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "value.status", Value: "doing"}},
			bson.D{{Key: "runner_occupation", Value: bson.D{{Key: "$exists", Value: true}}}},
		}}, "Settle held tasks and Runner occupancy before freezing this MongoDB tenant."},
		{runnerDispatchCollection, bson.E{Key: "$or", Value: bson.A{
			bson.D{{Key: "value.status", Value: bson.D{{Key: "$nin", Value: bson.A{"succeeded", "failed", "cancelled"}}}}},
			bson.D{{Key: "value.releasepending", Value: true}},
			bson.D{{Key: "work", Value: bson.D{{Key: "$exists", Value: true}}}},
		}}, "Settle open Runner dispatches before freezing this MongoDB tenant."},
		{receiptCollection, bson.E{Key: "_id.kind", Value: storage.PendingKnowledgeRetentionKind},
			"Complete the pending knowledge retention request before freezing this MongoDB tenant."},
	}
	query := options.FindOne().SetProjection(bson.D{{Key: "_id", Value: 1}})
	for _, check := range checks {
		filter := append(tenantFilter, check.predicate)
		err := s.db.Collection(check.collection).FindOne(ctx, filter, query).Err()
		if errors.Is(err, mongo.ErrNoDocuments) {
			continue
		}
		if err != nil {
			return err
		}
		return fault("CONFLICT", check.message)
	}
	return nil
}
