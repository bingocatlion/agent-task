// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/hex"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

const (
	tenantFreezeOriginCollection = "tenant_freeze_origins"
	tenantFreezeOriginVersion    = 27
)

type mongoFreezeOriginID struct {
	Tenant string `bson:"tenant"`
}

type mongoFreezeOrigin struct {
	ID        mongoFreezeOriginID `bson:"_id"`
	SourceID  string              `bson:"source_id"`
	Operation string              `bson:"operation"`
	Epoch     int64               `bson:"epoch"`
}

// freezeSourceID uses the server-assigned admission collection UUID. The native
// Mantis restore recreates collections and therefore cannot restore this UUID.
func (s *Store) freezeSourceID(ctx context.Context) (string, error) {
	spec, err := s.collectionSpec(ctx, tenantWriteCollection)
	if err != nil {
		return "", err
	}
	if spec == nil || !collectionShape(spec) || spec.UUID == nil || spec.UUID.Subtype != bson.TypeBinaryUUID || len(spec.UUID.Data) != 16 {
		return "", errors.New("MongoDB source write admission collection has no UUID")
	}
	return hex.EncodeToString(spec.UUID.Data), nil
}

func (row mongoFreezeOrigin) matches(state tenantWriteState) bool {
	source, err := hex.DecodeString(row.SourceID)
	return err == nil && len(source) == 16 && hex.EncodeToString(source) == row.SourceID &&
		row.ID.Tenant == state.Tenant && row.Epoch >= 2 && identifier.MatchString(row.Operation) &&
		((state.Phase == tenantWriteFrozen && row.Epoch == state.Epoch && row.Operation == state.Operation) ||
			(state.Phase == tenantWriteSealed && row.Epoch == state.Epoch-1 && row.Operation == state.Operation) ||
			(state.Phase == tenantWriteOpen && row.Epoch == state.Epoch-1 && row.Operation == state.LastCancelled))
}

func (s *Store) recordFreezeOrigin(ctx context.Context, state TenantWriteFreeze) error {
	origin := mongoFreezeOrigin{ID: mongoFreezeOriginID{Tenant: state.Tenant}, SourceID: state.SourceID,
		Operation: state.Operation, Epoch: state.Epoch}
	_, err := s.db.Collection(tenantFreezeOriginCollection).ReplaceOne(ctx, bson.D{{Key: "_id", Value: origin.ID}},
		origin, options.Replace().SetUpsert(true))
	return err
}

func (s *Store) verifyFreezeOrigin(ctx, metadataCtx context.Context, state tenantWriteState) (string, error) {
	originID, err := s.readFreezeOrigin(ctx, state)
	if err != nil {
		return "", err
	}
	id, err := s.freezeSourceID(metadataCtx)
	if err != nil {
		return "", err
	}
	if originID != id {
		return "", fault("SOURCE_MISMATCH", "The MongoDB freeze belongs to a different source or epoch.")
	}
	return id, nil
}

func (s *Store) readFreezeOrigin(ctx context.Context, state tenantWriteState) (string, error) {
	var origin mongoFreezeOrigin
	filter := bson.D{{Key: "_id", Value: mongoFreezeOriginID{Tenant: state.Tenant}}}
	err := s.db.Collection(tenantFreezeOriginCollection).FindOne(ctx, filter).Decode(&origin)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return "", fault("SOURCE_MISMATCH", "This MongoDB freeze has no original source identity.")
	}
	if err != nil {
		return "", err
	}
	if !origin.matches(state) {
		return "", fault("SOURCE_MISMATCH", "The MongoDB freeze belongs to a different source or epoch.")
	}
	return origin.SourceID, nil
}
