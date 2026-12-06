// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/rand"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// expiryBatch records the first event of this sweep's transaction attempt.
type expiryBatch struct {
	first  eventID
	marker string
	count  int64
}

func runExpiryBatch(ctx context.Context, s *Store, key projectID, kind string,
	apply func(context.Context, *expiryBatch) (int64, error),
) (int64, error) {
	marker := rand.Text()
	var batch expiryBatch
	return runTenantMutationWithReceipt(ctx, s, key, marker, func(ctx context.Context, recoveryOnly bool) (int64, error) {
		if recoveryOnly {
			return batch.confirm(ctx, s, kind)
		}
		batch = expiryBatch{marker: marker}
		count, err := apply(ctx, &batch)
		batch.count = count
		return count, err
	})
}

func (b *expiryBatch) witness(id eventID) string {
	if b == nil || b.first.Cursor != 0 {
		return ""
	}
	b.first = id
	return b.marker
}

func (b expiryBatch) confirm(ctx context.Context, s *Store, kind string) (int64, error) {
	if b.first.Cursor < 1 || b.count <= 0 {
		return 0, errMutationReceiptUnconfirmed
	}
	var row eventDocument
	err := s.db.Collection(eventCollection).FindOne(ctx, bson.D{{Key: "_id", Value: b.first}}).Decode(&row)
	if err != nil {
		return 0, err
	}
	if row.ExpiryBatch != b.marker || row.Value.Cursor != b.first.Cursor || row.Value.Kind != kind {
		return 0, errMutationReceiptUnconfirmed
	}
	return b.count, nil
}
