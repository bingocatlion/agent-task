// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnTaskReceipts reads native and prior MongoDB task responses from the same frozen snapshot.
func (s *Schema) WithVerifiedMongoReturnTaskReceipts(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnTaskReceipts) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		predicate := "(" + returnTaskDetailPredicate + " OR " + returnPostgresCommandPredicate + " OR " +
			"kind IN ('" + mongoCreateCommand + "','" + mongoCheckpointCommand + "','task-handoff','claim-task','claim-next','handoff-next'))"
		receipts, err := readMongoReturnReceipts(ctx, tx, source.PostgresReturn.Tenant, predicate)
		if err != nil {
			return err
		}
		return consume(ctx, storage.MongoReturnTaskReceipts{Source: source, Receipts: receipts})
	})
}
