// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// WithVerifiedMongoReturnRegistrations authenticates original invitations, applications and receipts in the frozen snapshot.
func (s *Schema) WithVerifiedMongoReturnRegistrations(ctx context.Context, expected storage.CutoverReturn, owner, digest string,
	consume func(context.Context, storage.MongoReturnRegistrations) error) error {
	return s.withMongoReturnSnapshot(ctx, expected, owner, digest, func(ctx context.Context, tx pgx.Tx, source storage.MongoReturnSource) error {
		tenant := source.PostgresReturn.Tenant
		invites, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT project_id,code_hash,scope,approval_required,expires_at,used_at
			FROM mantis.agent_enrollments WHERE tenant_id=$1 ORDER BY code_hash COLLATE "C"`, pgx.RowToStructByPos[storage.RuntimeArchiveEnrollment])
		if err != nil {
			return err
		}
		applications, err := collectMongoReturnRows(ctx, tx, tenant, `SELECT `+runtimeRegistrationColumns+`,proof_hash
			FROM mantis.agent_registrations WHERE tenant_id=$1 ORDER BY registration_id COLLATE "C"`,
			func(row pgx.CollectableRow) (storage.RuntimeArchiveRegistration, error) {
				var item storage.RuntimeArchiveRegistration
				err := row.Scan(&item.ID, &item.Project, &item.Name, &item.Scope, &item.State, &item.Created, &item.Expires, &item.Updated, &item.ProofDigest)
				return item, err
			})
		if err != nil {
			return err
		}
		receipts, err := readMongoReturnReceipts(ctx, tx, tenant, `(`+returnRegistrationReceiptPredicate+` OR `+returnRegistrationClaimReceiptPredicate+`)`)
		if err != nil {
			return err
		}
		return consume(ctx, storage.MongoReturnRegistrations{Source: source, Registrations: storage.RuntimeArchiveRegistrations{
			Invitations: invites, Applications: applications, Receipts: receipts}})
	})
}
