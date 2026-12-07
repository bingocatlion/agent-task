// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

type credentialReceipts struct {
	store  *Store
	tenant string
}

// runCredentialMutation resolves existing keyed receipts after an uncertain commit.
func runCredentialMutation[T any](ctx context.Context, s *Store, scope projectID, requestID, legacyID string,
	apply func(context.Context) (T, error),
) (T, error) {
	if requestID == "" {
		return runTenantMutation(ctx, s, scope, legacyID, apply)
	}
	return runTenantMutationWithReceipt(ctx, s, scope, requestID, func(ctx context.Context, _ bool) (T, error) {
		return apply(ctx)
	})
}

// runCredentialMutationWithContendedReceipt checks a keyed receipt after a write conflict.
// Legacy calls retain their reconciliation identifier for uncertain commits.
func runCredentialMutationWithContendedReceipt[T any](ctx context.Context, s *Store, scope projectID, requestID, legacyID string,
	apply func(context.Context) (T, error),
) (T, error) {
	if requestID == "" {
		return runTenantMutation(ctx, s, scope, legacyID, apply)
	}
	return runTenantMutationWithContendedReceipt(ctx, s, scope, requestID, func(ctx context.Context, _ bool) (T, error) {
		return apply(ctx)
	})
}

// runCredentialMutationWithReceiptLookup checks committed acknowledgements without write fences.
// Apply must authorize before it looks up a receipt and perform writes only when the lookup permits it.
func runCredentialMutationWithReceiptLookup[T any](ctx context.Context, s *Store, scope projectID, requestID string,
	apply func(context.Context) (T, error),
) (T, error) {
	if requestID != "" {
		prior, found, err := lookupTenantMutationReceipt(ctx, s, apply)
		if err != nil || found {
			return prior, err
		}
	}
	return runCredentialMutation(ctx, s, scope, requestID, "", apply)
}

func (r credentialReceipts) coordinates(key storage.CommandKey) receiptID {
	return receiptID{Scope: projectID{Tenant: r.tenant, Project: key.Project}, Principal: key.Principal,
		Kind: key.Kind, Request: key.RequestID}
}

func (r credentialReceipts) Find(ctx context.Context, key storage.CommandKey) (storage.Receipt, bool, error) {
	row, found, err := r.store.findTaskResultReceipt(ctx, r.coordinates(key))
	if err == nil && !found && readingMongoReceipt(ctx) {
		return storage.Receipt{}, false, errMutationReceiptUnconfirmed
	}
	return storage.Receipt{Fingerprint: row.Fingerprint, CredentialFingerprint: row.CredentialFingerprint, Body: row.Body}, found, err
}

func (r credentialReceipts) Save(ctx context.Context, key storage.CommandKey, receipt storage.Receipt) error {
	_, err := r.store.db.Collection(receiptCollection).InsertOne(ctx, taskResultReceipt{
		ID: r.coordinates(key), Fingerprint: receipt.Fingerprint, CredentialFingerprint: receipt.CredentialFingerprint,
		Count: 1, Body: receipt.Body})
	if mongo.IsDuplicateKeyError(err) {
		return fault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	return err
}
