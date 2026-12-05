// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/subtle"

	"mantis.local/mantis/hub/storage"
)

func (s *TenantStore) ClaimRuntimeRegistration(ctx context.Context, in storage.RuntimeRegistrationClaim) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	if !storage.ValidRuntimeIdentifier(in.Tenant) || !storage.ValidRuntimeIdentifier(in.ID) || in.ID == runtimeOwner || !validNodeRef(in.Proof) {
		return empty, runtimeFault("UNAUTHORIZED", "Registration proof is invalid.")
	}
	if !validRegistrationRequest(in.RequestID) || len(in.Credential) < 16 {
		return empty, runtimeFault("VALIDATION", "Supply a valid request ID and Agent credential.")
	}
	proofDigest := contentRef([]byte(in.Proof))
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeRegistrationCredential, error) {
		row, found, err := readRegistration(ctx, tx.snapshot, in.ID)
		if err != nil {
			return empty, err
		}
		if !found || subtle.ConstantTimeCompare([]byte(row.ProofDigest), []byte(proofDigest)) != 1 {
			return empty, runtimeFault("UNAUTHORIZED", "Registration proof is invalid.")
		}
		return tx.claimRegistration(ctx, row, in, receipts)
	}
	out, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	if err != nil {
		return empty, enrollmentCommitError(in.RequestID, err)
	}
	if out.Token == "" {
		return empty, unavailableRegistration()
	}
	return out, nil
}

func (tx *runtimeMutation) claimRegistration(ctx context.Context, row runtimeRegistration,
	in storage.RuntimeRegistrationClaim, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	now := tx.snapshot.observedTime()
	if row.State == registrationClaimed && in.RequestID != "" && row.Expires.After(now) {
		return tx.replayRegistrationClaim(ctx, row, in, receipts)
	}
	if receipts.replayOnly {
		return empty, ErrCommitUnknown
	}
	if expirableRegistration(row.State) && !row.Expires.After(now) {
		project, err := projectRecord(ctx, tx.snapshot, row.Project)
		if err != nil {
			return empty, err
		}
		if err := tx.transitionRegistration(ctx, &project, &row, registrationExpired); err != nil {
			return empty, err
		}
		return empty, tx.put("project/"+project.ID, project)
	}
	if row.State != registrationApproved {
		return empty, unavailableRegistration()
	}
	project, err := projectRecord(ctx, tx.snapshot, row.Project)
	if err != nil {
		return empty, err
	}
	tx.deadline = row.Expires
	draft := storage.RuntimeAgentDraft{ProjectKey: storage.ProjectKey{Tenant: in.Tenant, Project: row.Project},
		ID: row.ID, Name: row.Name, Scope: row.Scope, Credential: in.Credential}
	row.State, row.Updated = registrationClaimed, now
	expires, err := tx.createRuntimeAgent(ctx, project, draft, "registration_claimed", row.State)
	if err != nil {
		return empty, err
	}
	if err := tx.saveRegistration(ctx, row); err != nil {
		return empty, err
	}
	actor := storage.RuntimeActor{ID: row.ID, Project: row.Project, Name: row.Name, Scope: row.Scope}
	out := storage.RuntimeRegistrationCredential{Actor: actor, Token: in.Credential, Expires: expires}
	if in.RequestID == "" {
		return out, nil
	}
	key := storage.RegistrationClaimReceiptKey(row.Project, row.ID, in.RequestID)
	receipt, err := storage.SealRegistrationClaim(in.Proof, key, out)
	if err != nil {
		return empty, err
	}
	return out, receipts.Save(ctx, key, receipt)
}

func (tx *runtimeMutation) replayRegistrationClaim(ctx context.Context, row runtimeRegistration,
	in storage.RuntimeRegistrationClaim, receipts storage.ReceiptWriter) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	key := storage.RegistrationClaimReceiptKey(row.Project, row.ID, in.RequestID)
	prior, found, err := receipts.Find(ctx, key)
	if err != nil {
		return empty, err
	}
	if !found {
		return empty, unavailableRegistration()
	}
	if prior.Fingerprint != storage.RegistrationClaimReceiptFingerprint || !validNodeRef(prior.CredentialFingerprint) {
		return empty, ErrNodeIntegrity
	}
	actor := storage.RuntimeActor{ID: row.ID, Project: row.Project, Name: row.Name, Scope: row.Scope}
	active, err := registrationPrimaryActive(ctx, tx.snapshot, actor, prior.CredentialFingerprint)
	if err != nil {
		return empty, err
	}
	if !active {
		return empty, unavailableRegistration()
	}
	out, err := storage.OpenRegistrationClaim(in.Proof, key, prior)
	if err == nil && out.Actor != actor {
		return empty, ErrNodeIntegrity
	}
	return out, err
}
