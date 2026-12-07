// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"crypto/subtle"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

// ClaimRuntimeRegistration activates an approved project identity using its original proof.
func (s *Store) ClaimRuntimeRegistration(ctx context.Context, in storage.RuntimeRegistrationClaim) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	if !identifier.MatchString(in.Tenant) || !identifier.MatchString(in.ID) || in.ID == "owner" || !storage.ValidSHA256(in.Proof) {
		return empty, fault("UNAUTHORIZED", "Registration proof is invalid.")
	}
	if !validRegistrationRequest(in.RequestID) || !validEnrollmentCredential(in.Credential) {
		return empty, fault("VALIDATION", "Supply a valid request ID and Agent credential.")
	}
	id := registrationID{Tenant: in.Tenant, Registration: in.ID}
	proof := digestCredential(in.Proof)
	result, err := runTenantMutationWithContendedReceipt(ctx, s, tenantWriteScope(in.Tenant), in.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.RuntimeRegistrationCredential, error) {
		item, err := s.readRegistration(ctx, id, bson.D{{Key: "proof_digest", Value: proof}})
		if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && subtle.ConstantTimeCompare([]byte(item.ProofDigest), []byte(proof)) != 1) {
			return empty, fault("UNAUTHORIZED", "Registration proof is invalid.")
		}
		if err != nil {
			return empty, err
		}
		key := storage.ProjectKey{Tenant: id.Tenant, Project: item.Value.Project}
		if item.Value.State == registrationClaimed && in.RequestID != "" {
			return s.replayRegistrationClaim(ctx, key, item, in)
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		project, err := s.fenceLeaseProject(ctx, key)
		if err != nil {
			return empty, err
		}
		return s.activateRegistrationClaim(ctx, &project, item, in)
	})
	if err != nil {
		return empty, err
	}
	if result.Token == "" {
		return empty, registrationUnavailable()
	}
	return result, nil
}

func (s *Store) activateRegistrationClaim(ctx context.Context, project *projectState, item registrationDocument,
	in storage.RuntimeRegistrationClaim) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	if item.expirable() && !item.Value.Expires.After(project.LeaseClock) {
		return empty, s.transitionRegistration(ctx, project, &item, registrationExpired)
	}
	if item.Value.State != registrationApproved {
		return empty, registrationUnavailable()
	}
	out, err := s.activateEnrolledAgent(ctx, *project, item.ID.Registration, item.Value.Name, item.Value.Scope, in.Credential)
	if err != nil {
		return empty, err
	}
	if err := s.transitionRegistration(ctx, project, &item, registrationClaimed); err != nil {
		return empty, err
	}
	if in.RequestID == "" {
		return out, nil
	}
	key := storage.RegistrationClaimReceiptKey(project.ID.Project, out.Actor.ID, in.RequestID)
	receipt, err := storage.SealRegistrationClaim(in.Proof, key, out)
	if err != nil {
		return empty, err
	}
	return out, (credentialReceipts{store: s, tenant: project.ID.Tenant}).Save(ctx, key, receipt)
}

func (s *Store) replayRegistrationClaim(ctx context.Context, projectKey storage.ProjectKey, item registrationDocument,
	in storage.RuntimeRegistrationClaim) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	key := storage.RegistrationClaimReceiptKey(projectKey.Project, item.ID.Registration, in.RequestID)
	receipt, found, err := (credentialReceipts{store: s, tenant: projectKey.Tenant}).Find(ctx, key)
	if err != nil {
		return empty, err
	}
	if !found {
		return empty, registrationUnavailable()
	}
	active, err := s.registrationCredentialStillActive(ctx, projectKey, item.ID.Registration, item.Value.Scope, receipt.CredentialFingerprint, item.Value.Expires)
	if err != nil {
		return empty, err
	}
	if !active {
		return empty, registrationUnavailable()
	}
	return storage.OpenRegistrationClaim(in.Proof, key, receipt)
}

func (s *Store) registrationCredentialStillActive(ctx context.Context, projectKey storage.ProjectKey, agent, scope, digest string, until time.Time) (bool, error) {
	// Order the credential, Agent and grant fences before the project, as in credential rotation.
	token := credentialID{Tenant: projectKey.Tenant, Digest: digest}
	authority := storage.WithCredentialRequestChannel(storage.WithCredentialOperation(ctx, storage.CredentialOperation{}), storage.CredentialChannelREST)
	actor, err := lookupRuntimeActorByDigest(authority, token, projectKey.Project, s.fence, false)
	if lostAuthority(err) || (err == nil && (actor.Owner || actor.Reviewer || actor.ID != agent || actor.Scope != scope)) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	project, err := s.fenceLeaseProject(ctx, projectKey)
	if err != nil {
		return false, err
	}
	if !until.After(project.LeaseClock) {
		return false, nil
	}
	latest, err := s.latestPrimaryCredential(ctx, agentID{Tenant: token.Tenant, Actor: actor.ID}, projectKey.Project)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return currentRegistrationCredential(latest, token, project), nil
}

func currentRegistrationCredential(latest credentialDocument, original credentialID, project projectState) bool {
	return latest.ID == original && latest.Active && latest.Revoked == nil && latest.Expires.After(project.LeaseClock) &&
		latest.Authority.Channel == storage.CredentialChannelBoth && latest.Authority.Policy == ""
}
