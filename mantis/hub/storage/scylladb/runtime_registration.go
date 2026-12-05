// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"strings"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeRegistrations = (*TenantStore)(nil)

const (
	registrationFamily   = "agent-registration"
	registrationPending  = "pending"
	registrationApproved = "approved"
	registrationRejected = "rejected"
	registrationClaimed  = "claimed"
	registrationExpired  = "expired"
)

type runtimeRegistration struct {
	storage.RuntimeRegistration
	ProofDigest string
}

func runtimeRegistrationKey(id string) string { return registrationFamily + "/" + id }

func expirableRegistration(state string) bool {
	return state == registrationPending || state == registrationApproved
}

func validRegistrationName(name string) bool {
	return strings.TrimSpace(name) != "" && len(name) <= 128 && storage.ValidTaskText(name)
}

func validRegistrationRequest(id string) bool { return id == "" || storage.ValidRuntimeIdentifier(id) }

func (row runtimeRegistration) valid(id string) bool {
	if row.ID != id || id == runtimeOwner || !storage.ValidRuntimeIdentifier(id) || !storage.ValidRuntimeIdentifier(row.Project) ||
		!validRegistrationName(row.Name) || !validScope(row.Scope) || !validNodeRef(row.ProofDigest) || row.Created.IsZero() ||
		!row.Expires.Equal(row.Created.Add(storage.EnrollmentLifetime)) || row.Updated.Before(row.Created) {
		return false
	}
	switch row.State {
	case registrationPending, registrationApproved, registrationRejected, registrationClaimed, registrationExpired:
		return true
	default:
		return false
	}
}

func unavailableRegistration() error {
	return runtimeFault("CONFLICT", "Registration is pending, decided, expired, or already claimed.")
}

func readRegistration(ctx context.Context, view Snapshot, id string) (runtimeRegistration, bool, error) {
	row, found, err := record[runtimeRegistration](ctx, view, runtimeRegistrationKey(id))
	if err == nil && found && !row.valid(id) {
		return row, false, ErrNodeIntegrity
	}
	return row, found, err
}

// BeginRuntimeRegistration consumes an approval invite and reserves the identity.
func (s *TenantStore) BeginRuntimeRegistration(ctx context.Context, in storage.RuntimeRegistrationSubmission) (storage.RegistrationReference, error) {
	var empty storage.RegistrationReference
	if !validEnrollmentCode(in.Code) {
		return empty, storage.DirectEnrollmentUnavailable()
	}
	if !storage.ValidRuntimeIdentifier(in.Tenant) || !storage.ValidRuntimeIdentifier(in.ID) || in.ID == runtimeOwner ||
		!validRegistrationName(in.Name) || !validNodeRef(in.Proof) || !validRegistrationRequest(in.RequestID) {
		return empty, runtimeFault("VALIDATION", "Supply a valid Agent name, registration proof and request ID.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RegistrationReference, error) {
		invite, err := readRuntimeEnrollment(ctx, tx.snapshot, enrollmentKey(in.Code), true)
		if err != nil {
			return empty, err
		}
		proofDigest, nameDigest := contentRef([]byte(in.Proof)), contentRef([]byte(in.Name))
		key := storage.RegistrationSubmissionKey(invite.Project, contentRef([]byte(in.Code)), in.RequestID)
		if in.RequestID != "" {
			prior, found, err := receipts.Find(ctx, key)
			if err != nil {
				return empty, err
			}
			if found {
				return storage.RecoverRegistrationSubmission(prior, proofDigest, nameDigest)
			}
		}
		ref, err := tx.submitRegistration(ctx, invite, in, proofDigest)
		if err != nil || in.RequestID == "" {
			return ref, err
		}
		body, err := json.Marshal(ref)
		if err != nil {
			return empty, err
		}
		return ref, receipts.Save(ctx, key, storage.Receipt{Fingerprint: nameDigest, CredentialFingerprint: proofDigest, Body: body})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	return out, enrollmentCommitError(in.RequestID, err)
}

func (tx *runtimeMutation) submitRegistration(ctx context.Context, invite runtimeEnrollment, in storage.RuntimeRegistrationSubmission,
	proofDigest string) (storage.RegistrationReference, error) {
	var empty storage.RegistrationReference
	for _, key := range []string{runtimeRegistrationKey(in.ID), "agent/" + in.ID} {
		if _, found, err := tx.snapshot.Get(ctx, key); err != nil {
			return empty, err
		} else if found {
			return empty, runtimeFault("CONFLICT", "Registration identity already exists.")
		}
	}
	now := tx.snapshot.observedTime()
	if err := tx.consumeEnrollment(enrollmentKey(in.Code), invite, now); err != nil {
		return empty, err
	}
	project, err := projectRecord(ctx, tx.snapshot, invite.Project)
	if err != nil {
		return empty, err
	}
	row := runtimeRegistration{RuntimeRegistration: storage.RuntimeRegistration{ID: in.ID, Project: invite.Project, Name: in.Name,
		Scope: invite.Scope, Created: now, Expires: now.Add(storage.EnrollmentLifetime)}, ProofDigest: proofDigest}
	if err := tx.transitionRegistration(ctx, &project, &row, registrationPending); err != nil {
		return empty, err
	}
	return storage.RegistrationReference{ID: row.ID}, tx.put("project/"+project.ID, project)
}

func (tx *runtimeMutation) transitionRegistration(ctx context.Context, project *runtimeProject, row *runtimeRegistration, state string) error {
	row.State, row.Updated = state, tx.snapshot.observedTime()
	if err := tx.saveRegistration(ctx, *row); err != nil {
		return err
	}
	return tx.event(project, registrationEvent(*row))
}

func registrationEvent(row runtimeRegistration) storage.RuntimeProjectEvent {
	return storage.RuntimeProjectEvent{Actor: row.ID, Kind: "registration_" + row.State, Status: row.State, At: row.Updated}
}
