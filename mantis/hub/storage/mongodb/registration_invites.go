// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"mantis.local/mantis/hub/storage"
)

// CreateRuntimeEnrollment stores a one-use project invitation by digest.
func (s *Store) CreateRuntimeEnrollment(ctx context.Context, in storage.RuntimeEnrollmentDraft) (time.Time, error) {
	issued, err := s.CreateRuntimeEnrollmentWithReceipt(ctx, storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: in})
	return issued.Expires, err
}

func (s *Store) CreateRuntimeEnrollmentWithReceipt(ctx context.Context, in storage.RuntimeEnrollmentIssuance) (storage.RuntimeIssuedEnrollment, error) {
	var empty storage.RuntimeIssuedEnrollment
	if !validProjectKey(in.ProjectKey) || !validAgentScope(in.Scope) || !validEnrollmentCode(in.Code) {
		return empty, fault("VALIDATION", "Supply a valid project, scope and invitation code.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTenantMutationWithContendedReceipt(ctx, s, keyForProject(in.ProjectKey), in.RequestID, func(ctx context.Context, _ bool) (storage.RuntimeIssuedEnrollment, error) {
		actor, project, err := s.fenceOwnerProject(ctx, in.ProjectKey, in.OwnerCredential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, credentialReceipts{store: s, tenant: in.Tenant}, storage.CredentialRotationKey(in.OwnerCredential),
			func(prior storage.RuntimeIssuedEnrollment) (bool, error) {
				return s.enrollmentAvailable(ctx, in, prior.Code, project.LeaseClock)
			}, func() (storage.RuntimeIssuedEnrollment, error) {
				row := enrollmentDocument{ID: enrollmentID{Tenant: in.Tenant, Digest: digestCredential(in.Code)},
					Project: in.Project, Scope: in.Scope, Approval: in.Approval, Expires: project.LeaseClock.Add(storage.EnrollmentLifetime).UTC()}
				_, err := s.db.Collection(enrollmentCollection).InsertOne(ctx, row)
				if mongo.IsDuplicateKeyError(err) {
					return empty, fault("CONFLICT", "An enrollment code already exists.")
				}
				if err == nil && in.RequestID != "" {
					err = s.appendLeaseEvent(ctx, &project, "", actor.ID, "enrollment_issued", "active")
				}
				return storage.RuntimeIssuedEnrollment{Code: in.Code, Expires: row.Expires}, err
			})
	})
}

func (s *Store) enrollmentAvailable(ctx context.Context, in storage.RuntimeEnrollmentIssuance, code string, now time.Time) (bool, error) {
	var row enrollmentDocument
	id := enrollmentID{Tenant: in.Tenant, Digest: digestCredential(code)}
	err := s.db.Collection(enrollmentCollection).FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&row)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return false, nil
	}
	return err == nil && row.Project == in.Project && row.Scope == in.Scope && row.Approval == in.Approval && row.Used == nil && row.originalExpiry().After(now), err
}

// EnrollRuntimeAgent activates a direct invitation and its primary credential atomically.
func (s *Store) EnrollRuntimeAgent(ctx context.Context, in storage.RuntimeEnrollmentUse) (storage.RuntimeActor, time.Time, error) {
	if !validEnrollmentCode(in.Code) {
		return storage.RuntimeActor{}, time.Time{}, invalidEnrollment()
	}
	if !validRegistrationSubject(in.Tenant, in.ID, in.Name) || !validEnrollmentCredential(in.Credential) {
		return storage.RuntimeActor{}, time.Time{}, fault("VALIDATION", "Supply a valid Agent name and credential.")
	}
	result, err := runTenantMutation(ctx, s, tenantWriteScope(in.Tenant), "", func(ctx context.Context) (storage.RuntimeRegistrationCredential, error) {
		var empty storage.RuntimeRegistrationCredential
		invite, project, err := s.registrationInvitation(ctx, in, false, false)
		if err != nil {
			return empty, err
		}
		if err := s.consumeRegistrationInvitation(ctx, invite, project.LeaseClock); err != nil {
			return empty, err
		}
		return s.activateEnrolledAgent(ctx, project, in.ID, in.Name, invite.Scope, in.Credential)
	})
	return result.Actor, result.Expires, err
}

func (s *Store) EnrollRuntimeAgentWithReceipt(ctx context.Context, in storage.RuntimeDirectEnrollment) (storage.RuntimeRegistrationCredential, error) {
	var zero storage.RuntimeRegistrationCredential
	if !validEnrollmentCode(in.Code) {
		return zero, invalidEnrollment()
	}
	if !validRegistrationSubject(in.Tenant, in.ID, in.Name) || !validEnrollmentCredential(in.Credential) ||
		!identifier.MatchString(in.RequestID) || !storage.ValidSHA256(in.Proof) {
		return zero, fault("VALIDATION", "Supply a valid Agent name, request ID and enrollment proof.")
	}
	return runTenantMutationWithContendedReceipt(ctx, s, tenantWriteScope(in.Tenant), in.RequestID, func(ctx context.Context, _ bool) (storage.RuntimeRegistrationCredential, error) {
		invite, err := s.readRegistrationInvitation(ctx, in.RuntimeEnrollmentUse, false, true)
		if err != nil {
			return zero, err
		}
		key := storage.ProjectKey{Tenant: in.Tenant, Project: invite.Project}
		return in.Record(ctx, invite.Project, invite.Scope, credentialReceipts{store: s, tenant: in.Tenant},
			func(issued storage.RuntimeRegistrationCredential, digest string) (bool, error) {
				if invite.Used == nil {
					return false, nil
				}
				return s.registrationCredentialStillActive(ctx, key, issued.Actor.ID, invite.Scope, digest, invite.originalExpiry())
			}, func() (storage.RuntimeRegistrationCredential, error) {
				project, err := s.fenceLeaseProject(ctx, key)
				if err != nil {
					return zero, err
				}
				if err := s.consumeRegistrationInvitation(ctx, invite, project.LeaseClock); err != nil {
					return zero, err
				}
				out, err := s.activateEnrolledAgent(ctx, project, in.ID, in.Name, invite.Scope, in.Credential)
				if err != nil {
					return zero, err
				}
				return out, s.appendLeaseEvent(ctx, &project, "", in.ID, "agent_enrolled", "active")
			})
	})
}

func (s *Store) activateEnrolledAgent(ctx context.Context, project projectState, id, name, scope, credential string) (storage.RuntimeRegistrationCredential, error) {
	key := storage.ProjectKey{Tenant: project.ID.Tenant, Project: project.ID.Project}
	draft := storage.RuntimeAgentDraft{ProjectKey: key, ID: id, Name: name, Scope: scope, Credential: credential}
	expires, err := s.insertRuntimeAgent(ctx, draft, project.LeaseClock)
	if err != nil {
		return storage.RuntimeRegistrationCredential{}, err
	}
	return storage.RuntimeRegistrationCredential{
		Actor: storage.RuntimeActor{ID: id, Project: key.Project, Name: name, Scope: scope}, Token: credential, Expires: expires,
	}, nil
}

// BeginRuntimeRegistration consumes an approval invitation without activating the Agent.
func (s *Store) BeginRuntimeRegistration(ctx context.Context, in storage.RuntimeRegistrationSubmission) (storage.RegistrationReference, error) {
	var empty storage.RegistrationReference
	if !validEnrollmentCode(in.Code) {
		return empty, invalidEnrollment()
	}
	if !validRegistrationSubject(in.Tenant, in.ID, in.Name) || !storage.ValidSHA256(in.Proof) || !validRegistrationRequest(in.RequestID) {
		return empty, fault("VALIDATION", "Supply an Agent name and a 32-byte lowercase hexadecimal registration proof.")
	}
	proofDigest, nameDigest := digestCredential(in.Proof), digestCredential(in.Name)
	return runTenantMutationWithContendedReceipt(ctx, s, tenantWriteScope(in.Tenant), in.RequestID, func(ctx context.Context, _ bool) (storage.RegistrationReference, error) {
		invite, project, err := s.registrationInvitation(ctx, in.RuntimeEnrollmentUse, true, in.RequestID != "")
		if err != nil {
			return empty, err
		}
		key := storage.RegistrationSubmissionKey(invite.Project, invite.ID.Digest, in.RequestID)
		receipts := credentialReceipts{store: s, tenant: in.Tenant}
		if in.RequestID != "" {
			prior, found, err := receipts.Find(ctx, key)
			if err != nil {
				return empty, err
			}
			if found {
				return storage.RecoverRegistrationSubmission(prior, proofDigest, nameDigest)
			}
		}
		if err := s.consumeRegistrationInvitation(ctx, invite, project.LeaseClock); err != nil {
			return empty, err
		}
		now := project.LeaseClock.UTC()
		record := registrationDocument{ID: registrationID{Tenant: in.Tenant, Registration: in.ID}, ProofDigest: proofDigest, NeedsReview: true,
			Value: storage.RuntimeRegistration{ID: in.ID, Project: invite.Project, Name: in.Name, Scope: invite.Scope, State: registrationPending,
				Created: now, Updated: now, Expires: now.Add(storage.EnrollmentLifetime)}}
		if _, err := s.db.Collection(registrationCollection).InsertOne(ctx, record); err != nil {
			if mongo.IsDuplicateKeyError(err) {
				err = fault("CONFLICT", "Registration already exists.")
			}
			return empty, err
		}
		event := "registration_" + registrationPending
		if err := s.appendLeaseEvent(ctx, &project, "", in.ID, event, registrationPending); err != nil {
			return empty, err
		}
		ref := storage.RegistrationReference{ID: in.ID}
		if in.RequestID == "" {
			return ref, nil
		}
		body, err := json.Marshal(ref)
		if err != nil {
			return empty, err
		}
		return ref, receipts.Save(ctx, key, storage.Receipt{Fingerprint: nameDigest, CredentialFingerprint: proofDigest, Body: body})
	})
}

// registrationInvitation resolves the project and obtains its primary-clock write fence.
func (s *Store) registrationInvitation(ctx context.Context, in storage.RuntimeEnrollmentUse, approval, replay bool) (enrollmentDocument, projectState, error) {
	invite, err := s.readRegistrationInvitation(ctx, in, approval, replay)
	if err != nil {
		return invite, projectState{}, err
	}
	project, err := s.fenceLeaseProject(ctx, storage.ProjectKey{Tenant: in.Tenant, Project: invite.Project})
	return invite, project, err
}

func (s *Store) readRegistrationInvitation(ctx context.Context, in storage.RuntimeEnrollmentUse, approval, replay bool) (enrollmentDocument, error) {
	var invite enrollmentDocument
	id := enrollmentID{Tenant: in.Tenant, Digest: digestCredential(in.Code)}
	filter := bson.D{{Key: "_id", Value: id}, {Key: "approval_required", Value: approval}}
	if !replay {
		filter = append(filter, bson.E{Key: "used_at", Value: nil})
	}
	err := s.db.Collection(enrollmentCollection).FindOne(ctx, filter).Decode(&invite)
	if errors.Is(err, mongo.ErrNoDocuments) {
		return invite, invalidEnrollment()
	}
	if err != nil {
		return invite, err
	}
	if invite.ID != id || invite.Approval != approval || !identifier.MatchString(invite.Project) ||
		!validAgentScope(invite.Scope) || !invite.validTiming() {
		return invite, errors.New("MongoDB registration invitation metadata has invalid coordinates")
	}
	return invite, nil
}

func (s *Store) consumeRegistrationInvitation(ctx context.Context, invite enrollmentDocument, now time.Time) error {
	if invite.Used != nil || !invite.Expires.After(now) {
		return invalidEnrollment()
	}
	filter := bson.D{{Key: "_id", Value: invite.ID}, {Key: "project", Value: invite.Project},
		{Key: "used_at", Value: nil}, {Key: "expires_at", Value: bson.D{{Key: "$gt", Value: now}}}}
	update := bson.D{{Key: "$set", Value: bson.D{{Key: "used_at", Value: now.UTC()}}}}
	result, err := s.db.Collection(enrollmentCollection).UpdateOne(ctx, filter, update)
	if err == nil && result.MatchedCount != 1 {
		err = invalidEnrollment()
	}
	return err
}
