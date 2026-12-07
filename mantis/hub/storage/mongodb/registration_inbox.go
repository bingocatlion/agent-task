// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mantis.local/mantis/hub/storage"
)

// ListRuntimeRegistrations returns the Owner's bounded inbox, with pending rows first.
func (s *Store) ListRuntimeRegistrations(ctx context.Context, key storage.ProjectKey, credential string) ([]storage.RuntimeRegistration, error) {
	if !validProjectKey(key) {
		return nil, fault("VALIDATION", "Supply a valid project.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	return runTransaction(ctx, s.db.Client(), "", func(ctx context.Context) ([]storage.RuntimeRegistration, error) {
		actor, _, err := s.readAuthorizedProject(ctx, key, credential)
		if err != nil {
			return nil, err
		}
		if !actor.Owner {
			return nil, fault("FORBIDDEN", "Owner access is required.")
		}
		return s.readRegistrationInbox(ctx, keyForProject(key))
	})
}

func (s *Store) readRegistrationInbox(ctx context.Context, project projectID) ([]storage.RuntimeRegistration, error) {
	out := make([]storage.RuntimeRegistration, 0, storage.RegistrationPageSize)
	collection := s.db.Collection(registrationCollection)
	for _, pending := range []bool{true, false} {
		remaining := storage.RegistrationPageSize - len(out)
		if remaining == 0 {
			break
		}
		filter := append(registrationProjectFilter(project), bson.E{Key: "needs_review", Value: pending})
		query := options.Find().SetSort(bson.D{{Key: "value.created", Value: -1}, {Key: "created_submillis", Value: -1}, {Key: "_id.registration", Value: 1}}).
			SetLimit(int64(remaining))
		rows, err := findRuntimeRows[registrationDocument](ctx, collection, filter, query)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			if row.ID.Tenant != project.Tenant || row.Value.Project != project.Project || row.NeedsReview != pending || !row.valid(row.ID) {
				return nil, errors.New("MongoDB registration inbox has an invalid row")
			}
			out = append(out, row.public())
		}
	}
	return out, nil
}

// DecideRuntimeRegistration records a decision once under the Owner and project fences.
func (s *Store) DecideRuntimeRegistration(ctx context.Context, key storage.ProjectKey, credential string, in storage.RegistrationDecisionCommand) (storage.RuntimeRegistration, error) {
	var empty storage.RuntimeRegistration
	if !validProjectKey(key) || !identifier.MatchString(in.ID) || !validRegistrationRequest(in.RequestID) {
		return empty, fault("VALIDATION", "Supply a valid project, registration and request ID.")
	}
	if in.State != registrationApproved && in.State != registrationRejected {
		return empty, fault("VALIDATION", "Choose approve or reject.")
	}
	ctx = storage.WithCredentialOperation(ctx, storage.CredentialOperation{})
	fingerprint := digestCredential(string(in.ReceiptPayload()))
	receipt := (credentialReceipts{store: s, tenant: key.Tenant}).coordinates(in.ReceiptKey(key.Project))
	result, err := runTenantMutationWithContendedReceipt(ctx, s, keyForProject(key), in.RequestID, func(ctx context.Context, recoveryOnly bool) (storage.RuntimeRegistration, error) {
		_, project, err := s.fenceOwnerProject(ctx, key, credential)
		if err != nil {
			return empty, err
		}
		if in.RequestID != "" {
			prior, found, err := readTaskResultReceipt[storage.RuntimeRegistration](ctx, s, receipt, fingerprint)
			if err != nil {
				return empty, err
			}
			if found {
				if prior.ID != in.ID || prior.Project != key.Project {
					return empty, errors.New("MongoDB registration decision receipt has different coordinates")
				}
				return prior, nil
			}
		}
		if recoveryOnly {
			return empty, errMutationReceiptUnconfirmed
		}
		out, err := s.decideRegistration(ctx, &project, in)
		if err != nil || in.RequestID == "" {
			return out, err
		}
		return out, saveTaskResultReceipt(ctx, s, receipt, fingerprint, out)
	})
	if err == nil && result.State == registrationExpired {
		err = registrationUnavailable()
	}
	return result, err
}

func (s *Store) decideRegistration(ctx context.Context, project *projectState, in storage.RegistrationDecisionCommand) (storage.RuntimeRegistration, error) {
	var empty storage.RuntimeRegistration
	id := registrationID{Tenant: project.ID.Tenant, Registration: in.ID}
	filter := bson.D{{Key: "value.project", Value: project.ID.Project}}
	row, err := s.readRegistration(ctx, id, filter)
	if errors.Is(err, mongo.ErrNoDocuments) || (err == nil && row.Value.Project != project.ID.Project) {
		return empty, fault("NOT_FOUND", "Registration not found.")
	}
	if err != nil {
		return empty, err
	}
	state := in.State
	if row.expirable() && !row.Value.Expires.After(project.LeaseClock) {
		state = registrationExpired
	} else if row.Value.State != registrationPending {
		return empty, registrationUnavailable()
	}
	if err := s.transitionRegistration(ctx, project, &row, state); err != nil {
		return empty, err
	}
	return row.public(), nil
}

func registrationProjectFilter(project projectID) bson.D {
	return bson.D{{Key: "_id.tenant", Value: project.Tenant}, {Key: "value.project", Value: project.Project}}
}
