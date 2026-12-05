// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"errors"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

const (
	enrollmentCollection   = "agent_enrollments"
	registrationCollection = "agent_registrations"
	registrationPending    = "pending"
	registrationApproved   = "approved"
	registrationRejected   = "rejected"
	registrationExpired    = "expired"
	registrationClaimed    = "claimed"
)

type enrollmentID struct {
	Tenant string `bson:"tenant"`
	Digest string `bson:"digest"`
}

type enrollmentDocument struct {
	ID                       enrollmentID `bson:"_id"`
	Project                  string       `bson:"project"`
	Scope                    string       `bson:"scope"`
	Approval                 bool         `bson:"approval_required"`
	Expires                  time.Time    `bson:"expires_at"`
	Used                     *time.Time   `bson:"used_at,omitempty"`
	ExpiresBeforeMillisecond int          `bson:"expires_before_millisecond,omitempty"`
	UsedSubmillis            int          `bson:"used_submillis,omitempty"`
}

type registrationID struct {
	Tenant       string `bson:"tenant"`
	Registration string `bson:"registration"`
}

type registrationDocument struct {
	ID                       registrationID              `bson:"_id"`
	Value                    storage.RuntimeRegistration `bson:"value"`
	ProofDigest              string                      `bson:"proof_digest"`
	NeedsReview              bool                        `bson:"needs_review"`
	CreatedSubmillis         int                         `bson:"created_submillis,omitempty"`
	ExpiresBeforeMillisecond int                         `bson:"expires_before_millisecond,omitempty"`
	UpdatedSubmillis         int                         `bson:"updated_submillis,omitempty"`
}

// Imported expiry dates round up for the database's millisecond clock. The
// remainder restores the original deadline for the inbox and receipt checks.
func (row registrationDocument) public() storage.RuntimeRegistration {
	value := row.Value
	value.Created = value.Created.UTC().Add(time.Duration(row.CreatedSubmillis))
	value.Expires = value.Expires.UTC().Add(-time.Duration(row.ExpiresBeforeMillisecond))
	value.Updated = value.Updated.UTC().Add(time.Duration(row.UpdatedSubmillis))
	return value
}

func validRegistrationRemainder(n int) bool { return n >= 0 && n < int(time.Millisecond) }

func (row enrollmentDocument) originalExpiry() time.Time {
	return row.Expires.UTC().Add(-time.Duration(row.ExpiresBeforeMillisecond))
}

func (row enrollmentDocument) originalUse() *time.Time {
	if row.Used == nil {
		return nil
	}
	used := row.Used.UTC().Add(time.Duration(row.UsedSubmillis))
	return &used
}

func (row enrollmentDocument) validTiming() bool {
	return !row.Expires.IsZero() && validRegistrationRemainder(row.ExpiresBeforeMillisecond) && validRegistrationRemainder(row.UsedSubmillis) &&
		(row.Used != nil || row.UsedSubmillis == 0)
}

func (row registrationDocument) valid(id registrationID) bool {
	value := row.public()
	if row.ID != id || row.Value.ID != id.Registration || !identifier.MatchString(id.Registration) ||
		!identifier.MatchString(row.Value.Project) || !validAgentScope(row.Value.Scope) ||
		row.NeedsReview != (row.Value.State == registrationPending) || !storage.ValidSHA256(row.ProofDigest) ||
		!validRegistrationRemainder(row.CreatedSubmillis) || !validRegistrationRemainder(row.ExpiresBeforeMillisecond) ||
		!validRegistrationRemainder(row.UpdatedSubmillis) || value.Created.IsZero() || value.Updated.Before(value.Created) || !value.Expires.After(value.Created) {
		return false
	}
	switch row.Value.State {
	case registrationPending, registrationApproved, registrationRejected, registrationExpired, registrationClaimed:
		return true
	default:
		return false
	}
}

func (row registrationDocument) expirable() bool {
	return row.Value.State == registrationPending || row.Value.State == registrationApproved
}

func (s *Store) readRegistration(ctx context.Context, id registrationID, scope bson.D) (registrationDocument, error) {
	var row registrationDocument
	filter := append(bson.D{{Key: "_id", Value: id}}, scope...)
	err := s.db.Collection(registrationCollection).FindOne(ctx, filter).Decode(&row)
	if err == nil && !row.valid(id) {
		err = errors.New("MongoDB registration metadata has invalid coordinates")
	}
	return row, err
}

// transitionRegistration writes the public status and its event at the fenced project cursor.
func (s *Store) transitionRegistration(ctx context.Context, project *projectState, row *registrationDocument, state string) error {
	prior := row.Value.State
	row.Value.State = state
	if project.LeaseClock.After(row.public().Updated) {
		row.Value.Updated = project.LeaseClock.UTC()
		row.UpdatedSubmillis = 0
	}
	row.NeedsReview = state == registrationPending
	filter := bson.D{{Key: "_id", Value: row.ID}, {Key: "value.project", Value: project.ID.Project}, {Key: "value.state", Value: prior}}
	result, err := s.db.Collection(registrationCollection).ReplaceOne(ctx, filter, *row)
	if err != nil {
		return err
	}
	if result.MatchedCount != 1 {
		return errors.New("MongoDB registration changed during the fenced transition")
	}
	return s.appendLeaseEvent(ctx, project, "", row.ID.Registration, "registration_"+state, state)
}

func registrationUnavailable() error {
	return fault("CONFLICT", "Registration is pending, decided, expired, or already claimed.")
}

func invalidEnrollment() error {
	return fault("UNAUTHORIZED", "Enrollment code is invalid or already used.")
}

func validEnrollmentCode(value string) bool {
	return len(value) >= 32 && len(value) <= 512 && !strings.ContainsAny(value, " \r\n\t")
}

func validRegistrationSubject(tenant, id, name string) bool {
	return identifier.MatchString(tenant) && identifier.MatchString(id) && id != "owner" &&
		strings.TrimSpace(name) != "" && len(name) <= 128 && storage.ValidTaskText(name)
}

func validEnrollmentCredential(value string) bool {
	return len(value) >= 16 && len(value) <= 512 && !strings.ContainsAny(value, " \r\n\t")
}

func validRegistrationRequest(requestID string) bool {
	return requestID == "" || identifier.MatchString(requestID)
}
