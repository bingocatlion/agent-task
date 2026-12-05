// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

const (
	// EnrollmentLifetime applies independently to an invitation and its pending registration.
	EnrollmentLifetime = 24 * time.Hour
	// RegistrationPageSize bounds both inbox results and an expiry scan.
	RegistrationPageSize = 64
)

type RuntimeEnrollmentDraft struct {
	ProjectKey
	OwnerCredential string
	Scope           string
	Code            string
	Approval        bool
}

type RuntimeEnrollmentUse struct {
	Tenant     string
	ID         string
	Name       string
	Code       string
	Proof      string
	Credential string
}

type RuntimeRegistrationSubmission struct {
	RuntimeEnrollmentUse
	RequestID string
}

type RuntimeRegistrationClaim struct {
	Tenant     string
	ID         string
	Proof      string
	Credential string
	RequestID  string
}

// RegistrationDecisionCommand identifies a project Owner's one-time decision.
type RegistrationDecisionCommand struct {
	ID, State, RequestID string
}

const RegistrationDecisionKind = "registration-decision"

func (in RegistrationDecisionCommand) ReceiptKey(project string) CommandKey {
	return CommandKey{Project: project, Principal: "@owner", Kind: RegistrationDecisionKind, RequestID: in.RequestID}
}

func (in RegistrationDecisionCommand) ReceiptPayload() []byte {
	return []byte(in.ID + "\x00" + in.State)
}

// RuntimeRegistration uses the public response shape for transport-neutral receipts.
type RuntimeRegistration struct {
	ID      string    `json:"registration_id"`
	Project string    `json:"project"`
	Name    string    `json:"name"`
	Scope   string    `json:"scope"`
	State   string    `json:"state"`
	Created time.Time `json:"created_at"`
	Expires time.Time `json:"expires_at"`
	Updated time.Time `json:"updated_at"`
}

// RuntimeEnrollments owns one-time invitation issuance and direct redemption.
type RuntimeEnrollments interface {
	CreateRuntimeEnrollment(context.Context, RuntimeEnrollmentDraft) (time.Time, error)
	CreateRuntimeEnrollmentWithReceipt(context.Context, RuntimeEnrollmentIssuance) (RuntimeIssuedEnrollment, error)
	EnrollRuntimeAgent(context.Context, RuntimeEnrollmentUse) (RuntimeActor, time.Time, error)
	EnrollRuntimeAgentWithReceipt(context.Context, RuntimeDirectEnrollment) (RuntimeRegistrationCredential, error)
}

// RuntimeRegistrations adds approval and credential claim to invitation redemption.
type RuntimeRegistrations interface {
	RuntimeEnrollments
	BeginRuntimeRegistration(context.Context, RuntimeRegistrationSubmission) (RegistrationReference, error)
	ListRuntimeRegistrations(context.Context, ProjectKey, string) ([]RuntimeRegistration, error)
	DecideRuntimeRegistration(context.Context, ProjectKey, string, RegistrationDecisionCommand) (RuntimeRegistration, error)
	ClaimRuntimeRegistration(context.Context, RuntimeRegistrationClaim) (RuntimeRegistrationCredential, error)
	ExpireRuntimeRegistrations(context.Context, string) (int64, error)
}
