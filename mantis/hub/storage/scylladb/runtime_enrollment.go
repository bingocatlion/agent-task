// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"strings"
	"time"

	"mantis.local/mantis/hub/storage"
)

var _ storage.RuntimeEnrollments = (*TenantStore)(nil)

const runtimeEnrollmentFamily = "enrollment"

type runtimeEnrollment struct {
	Project, Scope string
	Approval       bool
	Expires        time.Time
	Used           *time.Time
}

func (in runtimeEnrollment) valid() bool {
	return storage.ValidRuntimeIdentifier(in.Project) && validScope(in.Scope) && !in.Expires.IsZero() &&
		(in.Used == nil || (!in.Used.IsZero() && in.Used.Before(in.Expires)))
}

func enrollmentKey(code string) string {
	return runtimeEnrollmentFamily + "/" + contentRef([]byte(code))
}

func validEnrollmentCode(code string) bool {
	return len(code) >= 32 && len(code) <= 512 && !strings.ContainsAny(code, " \r\n\t")
}

func enrollmentCommitError(request string, err error) error {
	if request != "" && errors.Is(err, ErrCommitUnknown) {
		return runtimeFault("COMMIT_UNKNOWN", "Replay the original request with the same identifier and parameters to reconcile the result.")
	}
	return err
}

func (s *TenantStore) CreateRuntimeEnrollment(ctx context.Context, in storage.RuntimeEnrollmentDraft) (time.Time, error) {
	out, err := s.CreateRuntimeEnrollmentWithReceipt(ctx, storage.RuntimeEnrollmentIssuance{RuntimeEnrollmentDraft: in})
	return out.Expires, err
}

func (s *TenantStore) CreateRuntimeEnrollmentWithReceipt(ctx context.Context, in storage.RuntimeEnrollmentIssuance) (storage.RuntimeIssuedEnrollment, error) {
	var empty storage.RuntimeIssuedEnrollment
	if !validProject(in.ProjectKey) || !validScope(in.Scope) || !validEnrollmentCode(in.Code) {
		return empty, runtimeFault("VALIDATION", "Supply a valid project, invitation code and Agent scope.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeIssuedEnrollment, error) {
		project, err := ownerProject(ctx, tx.snapshot, in.ProjectKey, in.OwnerCredential)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, receipts, storage.CredentialRotationKey(in.OwnerCredential), func(prior storage.RuntimeIssuedEnrollment) (bool, error) {
			invite, found, err := record[runtimeEnrollment](ctx, tx.snapshot, enrollmentKey(prior.Code))
			return found && invite.valid() && invite.Project == in.Project && invite.Scope == in.Scope && invite.Approval == in.Approval &&
				invite.Used == nil && invite.Expires.After(tx.snapshot.observedTime()), err
		}, func() (storage.RuntimeIssuedEnrollment, error) {
			return tx.issueEnrollment(ctx, project, in)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	return out, enrollmentCommitError(in.RequestID, err)
}

func (tx *runtimeMutation) issueEnrollment(ctx context.Context, project runtimeProject, in storage.RuntimeEnrollmentIssuance) (storage.RuntimeIssuedEnrollment, error) {
	key := enrollmentKey(in.Code)
	if _, exists, err := tx.snapshot.Get(ctx, key); err != nil {
		return storage.RuntimeIssuedEnrollment{}, err
	} else if exists {
		return storage.RuntimeIssuedEnrollment{}, runtimeFault("CONFLICT", "The enrollment code already exists.")
	}
	now := tx.snapshot.observedTime()
	invite := runtimeEnrollment{Project: in.Project, Scope: in.Scope, Approval: in.Approval, Expires: now.Add(storage.EnrollmentLifetime)}
	if err := tx.put(key, invite); err != nil {
		return storage.RuntimeIssuedEnrollment{}, err
	}
	if in.RequestID != "" {
		if err := tx.event(&project, storage.RuntimeProjectEvent{Actor: runtimeOwner, Kind: "enrollment_issued", Status: "active", At: now}); err != nil {
			return storage.RuntimeIssuedEnrollment{}, err
		}
		if err := tx.put("project/"+project.ID, project); err != nil {
			return storage.RuntimeIssuedEnrollment{}, err
		}
	}
	return storage.RuntimeIssuedEnrollment{Code: in.Code, Expires: invite.Expires}, nil
}

func (s *TenantStore) EnrollRuntimeAgent(ctx context.Context, in storage.RuntimeEnrollmentUse) (storage.RuntimeActor, time.Time, error) {
	out, err := s.enrollRuntimeAgent(ctx, storage.RuntimeDirectEnrollment{RuntimeEnrollmentUse: in})
	return out.Actor, out.Expires, err
}

func (s *TenantStore) EnrollRuntimeAgentWithReceipt(ctx context.Context, in storage.RuntimeDirectEnrollment) (storage.RuntimeRegistrationCredential, error) {
	if !storage.ValidRuntimeIdentifier(in.RequestID) || !storage.ValidSHA256(in.Proof) {
		return storage.RuntimeRegistrationCredential{}, runtimeFault("VALIDATION", "Supply a valid enrollment request ID and proof.")
	}
	return s.enrollRuntimeAgent(ctx, in)
}

func (s *TenantStore) enrollRuntimeAgent(ctx context.Context, in storage.RuntimeDirectEnrollment) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	if !validEnrollmentCode(in.Code) {
		return empty, storage.DirectEnrollmentUnavailable()
	}
	if !storage.ValidRuntimeIdentifier(in.Tenant) || !storage.ValidRuntimeIdentifier(in.ID) || in.ID == runtimeOwner ||
		strings.TrimSpace(in.Name) == "" || len(in.Name) > 128 || !storage.ValidTaskText(in.Name) || len(in.Credential) < 16 {
		return empty, runtimeFault("VALIDATION", "Supply a valid Agent and credential.")
	}
	plan := func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.RuntimeRegistrationCredential, error) {
		key := enrollmentKey(in.Code)
		invite, err := enrollmentForUse(ctx, tx.snapshot, key, false)
		if err != nil {
			return empty, err
		}
		return in.Record(ctx, invite.Project, invite.Scope, receipts, func(issued storage.RuntimeRegistrationCredential, digest string) (bool, error) {
			if invite.Used == nil {
				return false, nil
			}
			return registrationPrimaryActive(ctx, tx.snapshot, issued.Actor, digest)
		}, func() (storage.RuntimeRegistrationCredential, error) {
			return tx.redeemDirectEnrollment(ctx, key, invite, in)
		})
	}
	out, err := runRuntimeKeyedCommand(ctx, s, in.Tenant, in.RequestID, credentialReceiptKey, plan)
	return out, enrollmentCommitError(in.RequestID, err)
}

func enrollmentForUse(ctx context.Context, view Snapshot, key string, approval bool) (runtimeEnrollment, error) {
	invite, err := readRuntimeEnrollment(ctx, view, key, approval)
	if err == nil && !invite.Expires.After(view.observedTime()) {
		return invite, storage.DirectEnrollmentUnavailable()
	}
	return invite, err
}

func readRuntimeEnrollment(ctx context.Context, view Snapshot, key string, approval bool) (runtimeEnrollment, error) {
	invite, found, err := record[runtimeEnrollment](ctx, view, key)
	if err != nil {
		return invite, err
	}
	if !found || invite.Approval != approval {
		return invite, storage.DirectEnrollmentUnavailable()
	}
	if !invite.valid() {
		return invite, ErrNodeIntegrity
	}
	return invite, nil
}

func (tx *runtimeMutation) redeemDirectEnrollment(ctx context.Context, key string, invite runtimeEnrollment,
	in storage.RuntimeDirectEnrollment) (storage.RuntimeRegistrationCredential, error) {
	var empty storage.RuntimeRegistrationCredential
	if err := tx.consumeEnrollment(key, invite, tx.snapshot.observedTime()); err != nil {
		return empty, err
	}
	project, err := projectRecord(ctx, tx.snapshot, invite.Project)
	if err != nil {
		return empty, err
	}
	draft := storage.RuntimeAgentDraft{ProjectKey: storage.ProjectKey{Tenant: in.Tenant, Project: invite.Project},
		ID: in.ID, Name: in.Name, Scope: invite.Scope, Credential: in.Credential}
	kind := ""
	if in.RequestID != "" {
		kind = "agent_enrolled"
	}
	expires, err := tx.createRuntimeAgent(ctx, project, draft, kind, "active")
	if err != nil {
		return empty, err
	}
	actor := storage.RuntimeActor{ID: in.ID, Name: in.Name, Project: invite.Project, Scope: invite.Scope}
	return storage.RuntimeRegistrationCredential{Actor: actor, Token: in.Credential, Expires: expires}, nil
}

func (tx *runtimeMutation) consumeEnrollment(key string, invite runtimeEnrollment, now time.Time) error {
	if invite.Used != nil || !invite.Expires.After(now) {
		return storage.DirectEnrollmentUnavailable()
	}
	tx.deadline = invite.Expires
	invite.Used = &now
	return tx.put(key, invite)
}

func registrationPrimaryActive(ctx context.Context, view Snapshot, actor storage.RuntimeActor, digest string) (bool, error) {
	agent, found, err := record[runtimeAgent](ctx, view, "agent/"+actor.ID)
	if err != nil || !found || agent.Disabled || agent.Home != actor.Project || agent.Name != actor.Name {
		return false, err
	}
	current, err := findPrimaryCredential(ctx, view, actor.ID, agent)
	var fault *storage.TaskClaimError
	if errors.As(err, &fault) && (fault.Code == "NOT_FOUND" || fault.Code == "CONFLICT") {
		return false, nil
	}
	return err == nil && current.active() && current.key == "credential/"+digest && current.token.Generation == 1 &&
		current.grant.Scope == actor.Scope && !current.grant.Reviewer, err
}
