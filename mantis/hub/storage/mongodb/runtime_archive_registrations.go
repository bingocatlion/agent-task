// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func (rows *mongoArchiveRows) projectRegistrations(ctx context.Context) (storage.RuntimeArchiveRegistrations, error) {
	var out storage.RuntimeArchiveRegistrations
	for id, invite := range rows.enrollments {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		_, project := rows.projects[projectID{Tenant: rows.tenant, Project: invite.Project}]
		expires, used := invite.originalExpiry(), invite.originalUse()
		if !project || !storage.ValidSHA256(id.Digest) || !validAgentScope(invite.Scope) || !invite.validTiming() ||
			used != nil && (used.IsZero() || used.After(expires)) {
			return out, errors.New("MongoDB archive invitation has invalid project, digest or lifecycle")
		}
		out.Invitations = append(out.Invitations, storage.RuntimeArchiveEnrollment{Project: invite.Project, CodeDigest: id.Digest,
			Scope: invite.Scope, Approval: invite.Approval, Expires: expires, Used: used})
	}
	for id, record := range rows.registrations {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		_, project := rows.projects[projectID{Tenant: rows.tenant, Project: record.Value.Project}]
		if !project || !record.valid(id) || !validRegistrationSubject(id.Tenant, id.Registration, record.Value.Name) {
			return out, errors.New("MongoDB archive registration has invalid project, identity or lifecycle")
		}
		out.Applications = append(out.Applications, storage.RuntimeArchiveRegistration{RuntimeRegistration: record.public(), ProofDigest: record.ProofDigest})
	}
	for _, id := range slices.SortedFunc(maps.Keys(rows.registrationReceipts), compareArchiveReceiptIDs) {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		prior := rows.registrationReceipts[id]
		receipt := storage.Receipt{Fingerprint: prior.Fingerprint, CredentialFingerprint: prior.CredentialFingerprint, Body: prior.Body}
		if prior.Count != 1 || len(receipt.Body) == 0 || !identifier.MatchString(id.Request) ||
			!rows.validRegistrationReceipt(id, receipt) {
			return out, errors.New("MongoDB archive registration receipt has invalid source binding")
		}
		key := storage.CommandKey{Project: id.Scope.Project, Principal: id.Principal, Kind: id.Kind, RequestID: id.Request}
		out.Receipts = append(out.Receipts, storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: receipt})
	}
	slices.SortFunc(out.Invitations, func(a, b storage.RuntimeArchiveEnrollment) int { return strings.Compare(a.CodeDigest, b.CodeDigest) })
	slices.SortFunc(out.Applications, func(a, b storage.RuntimeArchiveRegistration) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

func (rows *mongoArchiveRows) validRegistrationReceipt(id receiptID, receipt storage.Receipt) bool {
	if id.Kind == storage.RegistrationDecisionKind {
		return rows.validRegistrationDecisionReceipt(id, receipt)
	}
	if !storage.ValidSHA256(receipt.CredentialFingerprint) {
		return false
	}
	if id.Kind == storage.DirectEnrollmentKind {
		return rows.validDirectEnrollmentReceipt(id, receipt)
	}
	if id.Kind == storage.RegistrationSubmissionKind {
		digest, ok := strings.CutPrefix(id.Principal, "@invitation:")
		invite, found := rows.enrollments[enrollmentID{Tenant: rows.tenant, Digest: digest}]
		if !ok || !found || !invite.Approval || invite.Used == nil || invite.Project != id.Scope.Project {
			return false
		}
		ref, err := storage.RecoverRegistrationSubmission(receipt, receipt.CredentialFingerprint, receipt.Fingerprint)
		record, found := rows.registrations[registrationID{Tenant: rows.tenant, Registration: ref.ID}]
		return err == nil && found && record.Value.Project == invite.Project && record.Value.Scope == invite.Scope &&
			record.public().Created.Equal(*invite.originalUse()) && record.ProofDigest == receipt.CredentialFingerprint &&
			digestCredential(record.Value.Name) == receipt.Fingerprint
	}
	record, found := rows.registrations[registrationID{Tenant: rows.tenant, Registration: id.Principal}]
	credential, known := rows.credentials[credentialID{Tenant: rows.tenant, Digest: receipt.CredentialFingerprint}]
	token := credential.Token
	return id.Kind == storage.RegistrationClaimKind && found && record.Value.State == registrationClaimed && record.Value.Project == id.Scope.Project &&
		receipt.Fingerprint == storage.RegistrationClaimReceiptFingerprint && known && !credential.OwnerKey && !token.Independent &&
		token.Authority.Actor == id.Principal && token.Authority.Project == id.Scope.Project
}

func (rows *mongoArchiveRows) validDirectEnrollmentReceipt(id receiptID, receipt storage.Receipt) bool {
	digest, ok := strings.CutPrefix(id.Principal, "@invitation:")
	invite, found := rows.enrollments[enrollmentID{Tenant: rows.tenant, Digest: digest}]
	if !ok || !found || invite.Approval || invite.Used == nil || invite.Project != id.Scope.Project {
		return false
	}
	credential, known := rows.credentials[credentialID{Tenant: rows.tenant, Digest: receipt.CredentialFingerprint}]
	token := credential.Token
	agent, hasAgent := rows.agents[agentID{Tenant: rows.tenant, Actor: token.Authority.Actor}]
	return known && !credential.OwnerKey && !token.Independent && token.Generation == 1 &&
		token.Authority.Project == invite.Project && hasAgent && !agent.Owner && agent.Identity.Home == invite.Project &&
		digestCredential(agent.Identity.Name) == receipt.Fingerprint
}

func (rows *mongoArchiveRows) validRegistrationDecisionReceipt(id receiptID, receipt storage.Receipt) bool {
	var decided storage.RuntimeRegistration
	if receipt.CredentialFingerprint != "" || json.Unmarshal(receipt.Body, &decided) != nil {
		return false
	}
	current, found := rows.registrations[registrationID{Tenant: rows.tenant, Registration: decided.ID}]
	value := current.public()
	if !found || decided.Project != id.Scope.Project || decided.Project != value.Project || decided.Name != value.Name || decided.Scope != value.Scope ||
		!decided.Created.Equal(value.Created) || !decided.Expires.Equal(value.Expires) || decided.Updated.Before(decided.Created) || decided.Updated.After(value.Updated) {
		return false
	}
	command := storage.RegistrationDecisionCommand{ID: decided.ID, RequestID: id.Request}
	if id.Principal != command.ReceiptKey(decided.Project).Principal {
		return false
	}
	matchesDecision := func(state string) bool {
		command.State = state
		return digestCredential(string(command.ReceiptPayload())) == receipt.Fingerprint
	}
	switch decided.State {
	case registrationApproved:
		return (value.State == registrationApproved || value.State == registrationClaimed || value.State == registrationExpired) && matchesDecision(registrationApproved)
	case registrationRejected:
		return value.State == registrationRejected && matchesDecision(registrationRejected)
	case registrationExpired:
		return value.State == registrationExpired && !decided.Updated.Before(decided.Expires) &&
			(matchesDecision(registrationApproved) || matchesDecision(registrationRejected))
	default:
		return false
	}
}
