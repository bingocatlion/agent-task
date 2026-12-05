// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func projectArchiveApplications(ctx context.Context, records, authority map[string][]byte, projects map[string]*archiveProject,
	keys []string) ([]storage.RuntimeArchiveRegistration, error) {
	indexes := make(map[string]runtimeRegistrationIndex)
	var applications []storage.RuntimeArchiveRegistration
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id, ok := strings.CutPrefix(key, registrationFamily+"/")
		if !ok {
			continue
		}
		row, err := decodeArchiveValue[runtimeRegistration](records[key])
		if err != nil || !row.valid(id) || projects[row.Project] == nil {
			return nil, ErrNodeIntegrity
		}
		if row.State == registrationClaimed {
			agent, err := decodeArchiveValue[runtimeAgent](authority["agent/"+id])
			if err != nil || agent.Home != row.Project || agent.Name != row.Name {
				return nil, ErrNodeIntegrity
			}
		}
		index := indexes[row.Project]
		entry := registrationIndexEntry{ID: row.ID, State: row.State, Created: row.Created, Expires: row.Expires}
		if expirableRegistration(row.State) {
			index.Active = append(index.Active, entry)
		} else {
			index.Recent = append(index.Recent, entry)
		}
		indexes[row.Project] = index
		applications = append(applications, storage.RuntimeArchiveRegistration{RuntimeRegistration: row.RuntimeRegistration, ProofDigest: row.ProofDigest})
	}
	for _, key := range keys {
		project, ok := strings.CutPrefix(key, registrationIndexFamily+"/")
		if !ok {
			continue
		}
		expected, found := indexes[project]
		index, err := decodeArchiveValue[runtimeRegistrationIndex](records[key])
		if err != nil || !found {
			return nil, ErrNodeIntegrity
		}
		slices.SortFunc(expected.Active, newerRegistration)
		slices.SortFunc(expected.Recent, newerRegistration)
		expected.Recent = expected.Recent[:min(len(expected.Recent), storage.RegistrationPageSize)]
		if !slices.Equal(index.Active, expected.Active) || !slices.Equal(index.Recent, expected.Recent) {
			return nil, ErrNodeIntegrity
		}
		delete(indexes, project)
	}
	if len(indexes) != 0 {
		return nil, ErrNodeIntegrity
	}
	return applications, nil
}

func archiveRegistrationReceipt(family, coordinate string, body []byte, records, authority map[string][]byte) (storage.RuntimeArchiveReceipt, error) {
	var empty storage.RuntimeArchiveReceipt
	parts := strings.Split(coordinate, "/")
	prior, err := decodeArchiveValue[storage.Receipt](body)
	if err != nil {
		return empty, ErrNodeIntegrity
	}
	if family == storage.RegistrationDecisionKind {
		return archiveRegistrationDecision(parts, prior, records)
	}
	if len(parts) != 3 || !storage.ValidRuntimeIdentifier(parts[2]) || !validNodeRef(prior.CredentialFingerprint) {
		return empty, ErrNodeIntegrity
	}
	key := storage.CommandKey{Project: parts[0], Principal: parts[1], RequestID: parts[2], Kind: family}
	switch family {
	case storage.RegistrationSubmissionKind:
		if !validNodeRef(prior.Fingerprint) || !validArchivedSubmission(key, prior, records) {
			return empty, ErrNodeIntegrity
		}
	case storage.RegistrationClaimKind:
		if !validArchivedClaim(key, prior, records, authority) {
			return empty, ErrNodeIntegrity
		}
	default:
		return empty, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveReceipt{CommandKey: key, Receipt: prior}, nil
}

func validArchivedSubmission(key storage.CommandKey, prior storage.Receipt, records map[string][]byte) bool {
	digest, ok := strings.CutPrefix(key.Principal, "@invitation:")
	if !ok || !validNodeRef(digest) {
		return false
	}
	invite, err := decodeArchiveValue[runtimeEnrollment](records[runtimeEnrollmentFamily+"/"+digest])
	if err != nil || !invite.Approval || invite.Used == nil || invite.Project != key.Project {
		return false
	}
	ref, err := storage.RecoverRegistrationSubmission(prior, prior.CredentialFingerprint, prior.Fingerprint)
	if err != nil {
		return false
	}
	row, err := decodeArchiveValue[runtimeRegistration](records[runtimeRegistrationKey(ref.ID)])
	return err == nil && row.Project == invite.Project && row.Scope == invite.Scope && row.Created.Equal(*invite.Used) &&
		row.ProofDigest == prior.CredentialFingerprint && contentRef([]byte(row.Name)) == prior.Fingerprint
}

func validArchivedClaim(key storage.CommandKey, prior storage.Receipt, records, authority map[string][]byte) bool {
	if prior.Fingerprint != storage.RegistrationClaimReceiptFingerprint || len(prior.Body) < 32 {
		return false
	}
	row, err := decodeArchiveValue[runtimeRegistration](records[runtimeRegistrationKey(key.Principal)])
	if err != nil || row.State != registrationClaimed || row.Project != key.Project {
		return false
	}
	token, err := decodeArchiveValue[runtimeCredential](authority["credential/"+prior.CredentialFingerprint])
	return err == nil && token.Agent == row.ID && token.Project == row.Project && token.Generation == 1
}

func archiveRegistrationDecision(parts []string, prior storage.Receipt, records map[string][]byte) (storage.RuntimeArchiveReceipt, error) {
	var empty storage.RuntimeArchiveReceipt
	var decided storage.RuntimeRegistration
	if len(parts) != 2 || !storage.ValidRuntimeIdentifier(parts[1]) || prior.CredentialFingerprint != "" || json.Unmarshal(prior.Body, &decided) != nil {
		return empty, ErrNodeIntegrity
	}
	current, err := decodeArchiveValue[runtimeRegistration](records[runtimeRegistrationKey(decided.ID)])
	if err != nil || decided.Project != parts[0] || decided.Project != current.Project || decided.Name != current.Name || decided.Scope != current.Scope ||
		!decided.Created.Equal(current.Created) || !decided.Expires.Equal(current.Expires) ||
		decided.Updated.Before(decided.Created) || decided.Updated.After(current.Updated) {
		return empty, ErrNodeIntegrity
	}
	command := storage.RegistrationDecisionCommand{ID: decided.ID, RequestID: parts[1]}
	if !validArchivedDecision(command, prior.Fingerprint, decided, current.State) {
		return empty, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveReceipt{CommandKey: command.ReceiptKey(decided.Project), Receipt: prior}, nil
}

func validArchivedDecision(command storage.RegistrationDecisionCommand, fingerprint string, decided storage.RuntimeRegistration, current string) bool {
	matches := func(state string) bool {
		command.State = state
		return contentRef(command.ReceiptPayload()) == fingerprint
	}
	switch decided.State {
	case registrationApproved:
		return (current == registrationApproved || current == registrationClaimed || current == registrationExpired) && matches(registrationApproved)
	case registrationRejected:
		return current == registrationRejected && matches(registrationRejected)
	case registrationExpired:
		return current == registrationExpired && !decided.Updated.Before(decided.Expires) &&
			(matches(registrationApproved) || matches(registrationRejected))
	default:
		return false
	}
}
