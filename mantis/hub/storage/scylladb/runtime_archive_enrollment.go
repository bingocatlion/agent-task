// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"maps"
	"slices"
	"strings"

	"mantis.local/mantis/hub/storage"
)

func projectArchiveEnrollments(ctx context.Context, records, authority map[string][]byte, projects map[string]*archiveProject) (storage.RuntimeArchiveRegistrations, error) {
	var out storage.RuntimeArchiveRegistrations
	for _, key := range slices.Sorted(maps.Keys(records)) {
		if err := ctx.Err(); err != nil {
			return out, err
		}
		family, coordinate, _ := strings.Cut(key, "/")
		if family == runtimeEnrollmentFamily {
			invite, err := decodeArchiveValue[runtimeEnrollment](records[key])
			if err != nil || !validNodeRef(coordinate) || !invite.valid() || projects[invite.Project] == nil {
				return out, ErrNodeIntegrity
			}
			out.Invitations = append(out.Invitations, storage.RuntimeArchiveEnrollment{Project: invite.Project, CodeDigest: coordinate,
				Scope: invite.Scope, Approval: invite.Approval, Expires: invite.Expires, Used: invite.Used})
			continue
		}
		if family != storage.DirectEnrollmentKind {
			return out, ErrNodeIntegrity
		}
		prior, err := archiveDirectEnrollment(coordinate, records[key], records, authority)
		if err != nil {
			return out, err
		}
		out.Receipts = append(out.Receipts, prior)
	}
	return out, nil
}

func archiveDirectEnrollment(coordinate string, body []byte, records, authority map[string][]byte) (storage.RuntimeArchiveReceipt, error) {
	var empty storage.RuntimeArchiveReceipt
	parts := strings.Split(coordinate, "/")
	if len(parts) != 3 || !storage.ValidRuntimeIdentifier(parts[0]) || !storage.ValidRuntimeIdentifier(parts[2]) {
		return empty, ErrNodeIntegrity
	}
	project, principal, request := parts[0], parts[1], parts[2]
	digest, invitationPrincipal := strings.CutPrefix(principal, "@invitation:")
	invite, err := decodeArchiveValue[runtimeEnrollment](records[runtimeEnrollmentFamily+"/"+digest])
	if err != nil || !invitationPrincipal || !validNodeRef(digest) || !invite.valid() || invite.Approval || invite.Used == nil || invite.Project != project {
		return empty, ErrNodeIntegrity
	}
	prior, err := decodeArchiveValue[storage.Receipt](body)
	if err != nil || !validNodeRef(prior.Fingerprint) || !validNodeRef(prior.CredentialFingerprint) || len(prior.Body) < 32 {
		return empty, ErrNodeIntegrity
	}
	token, err := decodeArchiveValue[runtimeCredential](authority["credential/"+prior.CredentialFingerprint])
	if err != nil || token.Agent == runtimeOwner || token.Generation != 1 || token.Project != project {
		return empty, ErrNodeIntegrity
	}
	agent, err := decodeArchiveValue[runtimeAgent](authority["agent/"+token.Agent])
	if err != nil || agent.Home != project || contentRef([]byte(agent.Name)) != prior.Fingerprint {
		return empty, ErrNodeIntegrity
	}
	return storage.RuntimeArchiveReceipt{CommandKey: storage.CommandKey{Project: project, Principal: principal, Kind: storage.DirectEnrollmentKind,
		RequestID: request}, Receipt: prior}, nil
}
