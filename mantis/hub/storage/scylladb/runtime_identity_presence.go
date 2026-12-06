// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"

	"mantis.local/mantis/hub/storage"
)

func identityPresenceReceiptKey(key storage.CommandKey) string {
	return key.Kind + "/" + key.Project + "/" + key.Principal + "/" + key.RequestID
}

func (s *TenantStore) ReportRuntimeIdentityPresence(ctx context.Context, project storage.ProjectKey, bearer string,
	in storage.IdentityPresenceCommand,
) (storage.IdentityPresenceReceipt, error) {
	if err := in.Validate(); err != nil {
		return storage.IdentityPresenceReceipt{}, err
	}
	return runRuntimeKeyedCommand(ctx, s, project.Tenant, in.RequestID, identityPresenceReceiptKey,
		func(tx *runtimeMutation, receipts runtimeKeyedReceipts[storage.CommandKey]) (storage.IdentityPresenceReceipt, error) {
			observation, err := readIdentityObservation(ctx, tx.snapshot, credentialKey(bearer))
			if err != nil {
				return storage.IdentityPresenceReceipt{}, err
			}
			actor := observation.actor
			if actor.Owner || actor.Project != project.Project || actor.CredentialPolicy != "" {
				return storage.IdentityPresenceReceipt{}, runtimeFault("FORBIDDEN", "Updating presence requires a project-wide Agent credential.")
			}
			key := in.Key(actor.Project, actor.ID)
			return in.Record(ctx, key, receipts, observation.at, func() error {
				if !observation.token.Expires.After(observation.at.Add(leaseClockMargin)) {
					return runtimeFault("UNAUTHORIZED", "The Agent credential is expiring.")
				}
				tx.deadline = observation.token.Expires.Add(-leaseClockMargin)
				tx.fenceLeaseTime(observation.at, observation.token.Expires)
				return tx.writeRuntimeIdentityMetadata(ctx, actor.ID, in.RuntimePresence)
			})
		})
}
