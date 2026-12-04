// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func replayReturnedPostgresClaim(ctx context.Context, tx *sql.Tx, actor Actor, key storage.CommandKey, input any) (bool, error) {
	tenant, receipt, found, err := sqlite.FindReturnedClaimReceipt(ctx, tx, key)
	if err != nil || !found {
		return found, err
	}
	command := storage.TaskClaimCommand{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: key.Project}, RequestID: key.RequestID}
	switch in := input.(type) {
	case ClaimTaskInput:
		command.TaskID = in.TaskID
	case ClaimInput:
		command.Change, command.Labels = in.Change, in.Labels
	}
	if (command.Change != "" && !validID(command.Change)) || !validTaskLabels(command.Labels) {
		return true, fault("VALIDATION", "Invalid task change or label filter.")
	}
	command.Labels = normalizeTaskLabels(command.Labels)
	payload, err := json.Marshal(command)
	if err != nil {
		return true, err
	}
	if receipt.Fingerprint != hash(string(payload)) {
		return true, fault("CONFLICT", "Request ID was used for a different claim.")
	}
	if receipt.CredentialFingerprint != actor.credentialHash {
		return true, fault("LEASE_LOST", "The credential used for this claim is no longer active.")
	}
	empty, err := storage.ArchivedClaimIsEmpty(receipt.Body, actor.claimReceiptKey, tenant, key)
	if err != nil || empty {
		return true, err
	}
	return true, fault("LEASE_LOST", "The original lease ended before the storage cutover.")
}
