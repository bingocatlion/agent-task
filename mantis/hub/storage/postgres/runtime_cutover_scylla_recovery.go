// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/json"
	"errors"

	"mantis.local/mantis/hub/storage"
)

type scyllaRecoveryScope struct{ project, agent string }

// scyllaStageRecoveries retains the source grant, absolute deadline and redacted result.
func scyllaStageRecoveries(image storage.RuntimeArchive) (storage.CutoverTable, error) {
	grants := make(map[scyllaRecoveryScope]storage.RuntimeArchiveGrant)
	for _, grant := range image.Authority.Grants {
		grants[scyllaRecoveryScope{grant.Project, grant.AgentID}] = grant
	}
	disabled := make(map[string]bool)
	for _, agent := range image.Authority.Agents {
		disabled[agent.ID] = agent.Disabled || agent.Owner
	}
	rows := make([][]any, 0, len(image.Execution.RecoveryTickets))
	for _, ticket := range image.Execution.RecoveryTickets {
		grant, found := grants[scyllaRecoveryScope{ticket.Project, ticket.AgentID}]
		if !found || ticket.GrantEpoch < 1 || ticket.GrantEpoch > grant.CredentialEpoch || !scyllaCutoverDigest.MatchString(ticket.Digest) {
			return storage.CutoverTable{}, errors.New("ScyllaDB recovery ticket lacks verified grant coordinates")
		}
		var response []byte
		if ticket.Result != nil {
			if ticket.Result.Token != "" {
				return storage.CutoverTable{}, errors.New("ScyllaDB recovery result contains a claim credential")
			}
			var err error
			response, err = json.Marshal(ticket.Result)
			if err != nil {
				return storage.CutoverTable{}, err
			}
		}
		revoked := disabled[ticket.AgentID] || !grant.Enabled || ticket.GrantEpoch != grant.CredentialEpoch
		rows = append(rows, []any{image.Tenant, ticket.Project, ticket.TaskID, ticket.Generation, ticket.Digest, ticket.Expires,
			ticket.Result != nil, ticket.AgentID, ticket.GrantEpoch, response, revoked})
	}
	table := scyllaStageTable("scylla_recovery_tickets",
		"project_id task_id lease_generation recovery_digest expires_at consumed source_agent_id source_grant_epoch source_result source_revoked", rows)
	table.Relation = "task_lease_recoveries"
	return table, nil
}
