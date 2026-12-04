// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"errors"

	"mantis.local/mantis/hub/storage"
)

// runtimeStageCredentialProvenance binds each source credential to its task revision.
func runtimeStageCredentialProvenance(image storage.RuntimeArchive) (storage.CutoverTable, error) {
	credentials := make(map[string]storage.RuntimeArchiveCredential, len(image.Authority.Credentials))
	for _, record := range image.Authority.Credentials {
		credentials[record.Digest] = record
	}
	var ownerID string
	for _, agent := range image.Authority.Agents {
		if agent.Owner {
			ownerID = agent.ID
			break
		}
	}
	matchesCredential := func(token storage.RuntimeArchiveCredential, author, project string) bool {
		return token.AgentID == author && (token.Project == project || (author == ownerID && token.Project == ""))
	}
	submissions := make(map[scyllaStagePosition]storage.RuntimeArchiveSubmission, len(image.History.Submissions))
	rows := make([][]any, 0, len(image.History.Submissions)+len(image.Preferences))
	for _, item := range image.History.Submissions {
		submissions[scyllaStagePosition{item.Project, item.TaskID}] = item
		if item.CredentialDigest == "" {
			continue
		}
		token, ok := credentials[item.CredentialDigest]
		if !ok || !matchesCredential(token, item.Author, item.Project) || item.Revision < 1 {
			return storage.CutoverTable{}, errors.New("submission credential does not match its source revision")
		}
		rows = append(rows, []any{image.Tenant, item.Project, item.TaskID, item.Revision, "submission", token.ID, nil})
	}
	for _, item := range image.Preferences {
		if item.CredentialDigest == "" {
			continue
		}
		token, ok := credentials[item.CredentialDigest]
		source, submitted := submissions[scyllaStagePosition{item.Project, item.TaskID}]
		if !ok || !submitted || !matchesCredential(token, item.AgentID, item.Project) ||
			source.Author != item.AgentID || source.Revision < 1 || item.Until.IsZero() {
			return storage.CutoverTable{}, errors.New("rework credential does not match its source revision")
		}
		rows = append(rows, []any{image.Tenant, item.Project, item.TaskID, source.Revision, "rework", token.ID, item.Until})
	}
	return scyllaStageTable("scylla_task_credential_provenance", "project_id task_id submission_revision kind token_id valid_until", rows), nil
}
