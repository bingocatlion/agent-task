// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"time"

	"mantis.local/mantis/hub/storage"
)

// Authorization locks the credential and grant before checking the clock.
// Only an unscoped credential with access to this project can query the task
// in this statement. Scoped credentials use the existing exact policy path.
const readRuntimeClaimTaskSQL = projectSnapshotCredentialSQL + `$5` + projectSnapshotReaderSQL + `
SELECT ` + projectSnapshotActorColumns + `, CASE
	WHEN active AND permission_policy='' AND (is_owner OR (scope IS NOT NULL AND project_id=$2))
		AND (channel='both' OR (channel IN ('rest','mcp') AND channel=$6))
	THEN (SELECT to_jsonb(detail) FROM (` + readRuntimeTaskDetailSQL + `) AS detail(
		id,project,"Change","Key",title,status,source,description,holder,syncstatus,priority,
		attempt,version,generation,revision,humanonly,leaseuntil,labels,
		checkpoint_author,checkpoint_payload,checkpoint_saved_at,dependencies,notes))
	END FROM authorized`

// ReadRuntimeClaimTask reads the response view after the lease transaction has
// committed. One SQL statement keeps the authorization and projection in a
// common MVCC snapshot, without extending the project writer lock.
func (s *Schema) ReadRuntimeClaimTask(ctx context.Context, in storage.TaskAccess) (storage.RuntimeTask, error) {
	ctx = storage.WithTaskCredentialOperation(ctx, in.Project, in.TaskID, storage.CredentialTaskRead)
	var body []byte
	row := s.pool.QueryRow(ctx, readRuntimeClaimTaskSQL, in.Tenant, in.Project, in.TaskID, 100,
		credentialDigest(in.Credential), storage.CredentialRequestChannel(ctx))
	actor, _, err := scanProjectSnapshotActor(ctx, in.ProjectKey, row, &body)
	if err != nil {
		return storage.RuntimeTask{}, err
	}
	if actor.CredentialPolicy != "" {
		return s.ReadRuntimeTask(ctx, in)
	}
	if len(body) == 0 {
		return storage.RuntimeTask{}, claimFault("NOT_FOUND", "Task not found.")
	}
	var result struct {
		storage.RuntimeTask
		Author  *string         `json:"checkpoint_author"`
		Payload json.RawMessage `json:"checkpoint_payload"`
		SavedAt *time.Time      `json:"checkpoint_saved_at"`
	}
	if err := json.Unmarshal(body, &result); err != nil {
		return storage.RuntimeTask{}, err
	}
	if result.LeaseUntil != nil {
		// Match the default pgx binary timestamp projection.
		until := result.LeaseUntil.In(time.Local)
		result.LeaseUntil = &until
	}
	return hydrateRuntimeTaskDetail(result.RuntimeTask, result.Author, result.Payload, result.SavedAt)
}
