// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func replayReturnedPostgresReview(ctx context.Context, tx *sql.Tx, actor Actor, in ReviewInput) (TaskDetail, bool, error) {
	key := storage.CommandKey{Project: in.Project, Principal: actor.ID, Kind: "review-task", RequestID: in.RequestID}
	tenant, receipt, found, err := sqlite.FindReturnedCommandReceipt(ctx, tx, key)
	if err != nil || !found {
		return TaskDetail{}, false, err
	}
	command := storage.TaskReview{
		TaskAccess: storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: in.Project}, TaskID: in.TaskID},
		Verdict:    in.Verdict, Note: in.Note, Revision: int64(*in.ExpectedRevision), RequestID: in.RequestID,
	}
	fingerprint, err := command.ReceiptFingerprint()
	if err != nil {
		return TaskDetail{}, true, err
	}
	if fingerprint != receipt.Fingerprint {
		return TaskDetail{}, true, fault("CONFLICT", "Request ID was used for a different review.")
	}
	var saved storage.TaskReviewResult
	if err := json.Unmarshal(receipt.Body, &saved); err != nil {
		return TaskDetail{}, true, err
	}
	if saved.Task != nil {
		return runtimeTaskDetail(*saved.Task), true, nil
	}
	// Older native receipts captured the decision without the response body.
	out := TaskDetail{Task: Task{ID: saved.TaskID, Project: in.Project}}
	if canReadCredentialTask(ctx, actor, in.Project, saved.TaskID) {
		out, err = taskInTx(ctx, tx, in.Project, saved.TaskID)
	}
	out.Status, out.Version, out.SubmissionRevision = saved.Status, saved.Version, int(saved.Revision)
	return out, true, err
}
