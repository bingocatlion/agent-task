// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

func replayReturnedPostgresCreation(ctx context.Context, tx *sql.Tx, principal string, in CreateTasksInput, payload []byte) (CreateTasksResult, bool, error) {
	key := storage.CommandKey{Project: in.Project, Principal: principal, Kind: "create-task", RequestID: in.RequestID}
	tenant, receipt, found, err := sqlite.FindReturnedCommandReceipt(ctx, tx, key)
	if err != nil || !found {
		return CreateTasksResult{}, false, err
	}
	if requestsTaskHierarchy(in) {
		return CreateTasksResult{}, true, fault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	batch := runtimeTaskBatch(storage.TaskAccess{ProjectKey: storage.ProjectKey{Tenant: tenant, Project: in.Project}}, in, payload)
	fingerprint, single, err := batch.CreationReceiptFingerprint()
	if err != nil {
		return CreateTasksResult{}, true, err
	}
	if fingerprint != receipt.Fingerprint {
		return CreateTasksResult{}, true, fault("CONFLICT", "Request ID was already used with different command parameters.")
	}
	rows, err := storage.DecodeNativeTaskCreationReceipt(receipt.Body, single)
	if err != nil || len(rows) != len(in.Tasks) {
		return CreateTasksResult{}, true, errors.New("a returned PostgreSQL creation receipt does not match its batch")
	}
	out := CreateTasksResult{Tasks: make([]CreatedTask, len(rows))}
	for i, row := range rows {
		out.Tasks[i] = CreatedTask{Ref: in.Tasks[i].Ref, Task: runtimeTask(row)}
	}
	return out, true, nil
}
