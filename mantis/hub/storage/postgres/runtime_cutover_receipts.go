// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

// Receipt origins order the lookup when a previously migrated record exists.
const (
	taskReceiptNative = iota
	taskReceiptSQLite
	taskReceiptScylla
	taskReceiptMongo
)

const (
	mongoCreateCommand     = "mongo-create-task"
	mongoCheckpointCommand = "mongo-save-checkpoint"
)

type taskCommandReceipt struct {
	fingerprint string
	body        []byte
	origin      int
}

// findTaskCommand checks the native and imported receipt in the same round
// trip, after current command authorization and the project lock.
func (r commandReceipts) findTaskCommand(ctx context.Context, key storage.CommandKey, importedKind, scyllaKind, mongoKind string,
	owner bool) (taskCommandReceipt, bool, error) {
	principal := key.Principal
	if owner {
		principal = "owner"
	}
	var prior taskCommandReceipt
	err := r.tx.QueryRow(ctx, `SELECT fingerprint,body,0 AS origin FROM mantis.command_receipts
		WHERE tenant_id=$1 AND project_id=$2 AND principal_id=$3 AND kind=$4 AND request_id=$5
		UNION ALL
		SELECT fingerprint,convert_to(body::text,'UTF8'),1 FROM mantis.cutover_task_receipts
		WHERE tenant_id=$1 AND project_id=$2 AND principal_id=$6 AND kind=$7 AND request_id=$5
		UNION ALL
		SELECT fingerprint,body,2 FROM mantis.command_receipts
		WHERE $8<>'' AND tenant_id=$1 AND project_id=$2 AND principal_id=$3 AND kind=$8 AND request_id=$5
		UNION ALL
		SELECT fingerprint,body,3 FROM mantis.command_receipts
		WHERE $9<>'' AND tenant_id=$1 AND project_id=$2 AND principal_id=$3 AND kind=$9 AND request_id=$5
		ORDER BY origin LIMIT 1`, r.tenant, key.Project, key.Principal, key.Kind, key.RequestID, principal, importedKind, scyllaKind, mongoKind).
		Scan(&prior.fingerprint, &prior.body, &prior.origin)
	if errors.Is(err, pgx.ErrNoRows) {
		return prior, false, nil
	}
	return prior, err == nil, err
}

type cutoverTaskBatchReceipt struct {
	Tasks []struct {
		Ref  string          `json:"ref"`
		Task json.RawMessage `json:"task"`
	} `json:"tasks"`
}

func decodeCutoverTaskBatch(in storage.RuntimeTaskBatch, body []byte) ([]storage.RuntimeTask, error) {
	var archived cutoverTaskBatchReceipt
	if err := json.Unmarshal(body, &archived); err != nil {
		return nil, err
	}
	if len(archived.Tasks) != len(in.Drafts) {
		return nil, errors.New("imported task receipt count does not match the original batch")
	}
	out := make([]storage.RuntimeTask, len(archived.Tasks))
	for i, item := range archived.Tasks {
		if item.Ref != in.Drafts[i].Ref || len(item.Task) == 0 {
			return nil, errors.New("imported task receipt references do not match the original batch")
		}
		out[i].ImportedResponse = item.Task
	}
	return out, nil
}
