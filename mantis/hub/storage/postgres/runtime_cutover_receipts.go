// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"time"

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

const findTaskCommandSQL = `SELECT fingerprint,body,0 AS origin FROM mantis.command_receipts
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
		ORDER BY origin LIMIT 1`

// taskCommandReceiptArgs resolves the principal used by portable SQLite receipts.
func (r commandReceipts) taskCommandReceiptArgs(key storage.CommandKey, importedKind, scyllaKind, mongoKind string, owner bool) []any {
	principal := key.Principal
	if owner {
		principal = "owner"
	}
	return []any{r.tenant, key.Project, key.Principal, key.Kind, key.RequestID, principal, importedKind, scyllaKind, mongoKind}
}

func scanTaskCommandReceipt(row pgx.Row) (taskCommandReceipt, bool, error) {
	var prior taskCommandReceipt
	err := row.Scan(&prior.fingerprint, &prior.body, &prior.origin)
	if errors.Is(err, pgx.ErrNoRows) {
		return prior, false, nil
	}
	return prior, err == nil, err
}

// findTaskCommand checks native and imported receipts in one round trip.
func (r commandReceipts) findTaskCommand(ctx context.Context, key storage.CommandKey, importedKind, scyllaKind, mongoKind string,
	owner bool) (taskCommandReceipt, bool, error) {
	args := r.taskCommandReceiptArgs(key, importedKind, scyllaKind, mongoKind, owner)
	return scanTaskCommandReceipt(r.tx.QueryRow(ctx, findTaskCommandSQL, args...))
}

// lockTaskProjectOrReadReceipt checks a committed receipt without a project
// write lock. A miss locks the project and rechecks in a fresh statement.
func lockTaskProjectOrReadReceipt(ctx context.Context, tx pgx.Tx, project storage.ProjectKey, args []any) (time.Time, *taskCommandReceipt, error) {
	var prior taskCommandReceipt
	var now time.Time
	err := tx.QueryRow(ctx, `SELECT prior.*,clock_timestamp() FROM (`+findTaskCommandSQL+`) prior
		WHERE EXISTS (SELECT 1 FROM mantis.projects WHERE tenant_id=$1 AND id=$2)`, args...).
		Scan(&prior.fingerprint, &prior.body, &prior.origin, &now)
	if err == nil {
		return now, &prior, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, nil, err
	}

	var batch pgx.Batch
	batch.Queue(lockTaskProjectSQL, project.Tenant, project.Project).QueryRow(func(row pgx.Row) error {
		_, at, err := scanLockedTaskProject(row)
		now = at
		return err
	})
	var found bool
	batch.Queue(findTaskCommandSQL, args...).QueryRow(func(row pgx.Row) error {
		var err error
		prior, found, err = scanTaskCommandReceipt(row)
		return err
	})
	if err := tx.SendBatch(ctx, &batch).Close(); err != nil {
		return time.Time{}, nil, err
	}
	if found {
		return now, &prior, nil
	}
	return now, nil, nil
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
