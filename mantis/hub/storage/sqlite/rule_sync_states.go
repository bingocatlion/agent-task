// SPDX-License-Identifier: GPL-3.0-only
package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"mantis.local/mantis/hub/storage"
)

const ruleSyncReceiptFields = `project,repository_id,principal,machine,workspace_id,target,claude_mode,manifest_digest,revision,request_id,synced_at`

func scanRuleSyncReceipt(row interface{ Scan(...any) error }) (storage.RuleSyncReceipt, error) {
	var receipt storage.RuleSyncReceipt
	var syncedAt, submillis int64
	err := row.Scan(&receipt.Project, &receipt.RepositoryID, &receipt.Principal, &receipt.Machine, &receipt.WorkspaceID,
		&receipt.Target, &receipt.ClaudeMode, &receipt.ManifestDigest, &receipt.Revision, &receipt.RequestID, &syncedAt, &submillis)
	receipt.SyncedAt = time.UnixMilli(syncedAt).UTC().Add(time.Duration(submillis))
	return receipt, err
}

func FindRuleSyncReceipt(ctx context.Context, tx *sql.Tx, principal string, in storage.RuleSyncScope) (*storage.RuleSyncReceipt, error) {
	receipt, err := scanRuleSyncReceipt(tx.QueryRowContext(ctx, `SELECT `+ruleSyncReceiptFields+`,synced_submillis
		FROM rule_sync_states WHERE project=? AND repository_id=? AND principal=? AND machine=? AND workspace_id=? AND target=?`,
		in.Project, in.RepositoryID, principal, in.Machine, in.WorkspaceID, in.Target))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return &receipt, err
}

func SaveRuleSyncReceipt(ctx context.Context, tx *sql.Tx, r storage.RuleSyncReceipt, now int64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO rule_sync_states(`+ruleSyncReceiptFields+`) VALUES(?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(project,repository_id,principal,machine,workspace_id,target) DO UPDATE SET
			claude_mode=excluded.claude_mode,manifest_digest=excluded.manifest_digest,revision=excluded.revision,
			request_id=excluded.request_id,synced_at=excluded.synced_at,synced_submillis=0`,
		r.Project, r.RepositoryID, r.Principal, r.Machine, r.WorkspaceID, r.Target, r.ClaudeMode, r.ManifestDigest, r.Revision, r.RequestID, now)
	return err
}

func ListRuleSyncReceipts(ctx context.Context, tx *sql.Tx, actor storage.RuntimeActor, project string) ([]storage.RuleSyncReceipt, error) {
	rows, err := tx.QueryContext(ctx, `SELECT `+ruleSyncReceiptFields+`,synced_submillis FROM rule_sync_states
		WHERE project=? AND (? OR principal=?)
		ORDER BY synced_at DESC,synced_submillis DESC,repository_id,principal,machine,workspace_id,target,claude_mode LIMIT 200`,
		project, actor.Owner, actor.ID)
	if err != nil {
		return nil, err
	}
	receipts := []storage.RuleSyncReceipt{}
	for rows.Next() {
		receipt, err := scanRuleSyncReceipt(rows)
		if err != nil {
			return nil, errors.Join(err, rows.Close())
		}
		receipts = append(receipts, receipt)
	}
	return receipts, rows.Err()
}

// ReadRuleSyncReporter reads the reporting Agent's current primary identity.
func ReadRuleSyncReporter(ctx context.Context, tx *sql.Tx, id, project string, now int64) (storage.RuntimeActor, string, error) {
	var actor storage.RuntimeActor
	var digest string
	err := tx.QueryRowContext(ctx, `SELECT id,project,scope,reviewer,token_hash FROM agents
		WHERE id=? AND project=? AND revoked IS NULL AND expires>?`, id, project, now).
		Scan(&actor.ID, &actor.Project, &actor.Scope, &actor.Reviewer, &digest)
	return actor, digest, err
}
