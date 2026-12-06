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

const runtimeRuleSyncFields = `project_id,repository_id,principal_id,machine,workspace_id,target,claude_mode,manifest_digest,revision,request_id,synced_at`

func scanRuntimeRuleSync(row pgx.Row) (storage.RuleSyncReceipt, error) {
	var r storage.RuleSyncReceipt
	err := row.Scan(&r.Project, &r.RepositoryID, &r.Principal, &r.Machine, &r.WorkspaceID, &r.Target, &r.ClaudeMode,
		&r.ManifestDigest, &r.Revision, &r.RequestID, &r.SyncedAt)
	r.SyncedAt = r.SyncedAt.UTC()
	return r, err
}

func findRuntimeRuleSync(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, principal string, in storage.RuleSyncScope) (*storage.RuleSyncReceipt, error) {
	receipt, err := scanRuntimeRuleSync(tx.QueryRow(ctx, `SELECT `+runtimeRuleSyncFields+` FROM mantis.rule_sync_states
		WHERE tenant_id=$1 AND project_id=$2 AND repository_id=$3 AND principal_id=$4 AND machine=$5 AND workspace_id=$6 AND target=$7`,
		key.Tenant, key.Project, in.RepositoryID, principal, in.Machine, in.WorkspaceID, in.Target))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return &receipt, err
}

func runtimeRuleManifest(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor,
	in storage.RuleSyncScope, render storage.RuntimeRuleManifest) (string, error) {
	selected, err := readRuntimeRuleRenderingInTx(ctx, tx, key, actor, in.RepositoryID, "", in.Target)
	if err != nil {
		return "", err
	}
	return render(ctx, in, selected)
}

func canReportRuntimeRuleSync(actor storage.RuntimeActor) bool {
	return actor.Owner || actor.Scope == "write" || actor.Scope == "admin"
}

func (s *Schema) ReadRuntimeRuleSync(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleSyncScope,
	render storage.RuntimeRuleManifest) (storage.RuleSyncStatus, error) {
	var out storage.RuleSyncStatus
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, key, token)
		if err != nil {
			return err
		}
		digest, err := runtimeRuleManifest(ctx, tx, key, actor, in, render)
		if err != nil {
			return err
		}
		receipt, err := findRuntimeRuleSync(ctx, tx, key, actor.ID, in)
		out = storage.RuleSyncStatus{RuleSyncScope: in, CurrentDigest: digest, State: "unreported", Receipt: receipt, CanReport: canReportRuntimeRuleSync(actor)}
		if receipt != nil {
			out.State = "out_of_date"
			if receipt.ClaudeMode == in.ClaudeMode && receipt.ManifestDigest == digest {
				out.State = "current"
			}
		}
		return err
	})
	return out, err
}

func (s *Schema) WriteRuntimeRuleSync(ctx context.Context, key storage.ProjectKey, token string, in storage.RuleSyncReport,
	render storage.RuntimeRuleManifest) (storage.RuleSyncReceipt, error) {
	return s.writeRuntimeRuleSyncOn(ctx, s.pool, key, token, in, render)
}

func (s *Schema) writeRuntimeRuleSyncOn(ctx context.Context, writer transactionStarter, key storage.ProjectKey, token string,
	in storage.RuleSyncReport, render storage.RuntimeRuleManifest) (storage.RuleSyncReceipt, error) {
	if in.ExpectedRevision == nil {
		return storage.RuleSyncReceipt{}, claimFault("VALIDATION", "Supply an expected workspace receipt revision.")
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return storage.RuleSyncReceipt{}, err
	}
	fingerprint := credentialDigest(string(raw))
	return runKeyedReceiptCommand(ctx, s, writer, key.Tenant, in.RequestID, func(tx pgx.Tx, receipts storage.ReceiptWriter) (storage.RuleSyncReceipt, error) {
		actor, now, err := lockRuntimeRuleReport(ctx, tx, key, token)
		if err != nil {
			return storage.RuleSyncReceipt{}, err
		}
		command := storage.CommandKey{Project: key.Project, Principal: actor.ID, Kind: "report_rule_sync", RequestID: in.RequestID}
		prior, found, err := receipts.Find(ctx, command)
		if err != nil {
			return storage.RuleSyncReceipt{}, err
		}
		if found {
			if prior.Fingerprint != fingerprint {
				return storage.RuleSyncReceipt{}, claimFault("CONFLICT", "Request ID was already used with different rule sync parameters.")
			}
			var out storage.RuleSyncReceipt
			err := json.Unmarshal(prior.Body, &out)
			return out, err
		}
		out, err := confirmRuntimeRuleSync(ctx, tx, key, actor, now, in, render)
		if err != nil {
			return storage.RuleSyncReceipt{}, err
		}
		body, err := json.Marshal(out)
		if err != nil {
			return storage.RuleSyncReceipt{}, err
		}
		return out, receipts.Save(ctx, command, storage.Receipt{Fingerprint: fingerprint, Body: body})
	})
}

func lockRuntimeRuleReport(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, token string) (storage.RuntimeActor, time.Time, error) {
	actor, expires, err := authorizedRuntimeReader(ctx, tx, key, token)
	if err != nil {
		return actor, time.Time{}, err
	}
	if !canReportRuntimeRuleSync(actor) {
		return actor, time.Time{}, claimFault("FORBIDDEN", "A project writing credential is required to record a rules sync.")
	}
	_, now, err := lockTaskProject(ctx, tx, key)
	if err == nil && !expires.After(now) {
		err = claimFault("UNAUTHORIZED", "An active Agent credential is required.")
	}
	return actor, now, err
}

// Rule publications, bindings, variables and ref changes all commit through
// the same project row. The caller holds that row through manifest comparison.
func confirmRuntimeRuleSync(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor, now time.Time,
	in storage.RuleSyncReport, render storage.RuntimeRuleManifest) (storage.RuleSyncReceipt, error) {
	current, err := findRuntimeRuleSync(ctx, tx, key, actor.ID, in.RuleSyncScope)
	if err != nil {
		return storage.RuleSyncReceipt{}, err
	}
	var revision int64
	if current != nil {
		revision = current.Revision
	}
	if revision != *in.ExpectedRevision {
		return storage.RuleSyncReceipt{}, claimFault("VERSION_CONFLICT", "The workspace receipt changed. Refresh its status and retry.")
	}
	digest, err := runtimeRuleManifest(ctx, tx, key, actor, in.RuleSyncScope, render)
	if err != nil {
		return storage.RuleSyncReceipt{}, err
	}
	if digest != in.ManifestDigest {
		return storage.RuleSyncReceipt{}, claimFault("VERSION_CONFLICT", "Published rules changed before confirmation. Synchronize the current manifest.")
	}
	out := storage.RuleSyncReceipt{RuleSyncScope: in.RuleSyncScope, Principal: actor.ID, Revision: revision + 1,
		RequestID: in.RequestID, ManifestDigest: digest, SyncedAt: now.UTC()}
	_, err = tx.Exec(ctx, `INSERT INTO mantis.rule_sync_states(tenant_id,`+runtimeRuleSyncFields+`) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
		ON CONFLICT(tenant_id,project_id,repository_id,principal_id,machine,workspace_id,target) DO UPDATE SET
			claude_mode=excluded.claude_mode,manifest_digest=excluded.manifest_digest,revision=excluded.revision,
			request_id=excluded.request_id,synced_at=excluded.synced_at`, key.Tenant, key.Project, out.RepositoryID, out.Principal,
		out.Machine, out.WorkspaceID, out.Target, out.ClaudeMode, out.ManifestDigest, out.Revision, out.RequestID, out.SyncedAt)
	if err == nil {
		_, err = appendTaskEvent(ctx, tx, key, "", actor.ID, "rule.synced", in.Target, now)
	}
	return out, err
}

func readRuntimeRuleSyncReceipts(ctx context.Context, tx pgx.Tx, key storage.ProjectKey, actor storage.RuntimeActor) ([]storage.RuleSyncReceipt, error) {
	rows, err := tx.Query(ctx, `SELECT `+runtimeRuleSyncFields+` FROM mantis.rule_sync_states WHERE tenant_id=$1 AND project_id=$2 AND ($3 OR principal_id=$4)
		ORDER BY synced_at DESC,repository_id COLLATE "C",principal_id COLLATE "C",machine COLLATE "C",workspace_id,target,claude_mode LIMIT 200`,
		key.Tenant, key.Project, actor.Owner, actor.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []storage.RuleSyncReceipt{}
	for rows.Next() {
		row, err := scanRuntimeRuleSync(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, rows.Err()
}

func (s *Schema) ListRuntimeRuleSyncReceipts(ctx context.Context, key storage.ProjectKey, token string) ([]storage.RuleSyncReceipt, error) {
	var out []storage.RuleSyncReceipt
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		actor, _, err := runtimeProjectReader(ctx, tx, key, token)
		if err != nil {
			return err
		}
		out, err = readRuntimeRuleSyncReceipts(ctx, tx, key, actor)
		return err
	})
	return out, err
}
