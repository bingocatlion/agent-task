// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

const managedConsoleIssueCommand = "managed-console-session-issue"
const managedConsoleLifetime = 8 * time.Hour
const managedConsoleSponsorRequired = "A live project-wide writer is required for console sessions."

var _ storage.RuntimeManagedConsoles = (*Schema)(nil)

// The left joins preserve ordinary credentials. An existing managed row with
// no live authority produces an expired deadline, even for a replacement token.
const managedConsoleAuthorityFrom = `
	FROM mantis.agent_tokens st
	JOIN mantis.agents sa ON (sa.tenant_id,sa.id)=(st.tenant_id,st.agent_id)
	JOIN mantis.project_grants sg ON (sg.tenant_id,sg.project_id,sg.agent_id)=(st.tenant_id,m.project_id,st.agent_id)
	JOIN mantis.project_grants g ON (g.tenant_id,g.project_id,g.agent_id)=(m.tenant_id,m.project_id,m.agent_id)
	JOIN mantis.session_instances i ON (i.tenant_id,i.project_id,i.agent_id)=(m.tenant_id,m.project_id,m.agent_id)
	WHERE (st.tenant_id,st.token_id,st.agent_id)=(m.tenant_id,m.sponsor_token_id,m.sponsor_agent_id)
		AND sa.disabled_at IS NULL AND st.revoked_at IS NULL AND st.channel IN ('both','rest')
		AND st.permission_policy='' AND COALESCE(st.project_id,sa.home_project)=m.project_id
		AND sg.version=m.sponsor_grant_version AND sg.enabled AND NOT sg.is_owner
		AND sg.scope IN ('write','admin') AND NOT sg.reviewer
		AND g.enabled AND NOT g.is_owner AND g.scope='write' AND NOT g.reviewer AND i.exited_at IS NULL`

const managedConsoleDeadlinePrefix = `LEAST(c.expires_at,CASE WHEN m.agent_id IS NULL THEN c.expires_at
	WHEN m.project_id=`
const managedConsoleDeadlineSuffix = ` THEN COALESCE(console.expires_at,'-infinity'::timestamptz)
	ELSE '-infinity'::timestamptz END)`

const managedConsoleDeadlineSQL = managedConsoleDeadlinePrefix + `c.project_id` + managedConsoleDeadlineSuffix

// Subject checks start with an agent and a concrete token row. They use the
// same effective deadline as the bearer path, including secondary grants.
const managedConsoleSubjectDeadlineSQL = managedConsoleDeadlinePrefix +
	`COALESCE(c.project_id,a.home_project)` + managedConsoleDeadlineSuffix

const managedConsoleCredentialJoins = `
	LEFT JOIN mantis.managed_console_sessions m ON (m.tenant_id,m.agent_id)=(c.tenant_id,c.agent_id)
	LEFT JOIN LATERAL (
		SELECT LEAST(m.expires_at,st.expires_at) AS expires_at` + managedConsoleAuthorityFrom

const managedConsoleCredentialReadJoins = managedConsoleCredentialJoins + `
	) console ON true`

// Command transactions take these sponsor/instance locks after locking their
// own token and before the project lock. Sponsor revocation and grant changes
// can then linearize against commands already past transport authentication.
const managedConsoleCredentialLockJoins = managedConsoleCredentialJoins + `
		FOR SHARE OF st,sa,sg,g,i
	) console ON true`

func (s *Schema) CheckManagedConsoleBridge(ctx context.Context, bridgeKey string) error {
	status, err := s.Audit(ctx)
	if err != nil {
		return err
	}
	if status.Version < managedConsoleSchemaVersion {
		return errors.New("Portal console self-service requires PostgreSQL migration 063")
	}
	var known, permitted bool
	err = s.pool.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM mantis.agent_tokens WHERE token_hash=$1),
		has_table_privilege('mantis.managed_console_sessions','INSERT')
		AND has_column_privilege('mantis.session_instances','exited_at','UPDATE')`,
		credentialDigest(bridgeKey)).Scan(&known, &permitted)
	if err != nil {
		return err
	}
	if !permitted {
		return errors.New("the PostgreSQL Hub runtime role lacks managed console permissions")
	}
	if known {
		return errors.New("the Portal console bridge credential must be separate from existing Hub credentials")
	}
	return nil
}

type managedConsoleSponsor struct {
	tokenID      string
	expires      time.Time
	grantVersion int64
}

func lockManagedConsoleSponsor(ctx context.Context, tx pgx.Tx, in storage.ManagedConsoleAccess) (managedConsoleSponsor, error) {
	var sponsor managedConsoleSponsor
	err := tx.QueryRow(ctx, `WITH credential AS MATERIALIZED (
		SELECT t.token_id,t.expires_at FROM mantis.agent_tokens t
		JOIN mantis.agents a ON (a.tenant_id,a.id)=(t.tenant_id,t.agent_id)
		WHERE (t.tenant_id,t.agent_id,t.token_hash)=($1,$2,$3)
			AND COALESCE(t.project_id,a.home_project)=$4 AND t.revoked_at IS NULL AND a.disabled_at IS NULL
			AND t.channel IN ('both','rest') AND t.permission_policy=''
			AND NOT EXISTS (SELECT 1 FROM mantis.managed_console_sessions m WHERE (m.tenant_id,m.agent_id)=(a.tenant_id,a.id))
			AND NOT EXISTS (SELECT 1 FROM mantis.runtime_owners o WHERE (o.tenant_id,o.agent_id,o.token_id)=(t.tenant_id,t.agent_id,t.token_id))
		FOR SHARE OF t,a
	) SELECT c.token_id,c.expires_at,g.version FROM credential c JOIN mantis.project_grants g
		ON (g.tenant_id,g.project_id,g.agent_id)=($1,$4,$2)
		WHERE g.enabled AND NOT g.is_owner AND NOT g.reviewer AND g.scope IN ('write','admin')
		FOR SHARE OF g`, in.Tenant, in.SponsorID, credentialDigest(in.Credential), in.Project).
		Scan(&sponsor.tokenID, &sponsor.expires, &sponsor.grantVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		err = claimFault("FORBIDDEN", managedConsoleSponsorRequired)
	}
	return sponsor, err
}

func (s *Schema) IssueRuntimeManagedConsole(ctx context.Context, in storage.ManagedConsoleIssuance) (storage.ManagedConsoleIssue, error) {
	account := strconv.FormatInt(in.AccountID, 10)
	key := storage.CommandKey{Project: in.Project, Principal: "portal-account-" + account, Kind: managedConsoleIssueCommand, RequestID: in.RequestID}
	fingerprint := credentialDigest(in.Group)
	return runProjectReceiptCommand(ctx, s.pool, s.pool, in.RequestID, func(tx pgx.Tx, replayOnly bool) (storage.ManagedConsoleIssue, error) {
		var out storage.ManagedConsoleIssue
		sponsor, err := lockManagedConsoleSponsor(ctx, tx, in.ManagedConsoleAccess)
		if err != nil {
			return out, err
		}
		at, err := projectReceiptCommandClock(ctx, tx, in.ProjectKey, sponsor.expires, replayOnly)
		if err != nil {
			return out, err
		}
		receipts := commandReceipts{tx, in.Tenant}
		prior, found, err := findJSONCommandReceipt[storage.ManagedConsoleSession](ctx, receipts, key, fingerprint)
		if err != nil {
			return out, err
		}
		if found {
			out.Session, err = readOwnedManagedConsole(ctx, tx, in.ManagedConsoleAccess, prior.ID, at)
			return out, err
		}
		if replayOnly {
			return out, errUnknownTaskCommit
		}
		session, token, err := insertManagedConsole(ctx, tx, in, sponsor, account, at.UTC().Truncate(time.Millisecond))
		if err != nil {
			return out, err
		}
		body, err := json.Marshal(session)
		if err != nil {
			return out, err
		}
		if err := receipts.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
			return out, err
		}
		return storage.ManagedConsoleIssue{Session: session, Token: token}, nil
	})
}

func insertManagedConsole(ctx context.Context, tx pgx.Tx, in storage.ManagedConsoleIssuance, sponsor managedConsoleSponsor,
	account string, at time.Time) (storage.ManagedConsoleSession, string, error) {
	ownerAccount := "portal:" + account
	sessionID := "s_" + credentialDigest(ownerAccount + "\x00" + in.Project + "\x00" + in.Group)[:32]
	id, token := generateTaskToken("a_"), generateTaskToken("mt_")
	expires := at.Add(managedConsoleLifetime)
	if sponsor.expires.Before(expires) {
		expires = sponsor.expires.UTC()
	}
	draft := storage.RuntimeAgentDraft{ProjectKey: in.ProjectKey, ID: id, Scope: "write",
		Name: "console/" + ownerAccount + "/" + credentialDigest(in.RequestID)[:12], Credential: token}
	if _, _, err := insertRuntimeAgent(ctx, tx, draft); err != nil {
		return storage.ManagedConsoleSession{}, "", err
	}
	if _, err := tx.Exec(ctx, `UPDATE mantis.agent_tokens SET expires_at=$3 WHERE tenant_id=$1 AND token_id=$2`,
		in.Tenant, id, expires); err != nil {
		return storage.ManagedConsoleSession{}, "", err
	}
	if err := insertRuntimeSession(ctx, tx, in.ProjectKey, id, in.SponsorID, storage.RuntimeSessionRegistration{
		OwnerUserID: ownerAccount, SessionID: sessionID, Source: "console",
	}, at); err != nil {
		return storage.ManagedConsoleSession{}, "", err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO mantis.managed_console_sessions
		(tenant_id,project_id,agent_id,account_id,session_id,sponsor_agent_id,sponsor_token_id,sponsor_grant_version,expires_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, in.Tenant, in.Project, id, in.AccountID, sessionID, in.SponsorID,
		sponsor.tokenID, sponsor.grantVersion, expires); err != nil {
		return storage.ManagedConsoleSession{}, "", err
	}
	if _, err := appendTaskEvent(ctx, tx, in.ProjectKey, "", id, "agent_created", "active", at); err != nil {
		return storage.ManagedConsoleSession{}, "", err
	}
	return storage.ManagedConsoleSession{ID: id, Project: in.Project, SessionID: sessionID, StartedAt: at, ExpiresAt: expires, State: "active"}, token, nil
}

func (s *Schema) ListRuntimeManagedConsoles(ctx context.Context, in storage.ManagedConsoleAccess, after string, limit int) ([]storage.ManagedConsoleSession, error) {
	var items []storage.ManagedConsoleSession
	err := taskCommandWithIsolation(ctx, s.pool, pgx.RepeatableRead, func(tx pgx.Tx) error {
		sponsor, err := lockManagedConsoleSponsor(ctx, tx, in)
		if err != nil {
			return err
		}
		at, err := taskReadbackTime(ctx, tx, sponsor.expires)
		if err != nil {
			return err
		}
		items, err = readManagedConsoles(ctx, tx, in, after, limit, false, at)
		return err
	})
	return items, err
}

func readOwnedManagedConsole(ctx context.Context, tx pgx.Tx, in storage.ManagedConsoleAccess, id string, at time.Time) (storage.ManagedConsoleSession, error) {
	items, err := readManagedConsoles(ctx, tx, in, id, 1, true, at)
	if err != nil {
		return storage.ManagedConsoleSession{}, err
	}
	if len(items) == 0 {
		return storage.ManagedConsoleSession{}, claimFault("NOT_FOUND", "Console instance not found.")
	}
	return items[0], nil
}

func readManagedConsoles(ctx context.Context, tx pgx.Tx, in storage.ManagedConsoleAccess, seek string, limit int,
	exact bool, at time.Time) ([]storage.ManagedConsoleSession, error) {
	predicate := `m.agent_id COLLATE "C">$4`
	if exact {
		predicate = "m.agent_id=$4"
	}
	result, err := tx.Query(ctx, `SELECT m.agent_id,m.project_id,m.session_id,i.started_at,m.expires_at,
		CASE WHEN a.disabled_at IS NOT NULL OR i.exited_at IS NOT NULL THEN 'revoked'
			WHEN m.expires_at<=$5 THEN 'expired'
			WHEN EXISTS(SELECT 1`+managedConsoleAuthorityFrom+` AND st.expires_at>$5)
				AND EXISTS(SELECT 1 FROM mantis.agent_tokens t
					WHERE (t.tenant_id,t.agent_id)=(m.tenant_id,m.agent_id)
						AND COALESCE(t.project_id,a.home_project)=m.project_id AND t.revoked_at IS NULL AND t.expires_at>$5)
				THEN 'active' ELSE 'inactive' END
		FROM mantis.managed_console_sessions m
		JOIN mantis.session_instances i ON (i.tenant_id,i.agent_id)=(m.tenant_id,m.agent_id)
		JOIN mantis.agents a ON (a.tenant_id,a.id)=(m.tenant_id,m.agent_id)
		WHERE (m.tenant_id,m.project_id,m.account_id)=($1,$2,$3) AND `+predicate+`
		ORDER BY m.agent_id COLLATE "C" LIMIT $6`, in.Tenant, in.Project, in.AccountID, seek, at, limit)
	if err != nil {
		return nil, err
	}
	items, err := pgx.CollectRows(result, pgx.RowToStructByPos[storage.ManagedConsoleSession])
	if items == nil && err == nil {
		items = []storage.ManagedConsoleSession{}
	}
	for i := range items {
		items[i].StartedAt, items[i].ExpiresAt = items[i].StartedAt.UTC(), items[i].ExpiresAt.UTC()
	}
	return items, err
}

func (s *Schema) RevokeRuntimeManagedConsole(ctx context.Context, in storage.ManagedConsoleAccess, id string) (storage.ManagedConsoleSession, error) {
	var out storage.ManagedConsoleSession
	err := taskCommand(ctx, s.pool, func(tx pgx.Tx) error {
		// Match the administrative credential lock and lock child tokens before
		// the project so a task mutation cannot cross a completed revocation.
		var owned string
		err := tx.QueryRow(ctx, `SELECT agent_id FROM mantis.managed_console_sessions
			WHERE (tenant_id,project_id,account_id,agent_id)=($1,$2,$3,$4)`,
			in.Tenant, in.Project, in.AccountID, id).Scan(&owned)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if owned != "" {
			if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1,hashtext($2 || chr(31) || $3))`,
				credentialLockNamespace, in.Tenant, id); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `SELECT token_id FROM mantis.agent_tokens
				WHERE (tenant_id,agent_id)=($1,$2) AND revoked_at IS NULL ORDER BY token_id FOR UPDATE`,
				in.Tenant, id); err != nil {
				return err
			}
		}
		sponsor, err := lockManagedConsoleSponsor(ctx, tx, in)
		if err != nil {
			return err
		}
		at, err := projectReceiptCommandClock(ctx, tx, in.ProjectKey, sponsor.expires, false)
		if err != nil {
			return err
		}
		out, err = readOwnedManagedConsole(ctx, tx, in, id, at)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE mantis.session_instances SET exited_at=$4
			WHERE (tenant_id,project_id,agent_id)=($1,$2,$3) AND exited_at IS NULL`, in.Tenant, in.Project, id, at); err != nil {
			return err
		}
		if err := deactivateRuntimeAgent(ctx, tx, credentialTarget{
			actor: storage.RuntimeActor{ID: id}, key: in.ProjectKey, at: at, disabled: out.State == "revoked",
		}); err != nil {
			return err
		}
		out.State = "revoked"
		return nil
	})
	if err != nil {
		return storage.ManagedConsoleSession{}, err
	}
	return out, nil
}

func requireManagedConsoleReturnSupport(ctx context.Context, tx pgx.Tx, version int) error {
	if version < managedConsoleSchemaVersion {
		return nil
	}
	var present bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM mantis.managed_console_sessions)`).Scan(&present)
	if err == nil && present {
		return claimFault("CUTOVER_INCOMPLETE", "The destination does not yet support PostgreSQL managed console authority and receipts.")
	}
	return err
}
