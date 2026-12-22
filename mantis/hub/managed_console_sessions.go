// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

const managedConsoleLifetime = 8 * time.Hour
const managedConsoleIssueCommand = "managed-console-session-issue"
const managedConsolePageSize = 50

type managedConsoleScope struct {
	Project   string `json:"project"`
	AccountID int64  `json:"execution_user_id"`
}

type managedConsoleIssueInput struct {
	managedConsoleScope
	RequestID string `json:"request_id"`
	Group     string `json:"session,omitempty"`
}

type managedConsoleListInput struct {
	managedConsoleScope
	After string `json:"after,omitempty"`
}

type managedConsoleRevokeInput struct {
	managedConsoleScope
	InstanceID string `json:"instance_id"`
}

type managedConsoleIssue = storage.ManagedConsoleIssue

type managedConsolePage struct {
	Sessions   []storage.ManagedConsoleSession `json:"sessions"`
	NextCursor string                          `json:"next_cursor,omitempty"`
}

func validateManagedConsoleSponsor(sponsor Actor, scope managedConsoleScope) error {
	if scope.AccountID <= 0 || !validID(scope.Project) {
		return fault("VALIDATION", "Supply a valid project and authenticated account.")
	}
	if sponsor.Project != scope.Project || sponsor.Owner || sponsor.Reviewer || sponsor.credentialPolicy != "" ||
		(sponsor.Scope != "write" && sponsor.Scope != "admin") {
		return fault("FORBIDDEN", "A live project-wide writer is required for console sessions.")
	}
	return nil
}

func authorizeManagedConsoleSponsor(ctx context.Context, tx *sql.Tx, sponsor Actor, scope managedConsoleScope, now int64) (sqlite.ManagedConsoleAuthority, error) {
	if err := validateManagedConsoleSponsor(sponsor, scope); err != nil {
		return sqlite.ManagedConsoleAuthority{}, err
	}
	authority, err := sqlite.ReadManagedConsoleAuthority(ctx, tx, scope.Project, sponsor.ID, sponsor.credentialHash, now)
	if errors.Is(err, sql.ErrNoRows) {
		return sqlite.ManagedConsoleAuthority{}, fault("FORBIDDEN", "A live project-wide writer is required for console sessions.")
	}
	return authority, err
}

func managedConsoleIssueGroup(in managedConsoleIssueInput) (string, error) {
	if !validID(in.RequestID) || (in.Group != "" && !validID(in.Group)) {
		return "", fault("VALIDATION", "Supply an issuance request ID and an optional session group.")
	}
	if in.Group == "" {
		return in.RequestID, nil
	}
	return in.Group, nil
}

func (s *Store) issueManagedConsoleSession(ctx context.Context, sponsor Actor, in managedConsoleIssueInput) (managedConsoleIssue, error) {
	group, err := managedConsoleIssueGroup(in)
	if err != nil {
		return managedConsoleIssue{}, err
	}
	accountID := strconv.FormatInt(in.AccountID, 10)
	account := "portal:" + accountID
	key := storage.CommandKey{Project: in.Project, Principal: "portal-account-" + accountID, Kind: managedConsoleIssueCommand, RequestID: in.RequestID}
	fingerprint := hash(group)
	return runKeyedReceiptCommand(ctx, s, sponsor, key.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (managedConsoleIssue, error) {
		now := s.now().UTC().Truncate(time.Millisecond)
		authority, err := authorizeManagedConsoleSponsor(ctx, tx, sponsor, in.managedConsoleScope, now.UnixMilli())
		if err != nil {
			return managedConsoleIssue{}, err
		}
		saved, err := readTaskCommandReceipt[sqlite.ManagedConsoleSession](ctx, receipts, key, fingerprint)
		if err != nil {
			return managedConsoleIssue{}, err
		}
		if saved.found {
			// Return current metadata. The instance token is never in a receipt.
			session, err := ownedManagedConsoleSession(ctx, tx, in.managedConsoleScope, saved.result.ID, now.UnixMilli())
			return managedConsoleIssue{Session: session}, err
		}
		registered := InstanceRegistration{OwnerUserID: account, Source: "console",
			SessionID: "s_" + hash(account + "\x00" + in.Project + "\x00" + group)[:32]}
		agent, err := s.issueInTx(ctx, tx, AgentInput{Project: in.Project, Scope: "write",
			Name: "console/" + account + "/" + hash(in.RequestID)[:12]}, false)
		if err != nil {
			return managedConsoleIssue{}, err
		}
		if err := sqlite.InsertSessionInstance(ctx, tx, agent.ID, in.Project, registered, now.UnixMilli()); err != nil {
			return managedConsoleIssue{}, err
		}
		expires := min(now.Add(managedConsoleLifetime).UnixMilli(), authority.Expires)
		if err := sqlite.InsertManagedConsoleSession(ctx, tx, in.Project, agent.ID, in.AccountID, sponsor.ID, sponsor.credentialHash, authority.GrantVersion, expires); err != nil {
			return managedConsoleIssue{}, err
		}
		if err := event(ctx, tx, in.Project, "", agent.ID, "agent_created", "active", now.UnixMilli()); err != nil {
			return managedConsoleIssue{}, err
		}
		session := sqlite.ManagedConsoleSession{ID: agent.ID, Project: in.Project, SessionID: registered.SessionID,
			StartedAt: now, ExpiresAt: time.UnixMilli(expires).UTC(), State: "active"}
		body, err := json.Marshal(session)
		if err != nil {
			return managedConsoleIssue{}, err
		}
		if err := receipts.Save(ctx, key, storage.Receipt{Fingerprint: fingerprint, Body: body}); err != nil {
			return managedConsoleIssue{}, err
		}
		return managedConsoleIssue{Session: session, Token: agent.Token}, nil
	})
}

func managedConsolePageFrom(items []storage.ManagedConsoleSession) managedConsolePage {
	out := managedConsolePage{Sessions: items}
	if len(items) > managedConsolePageSize {
		out.Sessions, out.NextCursor = items[:managedConsolePageSize], items[managedConsolePageSize-1].ID
	}
	return out
}

func (s *Store) listManagedConsoleSessions(ctx context.Context, sponsor Actor, in managedConsoleListInput) (managedConsolePage, error) {
	if in.After != "" && !validID(in.After) {
		return managedConsolePage{}, fault("VALIDATION", "Supply a valid console session cursor.")
	}
	return authorizedRead(ctx, s, sponsor, func(tx *sql.Tx) (managedConsolePage, error) {
		now := s.now().UnixMilli()
		if _, err := authorizeManagedConsoleSponsor(ctx, tx, sponsor, in.managedConsoleScope, now); err != nil {
			return managedConsolePage{}, err
		}
		items, err := sqlite.ReadManagedConsoleSessions(ctx, tx, in.Project, in.AccountID, in.After, "", managedConsolePageSize+1, now)
		if err != nil {
			return managedConsolePage{}, err
		}
		return managedConsolePageFrom(items), nil
	})
}

func ownedManagedConsoleSession(ctx context.Context, tx *sql.Tx, scope managedConsoleScope, id string, now int64) (sqlite.ManagedConsoleSession, error) {
	items, err := sqlite.ReadManagedConsoleSessions(ctx, tx, scope.Project, scope.AccountID, "", id, 1, now)
	if err != nil {
		return sqlite.ManagedConsoleSession{}, err
	}
	if len(items) == 0 {
		return sqlite.ManagedConsoleSession{}, fault("NOT_FOUND", "Console instance not found.")
	}
	return items[0], nil
}

func (s *Store) revokeManagedConsoleSession(ctx context.Context, sponsor Actor, in managedConsoleRevokeInput) (sqlite.ManagedConsoleSession, error) {
	if !validID(in.InstanceID) {
		return sqlite.ManagedConsoleSession{}, fault("VALIDATION", "Supply a valid console instance ID.")
	}
	return inTx(ctx, s.db, func(tx *sql.Tx) (sqlite.ManagedConsoleSession, error) {
		now := s.now().UnixMilli()
		if _, err := authorizeManagedConsoleSponsor(ctx, tx, sponsor, in.managedConsoleScope, now); err != nil {
			return sqlite.ManagedConsoleSession{}, err
		}
		session, err := ownedManagedConsoleSession(ctx, tx, in.managedConsoleScope, in.InstanceID, now)
		if err != nil || session.State == "revoked" {
			return session, err
		}
		if err := sqlite.MarkInstanceExit(ctx, tx, session.ID, now); err != nil {
			return sqlite.ManagedConsoleSession{}, err
		}
		if err := s.deactivateAgent(ctx, tx, sponsor.ID, session.ID); err != nil {
			return sqlite.ManagedConsoleSession{}, err
		}
		session.State = "revoked"
		return session, nil
	})
}
