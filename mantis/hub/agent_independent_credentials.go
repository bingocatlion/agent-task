// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type IssueCredentialInput struct {
	Label           string                   `json:"label"`
	Channel         string                   `json:"channel,omitempty"`
	Project         string                   `json:"project,omitempty"`
	Permissions     credentialPermissionList `json:"permissions,omitempty"`
	LifetimeSeconds int64                    `json:"lifetime_seconds,omitempty"`
	RequestID       string                   `json:"request_id,omitempty"`
}

type AgentCredentialPage struct {
	Items      []storage.AgentCredentialRecord `json:"items"`
	NextBefore int64                           `json:"next_before_generation,omitempty"`
}

type independentCredentials interface {
	IssueCredential(context.Context, Actor, string, IssueCredentialInput) (AgentCredentialStatus, error)
	ListCredentials(context.Context, Actor, string, int64) (AgentCredentialPage, error)
	revokeCredential(context.Context, Actor, string, string, string) error
}

func registerIndependentCredentials(rest *http.ServeMux, service independentCredentials) {
	const route = APIPrefix + "/agents/{id}/credentials"
	rest.HandleFunc("POST "+route, read(func(ctx context.Context, actor Actor, r *http.Request) (AgentCredentialStatus, error) {
		var input IssueCredentialInput
		if err := decodeActionBody(r.Body, credentialIssueBodyLimit, &input); err != nil {
			return AgentCredentialStatus{}, err
		}
		return service.IssueCredential(ctx, actor, r.PathValue("id"), input)
	}))
	rest.HandleFunc("GET "+route, read(func(ctx context.Context, actor Actor, r *http.Request) (AgentCredentialPage, error) {
		var before int64
		if raw := r.URL.Query().Get("before_generation"); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n <= 0 {
				return AgentCredentialPage{}, fault("VALIDATION", "Supply a valid credential generation cursor.")
			}
			before = n
		}
		return service.ListCredentials(ctx, actor, r.PathValue("id"), before)
	}))
	rest.HandleFunc("DELETE "+route+"/{token}", read(func(ctx context.Context, actor Actor, r *http.Request) (empty, error) {
		return empty{}, service.revokeCredential(ctx, actor, r.PathValue("id"), r.PathValue("token"), r.URL.Query().Get("request_id"))
	}))
}

func credentialLabel(input string) (string, error) {
	label := strings.TrimSpace(input)
	if label == "" || len(label) > 96 || !utf8.ValidString(label) || strings.ContainsFunc(label, unicode.IsControl) {
		return "", fault("VALIDATION", "Supply a credential label with 1 to 96 bytes of display text.")
	}
	return label, nil
}

func credentialChannel(input string) (string, error) {
	switch input {
	case "", storage.CredentialChannelBoth:
		return storage.CredentialChannelBoth, nil
	case storage.CredentialChannelREST, storage.CredentialChannelMCP:
		return input, nil
	default:
		return "", fault("VALIDATION", "Credential channel must be both, rest or mcp.")
	}
}

func credentialPage(records []storage.AgentCredentialRecord) AgentCredentialPage {
	page := AgentCredentialPage{Items: records}
	if len(records) > storage.AgentCredentialPageSize {
		page.Items = records[:storage.AgentCredentialPageSize]
		page.NextBefore = page.Items[len(page.Items)-1].Generation
	}
	return page
}

// IssueCredential atomically creates a scoped token and its optional recovery receipt.
func (s *Store) IssueCredential(ctx context.Context, actor Actor, id string, input IssueCredentialInput) (AgentCredentialStatus, error) {
	lifetime, err := credentialLifetime(actor, id, input.LifetimeSeconds)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	label, err := credentialLabel(input.Label)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	channel, err := credentialChannel(input.Channel)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	policy, err := encodeCredentialPolicy(input.Permissions, channel)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	if input.Project != "" && !validID(input.Project) {
		return AgentCredentialStatus{}, fault("VALIDATION", "Supply a valid credential project.")
	}
	if err := validateOptionalCommandRequestID(input.RequestID); err != nil {
		return AgentCredentialStatus{}, err
	}
	change := storage.RuntimeCredentialChange{AgentID: id, Lifetime: lifetime, Label: label, Channel: channel,
		Project: input.Project, PermissionPolicy: policy, RequestID: input.RequestID}
	issued, err := runKeyedReceiptCommand(ctx, s, actor, input.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.RuntimeIssuedCredential, error) {
		var empty storage.RuntimeIssuedCredential
		now := s.now().UTC().Truncate(time.Millisecond)
		current, err := currentAgentCredential(ctx, tx, id)
		if err != nil {
			return empty, err
		}
		out := current.RuntimeCredentialMetadata
		home := out.Actor.Project
		if input.Project != "" && input.Project != home {
			grant, err := sqlite.ReadAgentProjectGrant(ctx, tx, id, input.Project)
			if errors.Is(err, sql.ErrNoRows) || (err == nil && !grant.Enabled) {
				return empty, fault("FORBIDDEN", "The Agent has no grant in the requested project.")
			}
			if err != nil {
				return empty, err
			}
			out.Actor.Project, out.Actor.Scope, out.Actor.Reviewer = grant.Project, grant.Scope, grant.Reviewer
		}
		if current.AgentDisabled {
			return empty, fault("CONFLICT", "Reactivate this Agent before issuing another credential.")
		}
		return change.RecordIssuance(ctx, home, out.Actor.Project, receipts, actor.rotationReceiptKey,
			func(prior storage.RuntimeIssuedCredential) (bool, error) {
				return sqlite.IndependentCredentialActive(ctx, tx, id, prior.TokenID, hash(prior.Token),
					out.Actor.Project, prior.Generation, now.UnixMilli())
			}, func() (storage.RuntimeIssuedCredential, error) {
				return issueSQLiteCredential(ctx, tx, out, change, now)
			})
	})
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	return issuedCredentialStatus(issued, label, channel), nil
}

// issueSQLiteCredential inserts exactly one independent token under the current write transaction.
func issueSQLiteCredential(ctx context.Context, tx *sql.Tx, out storage.RuntimeCredentialMetadata,
	change storage.RuntimeCredentialChange, now time.Time) (storage.RuntimeIssuedCredential, error) {
	token := randomID("mt_")
	out.TokenID, out.Expires = randomID("token_"), now.Add(change.Lifetime)
	generation, err := sqlite.InsertIndependentCredential(ctx, tx, out.Actor.ID, sqlite.IndependentCredentialInsert{
		CredentialInsert: sqlite.CredentialInsert{TokenID: out.TokenID, TokenDigest: hash(token), ExpiryMillis: out.Expires.UnixMilli()},
		Project:          out.Actor.Project, Label: change.Label, Channel: change.Channel, PermissionPolicy: change.PermissionPolicy,
	})
	if err != nil {
		return storage.RuntimeIssuedCredential{}, err
	}
	out.Generation = generation
	issued := storage.RuntimeIssuedCredential{RuntimeCredentialMetadata: out, Token: token}
	return issued, event(ctx, tx, out.Actor.Project, "", out.Actor.ID, "agent_credential_issued", "active", now.UnixMilli())
}

// issuedCredentialStatus preserves the same response for both first issuance and replay.
func issuedCredentialStatus(in storage.RuntimeIssuedCredential, label, channel string) AgentCredentialStatus {
	out := credentialStatus(in.RuntimeCredentialMetadata, in.Token)
	out.Label, out.Channel, out.Independent = label, channel, true
	out.credentialHash, out.claimReceiptKey = hash(out.Token), claimReceiptKey(out.Token)
	return out
}

func (s *Store) ListCredentials(ctx context.Context, actor Actor, id string, before int64) (AgentCredentialPage, error) {
	if err := ownerOnly(actor); err != nil {
		return AgentCredentialPage{}, err
	}
	if !validID(id) || before < 0 {
		return AgentCredentialPage{}, fault("VALIDATION", "Supply a valid Agent and credential generation cursor.")
	}
	return authorizedRead(ctx, s, actor, func(tx *sql.Tx) (AgentCredentialPage, error) {
		if _, err := currentAgentCredential(ctx, tx, id); err != nil {
			return AgentCredentialPage{}, err
		}
		items, err := sqlite.ListAgentCredentials(ctx, tx, id, before, s.now())
		if err != nil {
			return AgentCredentialPage{}, err
		}
		return credentialPage(items), nil
	})
}

func (s *Store) RevokeCredential(ctx context.Context, actor Actor, id, tokenID string) error {
	return s.revokeCredential(ctx, actor, id, tokenID, "")
}

func (s *Store) revokeCredential(ctx context.Context, actor Actor, id, tokenID, requestID string) error {
	if err := ownerOnly(actor); err != nil {
		return err
	}
	if !validID(id) || !validID(tokenID) {
		return fault("VALIDATION", "Supply a valid Agent and credential ID.")
	}
	if err := validateOptionalCommandRequestID(requestID); err != nil {
		return err
	}
	change := storage.RuntimeCredentialChange{AgentID: id, TokenID: tokenID, RequestID: requestID}
	_, err := runKeyedReceiptCommand(ctx, s, actor, requestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (empty, error) {
		target, err := currentAgentCredential(ctx, tx, id)
		if err != nil {
			return empty{}, err
		}
		return empty{}, change.RecordRevocation(ctx, target.Actor.Project, receipts, func() error {
			return revokeLocalCredential(ctx, tx, id, tokenID, target.Actor.Project, s.now().UnixMilli())
		})
	})
	return err
}

func revokeLocalCredential(ctx context.Context, tx *sql.Tx, id, tokenID, home string, now int64) error {
	project, revoked, err := sqlite.ReadCredentialRevocation(ctx, tx, id, tokenID, home)
	if errors.Is(err, sql.ErrNoRows) {
		return fault("NOT_FOUND", "Credential not found for this Agent.")
	}
	if err != nil || revoked {
		return err
	}
	if err := sqlite.RevokeAgentCredential(ctx, tx, id, tokenID, now); err != nil {
		return err
	}
	return event(ctx, tx, project, "", id, "agent_credential_revoked", "disabled", now)
}
