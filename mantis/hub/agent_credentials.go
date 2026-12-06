// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/sqlite"
)

type RotateCredentialInput struct {
	GraceSeconds    int64  `json:"grace_seconds,omitempty"`
	LifetimeSeconds int64  `json:"lifetime_seconds,omitempty"`
	RequestID       string `json:"request_id,omitempty"`
}

type RenewCredentialInput struct {
	LifetimeSeconds int64  `json:"lifetime_seconds,omitempty"`
	RequestID       string `json:"request_id,omitempty"`
}

type AgentCredentialStatus struct {
	Actor
	Token             string     `json:"token,omitempty"`
	TokenID           string     `json:"token_id"`
	Generation        int64      `json:"generation"`
	Label             string     `json:"label,omitempty"`
	Channel           string     `json:"channel,omitempty"`
	Independent       bool       `json:"independent,omitempty"`
	Expires           time.Time  `json:"expires_at"`
	PreviousExpiresAt *time.Time `json:"previous_expires_at,omitempty"`
}

func registerAgentCredentialRoutes(rest *http.ServeMux,
	rotate func(context.Context, Actor, string, RotateCredentialInput) (AgentCredentialStatus, error),
	renew func(context.Context, Actor, string, RenewCredentialInput) (AgentCredentialStatus, error),
) {
	rest.HandleFunc("POST "+APIPrefix+"/agents/{id}/credentials/rotate", read(func(ctx context.Context, actor Actor, r *http.Request) (AgentCredentialStatus, error) {
		var input RotateCredentialInput
		if err := decodeActionBody(r.Body, registrationBodyLimit, &input); err != nil {
			return AgentCredentialStatus{}, err
		}
		return rotate(ctx, actor, r.PathValue("id"), input)
	}))
	rest.HandleFunc("POST "+APIPrefix+"/agents/{id}/credentials/renew", read(func(ctx context.Context, actor Actor, r *http.Request) (AgentCredentialStatus, error) {
		var input RenewCredentialInput
		if err := decodeActionBody(r.Body, registrationBodyLimit, &input); err != nil {
			return AgentCredentialStatus{}, err
		}
		return renew(ctx, actor, r.PathValue("id"), input)
	}))
}

func credentialLifetime(actor Actor, id string, seconds int64) (time.Duration, error) {
	if err := ownerOnly(actor); err != nil {
		return 0, err
	}
	if !validID(id) || seconds < 0 || seconds > int64(storage.AgentCredentialMaxLifetime/time.Second) {
		return 0, fault("VALIDATION", "Supply a valid Agent and a credential lifetime up to 90 days.")
	}
	if seconds == 0 {
		return tokenLifetime, nil
	}
	return time.Duration(seconds) * time.Second, nil
}

func credentialGrace(seconds int64, lifetime time.Duration) (time.Duration, error) {
	if seconds < 0 || seconds > int64(storage.AgentCredentialMaxGrace/time.Second) || seconds > int64(lifetime/time.Second) {
		return 0, fault("VALIDATION", "The grace period must fit within one day and the new credential lifetime.")
	}
	return time.Duration(seconds) * time.Second, nil
}

func currentAgentCredential(ctx context.Context, tx *sql.Tx, id string) (sqlite.PrimaryCredential, error) {
	out, err := sqlite.ReadPrimaryCredential(ctx, tx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return sqlite.PrimaryCredential{}, fault("NOT_FOUND", "Agent not found.")
	}
	return out, err
}

func (s *Store) RotateCredentials(ctx context.Context, actor Actor, id string, input RotateCredentialInput) (AgentCredentialStatus, error) {
	lifetime, err := credentialLifetime(actor, id, input.LifetimeSeconds)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	grace, err := credentialGrace(input.GraceSeconds, lifetime)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	if err := validateOptionalCommandRequestID(input.RequestID); err != nil {
		return AgentCredentialStatus{}, err
	}
	change := storage.RuntimeCredentialChange{AgentID: id, Lifetime: lifetime, Grace: grace, RequestID: input.RequestID}
	result, err := runKeyedReceiptCommand(ctx, s, actor, input.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.RuntimeCredentialRotation, error) {
		now := s.now().UTC().Truncate(time.Millisecond)
		out, err := currentAgentCredential(ctx, tx, id)
		if err != nil {
			return storage.RuntimeCredentialRotation{}, err
		}
		activeTokenID := ""
		if !out.AgentDisabled && !out.TokenRevoked && out.Expires.After(now) {
			activeTokenID = out.TokenID
		}
		return change.RecordRotation(ctx, out.Actor.Project, receipts, actor.rotationReceiptKey, activeTokenID, func() (storage.RuntimeCredentialRotation, error) {
			return rotateSQLiteCredential(ctx, tx, out.RuntimeCredentialMetadata, activeTokenID, now, change)
		})
	})
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	out := credentialStatus(result.RuntimeCredentialMetadata, result.Token)
	out.Actor.credentialHash = hash(out.Token)
	out.Actor.claimReceiptKey = claimReceiptKey(out.Token)
	return out, nil
}

func rotateSQLiteCredential(ctx context.Context, tx *sql.Tx, out storage.RuntimeCredentialMetadata, activeTokenID string,
	now time.Time, change storage.RuntimeCredentialChange) (storage.RuntimeCredentialRotation, error) {
	var previousID string
	var graceExpiry int64
	if change.Grace > 0 && activeTokenID != "" {
		previousID = activeTokenID
		previousExpiry := now.Add(change.Grace)
		if out.Expires.Before(previousExpiry) {
			previousExpiry = out.Expires
		}
		out.PreviousExpiresAt = &previousExpiry
		graceExpiry = previousExpiry.UnixMilli()
	}
	token := randomID("mt_")
	out.TokenID, out.Expires = randomID("token_"), now.Add(change.Lifetime)
	generation, err := sqlite.RotatePrimaryCredential(ctx, tx, out.Actor.ID, sqlite.CredentialInsert{
		TokenID: out.TokenID, TokenDigest: hash(token), ExpiryMillis: out.Expires.UnixMilli(),
	}, previousID, graceExpiry, now.UnixMilli())
	if err != nil {
		return storage.RuntimeCredentialRotation{}, err
	}
	out.Generation = generation
	rotated := storage.RuntimeCredentialRotation{RuntimeCredentialMetadata: out, Token: token}
	return rotated, event(ctx, tx, out.Actor.Project, "", out.Actor.ID, "agent_credential_rotated", "active", now.UnixMilli())
}

func (s *Store) RenewCredentials(ctx context.Context, actor Actor, id string, input RenewCredentialInput) (AgentCredentialStatus, error) {
	lifetime, err := credentialLifetime(actor, id, input.LifetimeSeconds)
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	if err := validateOptionalCommandRequestID(input.RequestID); err != nil {
		return AgentCredentialStatus{}, err
	}
	change := storage.RuntimeCredentialChange{AgentID: id, Lifetime: lifetime, RequestID: input.RequestID}
	result, err := runKeyedReceiptCommand(ctx, s, actor, input.RequestID, func(tx *sql.Tx, receipts storage.ReceiptWriter) (storage.RuntimeCredentialMetadata, error) {
		now := s.now().UTC().Truncate(time.Millisecond)
		out, err := currentAgentCredential(ctx, tx, id)
		if err != nil {
			return storage.RuntimeCredentialMetadata{}, err
		}
		return change.RecordRenewal(ctx, out.Actor.Project, receipts, func() (storage.RuntimeCredentialMetadata, error) {
			if out.AgentDisabled || out.TokenRevoked || !out.Expires.After(now) {
				return storage.RuntimeCredentialMetadata{}, fault("CONFLICT", "Rotate the disabled or expired credential before renewal.")
			}
			expiry := now.Add(lifetime)
			if !expiry.After(out.Expires) {
				return storage.RuntimeCredentialMetadata{}, fault("VALIDATION", "Renewal must extend the current credential expiry.")
			}
			if err := sqlite.RenewPrimaryCredential(ctx, tx, id, expiry.UnixMilli()); err != nil {
				return storage.RuntimeCredentialMetadata{}, err
			}
			out.Expires = expiry
			return out.RuntimeCredentialMetadata, event(ctx, tx, out.Actor.Project, "", id, "agent_credential_renewed", "active", now.UnixMilli())
		})
	})
	if err != nil {
		return AgentCredentialStatus{}, err
	}
	return credentialStatus(result, ""), nil
}
