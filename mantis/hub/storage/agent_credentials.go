// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

const (
	// AgentCredentialLifetime is the default validity of a newly issued credential.
	AgentCredentialLifetime = 30 * 24 * time.Hour
	// AgentCredentialMaxLifetime caps Owner-selected expiration.
	AgentCredentialMaxLifetime = 90 * 24 * time.Hour
	// AgentCredentialMaxGrace bounds the overlap with the immediately previous token.
	AgentCredentialMaxGrace = 24 * time.Hour
	// AgentCredentialPageSize bounds catalog reads and subsequent cursor headers.
	AgentCredentialPageSize = 100
	// AgentCredentialObservationInterval coalesces frequent activity observations.
	AgentCredentialObservationInterval = 30 * time.Second
	CredentialChannelBoth              = "both"
	CredentialChannelREST              = "rest"
	CredentialChannelMCP               = "mcp"
)

type credentialRequestChannel struct{}

// WithCredentialRequestChannel attaches the channel selected by the server transport.
func WithCredentialRequestChannel(ctx context.Context, channel string) context.Context {
	return context.WithValue(ctx, credentialRequestChannel{}, channel)
}

func CredentialRequestChannel(ctx context.Context) string {
	channel, _ := ctx.Value(credentialRequestChannel{}).(string)
	return channel
}

func AllowsCredentialChannel(ctx context.Context, allowed string) bool {
	switch allowed {
	case CredentialChannelBoth:
		return true
	case CredentialChannelMCP, CredentialChannelREST:
		return allowed == CredentialRequestChannel(ctx)
	default:
		return false
	}
}

type RuntimeCredentialChange struct {
	Tenant, AgentID         string
	RequestID               string
	OwnerCredential         string `json:"-"`
	NewCredential           string `json:"-"`
	Lifetime, Grace         time.Duration
	Label, TokenID, Channel string
	Project                 string
	PermissionPolicy        string
}

type RuntimeCredentialMetadata struct {
	Actor             RuntimeActor
	TokenID           string
	Generation        int64
	Expires           time.Time
	PreviousExpiresAt *time.Time
}

// AgentCredentialRecord deliberately omits both the bearer and its digest.
type AgentCredentialRecord struct {
	TokenID     string                 `json:"token_id"`
	Generation  int64                  `json:"generation"`
	Label       string                 `json:"label"`
	Channel     string                 `json:"channel"`
	Project     string                 `json:"project,omitempty"`
	Permissions []CredentialPermission `json:"permissions,omitempty"`
	Independent bool                   `json:"independent"`
	Expires     time.Time              `json:"expires_at"`
	Revoked     *time.Time             `json:"revoked_at,omitempty"`
	LastUsed    *time.Time             `json:"last_used_at,omitempty"`
	State       string                 `json:"state"`
}

type AgentProjectGrant struct {
	Project  string `json:"project"`
	Scope    string `json:"scope"`
	Reviewer bool   `json:"reviewer"`
	Enabled  bool   `json:"enabled"`
	Primary  bool   `json:"primary"`
	Version  int64  `json:"version"`
}

// CredentialState compares expiry with the database's authorization clock.
func (r *AgentCredentialRecord) SetState(now time.Time) {
	switch {
	case r.Revoked != nil:
		r.State = "revoked"
	case !r.Expires.After(now):
		r.State = "expired"
	default:
		r.State = "active"
	}
}
