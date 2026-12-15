// SPDX-License-Identifier: GPL-3.0-only

// Package tokenstore defines persistence for execution account API tokens.
package tokenstore

import (
	"context"
	"time"

	"agentflow/internal/domain"
)

type Store interface {
	// APITokens lists one owner's token metadata, including revoked tokens.
	// Implementations return an empty slice for an owner without tokens.
	APITokens(userID int64) []domain.APIToken
	PutAPIToken(token domain.APIToken) error
	// ActiveAPITokenByHash checks expiry and revocation and may update the
	// last-used timestamp. A read failure never authenticates the caller.
	ActiveAPITokenByHash(hash string, now time.Time) (domain.APIToken, bool)
	// RevokeAPIToken revokes a matching owner's token once.
	RevokeAPIToken(id string, userID int64, now time.Time) bool
}

// ActiveTokenLookup preserves the distinction between a missing credential and
// an unavailable identity store. Both outcomes fail to authenticate the caller.
type ActiveTokenLookup interface {
	LookupActiveAPITokenByHash(context.Context, string, time.Time) (domain.APIToken, bool, error)
}
