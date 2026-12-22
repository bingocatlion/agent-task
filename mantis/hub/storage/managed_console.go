// SPDX-License-Identifier: GPL-3.0-only
package storage

import (
	"context"
	"time"
)

type ManagedConsoleSession struct {
	ID        string    `json:"id"`
	Project   string    `json:"project"`
	SessionID string    `json:"session_id"`
	StartedAt time.Time `json:"started_at"`
	ExpiresAt time.Time `json:"expires_at"`
	State     string    `json:"state"`
}

type ManagedConsoleIssue struct {
	Session ManagedConsoleSession `json:"session"`
	Token   string                `json:"token,omitempty"`
}

type ManagedConsoleAccess struct {
	ProjectKey
	AccountID  int64
	SponsorID  string
	Credential string
}

type ManagedConsoleIssuance struct {
	ManagedConsoleAccess
	RequestID string
	Group     string
}

type RuntimeManagedConsoles interface {
	CheckManagedConsoleBridge(ctx context.Context, key string) error
	IssueRuntimeManagedConsole(context.Context, ManagedConsoleIssuance) (ManagedConsoleIssue, error)
	ListRuntimeManagedConsoles(ctx context.Context, in ManagedConsoleAccess, after string, limit int) ([]ManagedConsoleSession, error)
	RevokeRuntimeManagedConsole(ctx context.Context, in ManagedConsoleAccess, id string) (ManagedConsoleSession, error)
}
