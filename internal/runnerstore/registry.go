// SPDX-License-Identifier: GPL-3.0-only

// Package runnerstore defines persistence for execution Runner identities.
package runnerstore

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"agentflow/internal/domain"
)

var (
	ErrNotFound             = errors.New("runner not found")
	ErrRegistrationConflict = errors.New("runner ID or session is already registered")
)

type Registry interface {
	Runner(id string) (domain.Runner, bool)
	// RegisterRunner inserts a new machine or renews a session only within the
	// machine's current owner scope.
	RegisterRunner(runner domain.Runner, renew bool) error
	RunnerSessionByHash(hash string) (domain.Runner, bool)
	RunnerHeartbeat(id string, runtimes []domain.RunnerRuntime, version string, nativeSandboxAvailable bool, now, sessionExpiresAt time.Time) error
	MarkOfflineRunners(threshold time.Duration, now time.Time)
	// MarkRunnerOffline preserves the registration, session and preferences.
	MarkRunnerOffline(id string, now time.Time) error
	// DeregisterRunner clears the registration and associated preferences and
	// schedules cancellation of queued work. Active work stays subject to its
	// original lease.
	DeregisterRunner(id string, now time.Time) error
}

// OwnedRunLimitWriter changes a Runner's admission limit only if the actor
// still owns its current registration at the time of the write. Zero means
// unlimited.
type OwnedRunLimitWriter interface {
	SetOwnedRunnerRunLimit(ctx context.Context, runnerID string, ownerID int64, limit int) error
}

// OwnedPrivilegedSandboxWriter compares ownership with the current Runner
// binding when changing its sandbox settings.
type OwnedPrivilegedSandboxWriter interface {
	SetRunnerPrivilegedSandbox(ctx context.Context, runnerID string, ownerID int64, allowed bool) error
}

// SessionControls rechecks the authenticated token against current registry
// authority within each daemon mutation.
type SessionControls interface {
	RunnerHeartbeatForSession(id, hash string, runtimes []domain.RunnerRuntime, version string, nativeSandboxAvailable bool, now, sessionExpiresAt time.Time) error
	MarkRunnerOfflineForSession(id, hash string, now time.Time) error
	DeregisterRunnerForSession(id, hash string, now time.Time) error
}

// SessionVerifier rechecks an existing authenticated Runner identity before
// a long poll resumes or the server delivers task data.
type SessionVerifier interface {
	CheckRunnerSession(context.Context, string, string) (bool, error)
}

// NormalizeRuntimes retains server-managed choices when a daemon publishes
// fresh inventory. Providers that cannot log in always use user credentials.
func NormalizeRuntimes(reported, existing []domain.RunnerRuntime) []domain.RunnerRuntime {
	preferences := make(map[string]domain.RunnerRuntime, len(existing))
	for _, runtime := range existing {
		preferences[strings.ToLower(strings.TrimSpace(runtime.Provider))] = runtime
	}
	out := slices.Clone(reported)
	for i := range out {
		provider := strings.TrimSpace(out[i].Provider)
		previous := preferences[strings.ToLower(provider)]
		if previous.Status == domain.RuntimeStatusDisabled {
			out[i].Status = domain.RuntimeStatusDisabled
		}
		switch {
		case domain.IsAgentCLIKind(provider) && !domain.SupportsRunnerLogin(provider):
			out[i].AuthMode = domain.RuntimeAuthPersonal
		case previous.AuthMode == domain.RuntimeAuthLocal || previous.AuthMode == domain.RuntimeAuthPersonal:
			out[i].AuthMode = previous.AuthMode
		case strings.EqualFold(provider, "codebuddy"):
			out[i].AuthMode = domain.RuntimeAuthPersonal
		default:
			out[i].AuthMode = domain.RuntimeAuthLocal
		}
	}
	return out
}
