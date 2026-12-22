// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"slices"

	"agentflow/internal/domain"
)

// During isolated diagnostic runs, join each retry to committed versions by
// operation ID. Never log session hashes, Runner IDs or project IDs.
var traceRunnerAuthority = os.Getenv("MANTIS_SCYLLADB_RUNNER_AUTHORITY_TRACE") == "1"

type runnerAuthorityHeartbeatTraceKey struct{}

func runnerAuthorityHeartbeatTraceContext(ctx context.Context) context.Context {
	if !traceRunnerAuthority {
		return ctx
	}
	return context.WithValue(ctx, runnerAuthorityHeartbeatTraceKey{}, true)
}

func traceRunnerAuthorityCommit(ctx context.Context, current, next runnerRow, recovered bool) {
	if !traceRunnerAuthority {
		return
	}
	heartbeat := ctx.Value(runnerAuthorityHeartbeatTraceKey{}) == true
	slog.Info("ScyllaDB Runner authority commit",
		"kind", runnerAuthorityTraceKind(heartbeat, current, next),
		"previous_version", current.version, "previous_operation", current.operation.String(),
		"version", next.version, "operation", next.operation.String(), "recovered", recovered)
}

func runnerAuthorityTraceKind(heartbeat bool, current, next runnerRow) string {
	if !heartbeat {
		return "other_authority_write"
	}
	if current.state != runnerRegistryActive || current.status != domain.RunnerStatusOnline ||
		current.state != next.state || current.status != next.status || current.ownerID != next.ownerID ||
		current.hash != next.hash || current.sessionGeneration != next.sessionGeneration ||
		current.expiresMS <= 0 || next.expiresMS < current.expiresMS || next.seenMS < current.seenMS ||
		current.cleanupPending != next.cleanupPending || !slices.Equal(current.shares, next.shares) {
		return "heartbeat_authority_change"
	}
	profile, err := json.Marshal(next.profile)
	if err == nil && bytes.Equal(current.rawProfile, profile) {
		return "heartbeat_telemetry_only"
	}
	return "heartbeat_authority_change"
}

func traceRunnerAuthorityRetry(ctx context.Context, opening fixedAdmissionTargetOpening, latest runnerRow) {
	if !traceRunnerAuthority || !fixedAdmissionSubmitDetails(ctx) {
		return
	}
	slog.Info("ScyllaDB Runner authority retry",
		"opening_version", opening.version, "opening_operation", opening.operation.String(),
		"closing_version", latest.version, "closing_operation", latest.operation.String())
}
