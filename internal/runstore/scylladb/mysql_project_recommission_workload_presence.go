// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"
)

// The only mutable registration is the one addressed by the independently
// pinned Run. Its session index, inventory, shares and guards stay sealed.
func (target *mySQLScyllaTarget) recommissionRunnerPresence(ctx context.Context, command runCommand,
	archived, current ScyllaMySQLReverseNativeRow,
) (domain.Runner, error) {
	var zero domain.Runner
	id := command.run.ExecutionContext.ExecutionRunnerID
	if archived.text("runner_id") != id || current.text("runner_id") != id {
		return zero, errors.New("ScyllaDB recommissioned workload changed an unrelated Runner")
	}
	keyspace := target.candidate.Administrator.Keyspace
	runners := RunnersRepo{session: target.runs.session, registry: qualifiedTable(keyspace, runnerRegistryTable),
		sessions: qualifiedTable(keyspace, runnerSessionTable)}
	live, err := runners.readRunnerRecord(ctx, id, true, true)
	if err != nil {
		return zero, err
	}
	if live.state != runnerRegistryActive || live.cleanupPending || len(live.workerClaim) != 0 ||
		live.hash != archived.text("session_hash") || live.sessionGeneration != archived.number("session_generation") ||
		live.ownerID != archived.number("owner_user_id") || live.createdMS != archived.number("created_ms") ||
		!bytes.Equal(live.rawShares, archived.cell("shares")) || !bytes.Equal(live.rawProfile, current.cell("profile")) ||
		live.status != current.text("runner_status") || live.version != current.number("row_version") ||
		!bytes.Equal(live.operation[:], current.cell("operation_id")) || live.seenMS != current.number("last_seen_ms") ||
		live.updatedMS != current.number("updated_ms") || live.expiresMS != current.number("session_expires_ms") ||
		!validRecommissionPresence(archived, current, command.run.Status, live.serverMS) {
		return zero, errors.New("ScyllaDB recommissioned Runner presence differs from its archived authority or serial read")
	}
	owner, generation, err := runners.readSessionCandidate(ctx, live.hash)
	if err != nil || owner != id || generation != live.sessionGeneration {
		return zero, errors.New("ScyllaDB recommissioned Runner presence requires its original session binding")
	}
	return live.runner(), nil
}

func validRecommissionPresence(before, after ScyllaMySQLReverseNativeRow, runStatus string, serverMS int64) bool {
	if before.Table != runnerRegistryTable || after.Table != before.Table || !slices.Equal(before.Columns, after.Columns) ||
		len(before.Cells) != len(before.Columns) || len(after.Cells) != len(after.Columns) {
		return false
	}
	for i, name := range before.Columns {
		switch name {
		case `"runner_status"`, `"row_version"`, `"operation_id"`, `"last_seen_ms"`, `"updated_ms"`, `"session_expires_ms"`, `"profile"`:
		default:
			a, b := before.Cells[i], after.Cells[i]
			if (a == nil) != (b == nil) || !bytes.Equal(a, b) {
				return false
			}
		}
	}
	status := after.text("runner_status")
	wasOffline := before.text("runner_status") == domain.RunnerStatusOffline
	offline := status == domain.RunnerStatusOffline
	op := after.cell("operation_id")
	if before.number("row_version") <= 0 || after.number("row_version") <= before.number("row_version") {
		return false
	}
	changes := after.number("row_version") - before.number("row_version")
	seen, updated, expires := after.number("last_seen_ms"), after.number("updated_ms"), after.number("session_expires_ms")
	oldSeen, oldUpdated, oldExpiry := before.number("last_seen_ms"), before.number("updated_ms"), before.number("session_expires_ms")
	if before.text("runner_status") != domain.RunnerStatusOnline && !wasOffline || status != domain.RunnerStatusOnline && !offline ||
		runStatus != "succeeded" && (runStatus != "queued" || offline || expires != 0 && expires <= serverMS) ||
		len(op) != 16 || op[6]>>4 != 4 || op[8]>>6 != 2 || bytes.Equal(op, before.cell("operation_id")) ||
		seen < oldSeen || updated < max(oldUpdated, seen) || updated > serverMS || expires < oldExpiry ||
		expires != 0 && updated >= expires {
		return false
	}
	// MarkRunnerOfflineForSession changes neither the last heartbeat nor its
	// profile/expiry. An offline row with only one write cannot hide a refresh.
	if offline && changes == 1 {
		return !wasOffline && seen == oldSeen && expires == oldExpiry && bytes.Equal(before.cell("profile"), after.cell("profile"))
	}
	if wasOffline && seen < oldUpdated || !offline && updated != max(oldUpdated, seen) {
		return false
	}
	// Mirror the HTTP heartbeat's runnerSessionTTL and heartbeat's max with
	// the existing deadline. Each renewal must be reachable before expiry.
	const ttlMS = int64(30 * 24 * time.Hour / time.Millisecond)
	heartbeats := changes
	if offline {
		heartbeats--
	}
	if seen <= 0 || seen > math.MaxInt64-ttlMS || expires != max(oldExpiry, seen+ttlMS) ||
		oldExpiry > 0 && seen >= oldExpiry && (seen-oldExpiry)/(ttlMS-1) >= heartbeats-1 {
		return false
	}
	var original, observed domain.Runner
	if json.Unmarshal(before.cell("profile"), &original) != nil || json.Unmarshal(after.cell("profile"), &observed) != nil ||
		!matchesRecommissionEvidence(before.cell("profile"), &original) ||
		!recommissionRunnerVersionAtLeast(observed.RunnerVersion, original.RunnerVersion) ||
		!observed.NativeSandboxAvailable || !workerClaimTerminalOnline(observed) || !observed.SupportsBoundWorkspaceIdentity() {
		return false
	}
	providers := make(map[string]bool)
	for _, runtime := range observed.Runtimes {
		name := strings.ToLower(runtime.Provider)
		if name == "" || strings.TrimSpace(name) != name || providers[name] || runtime.Status != domain.RuntimeStatusOnline &&
			runtime.Status != domain.RuntimeStatusOffline && runtime.Status != domain.RuntimeStatusDisabled {
			return false
		}
		providers[name] = true
	}
	original.Runtimes = runnerstore.NormalizeRuntimes(observed.Runtimes, original.Runtimes)
	original.RunnerVersion, original.NativeSandboxAvailable = observed.RunnerVersion, observed.NativeSandboxAvailable
	return matchesRecommissionEvidence(after.cell("profile"), &original)
}

func recommissionRunnerVersionAtLeast(current, original string) bool {
	parse := func(version string) ([]uint64, bool) {
		parts := strings.Split(strings.TrimPrefix(version, "v"), ".")
		if len(parts) != 3 {
			return nil, false
		}
		parsed := make([]uint64, 3)
		for i, part := range parts {
			value, err := strconv.ParseUint(part, 10, 32)
			if err != nil {
				return nil, false
			}
			parsed[i] = value
		}
		return parsed, true
	}
	a, ok := parse(current)
	b, valid := parse(original)
	return ok && valid && slices.Compare(a, b) >= 0
}
