// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/binary"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runnerstore"
)

func setPresenceCell(row ScyllaMySQLReverseNativeRow, name string, data []byte) {
	row.Cells[slices.Index(row.Columns, strconv.Quote(name))] = data
}

func presenceMS(n int64) []byte { return binary.BigEndian.AppendUint64(nil, uint64(n)) }

func presenceFixture(t *testing.T) (*scyllaRecommissionBaseline, ScyllaMySQLReverseNativeRow, ScyllaMySQLReverseNativeRow) {
	t.Helper()
	b, err := newScyllaRecommissionBaseline()
	if err != nil {
		t.Fatal(err)
	}
	columns := b.shapes[runnerRegistryTable].columns
	before := ScyllaMySQLReverseNativeRow{Table: runnerRegistryTable, Columns: columns, Cells: make([][]byte, len(columns))}
	profile := domain.Runner{ID: "bound", OwnerUserID: 7, OS: "darwin", Arch: "arm64", MaxConcurrency: 1, RunLimit: 1,
		NativeSandboxAvailable: true, RunnerVersion: domain.RunnerVersionRecoverableWorkspaceCleanup,
		Runtimes: []domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal}}}
	raw, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{
		"runner_id": []byte(profile.ID), "owner_user_id": presenceMS(profile.OwnerUserID),
		"runner_state": []byte(runnerRegistryActive), "runner_status": []byte(domain.RunnerStatusOnline),
		"row_version": presenceMS(3), "operation_id": {6: 0x40, 8: 0x80, 15: 1},
		"session_hash": []byte(strings.Repeat("a", 64)), "session_generation": presenceMS(1),
		"session_expires_ms": presenceMS(5000), "last_seen_ms": presenceMS(1000), "created_ms": presenceMS(900),
		"updated_ms": presenceMS(1100), "cleanup_pending": {0}, "profile": raw, "shares": []byte(`["project"]`),
	} {
		setPresenceCell(before, name, data)
	}
	if err := b.capture(executionstorage.ScyllaMySQLNativeRow(before)); err != nil {
		t.Fatal(err)
	}
	b.sealed = true
	after := cloneRecommissionRow(before)
	profile.RunnerVersion = domain.RunnerVersionBoundScriptRework
	profile.Runtimes = runnerstore.NormalizeRuntimes([]domain.RunnerRuntime{
		{Provider: "mock", BinaryPath: "(builtin)", Status: domain.RuntimeStatusOnline, Capabilities: []string{"non_interactive"}},
		{Provider: "terminal", BinaryPath: "(builtin)", Status: domain.RuntimeStatusOnline, Capabilities: []string{"terminal"}},
	}, profile.Runtimes)
	raw, err = json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	setPresenceCell(after, "profile", raw)
	setPresenceCell(after, "row_version", presenceMS(4))
	after.cell("operation_id")[15] = 2
	setPresenceCell(after, "last_seen_ms", presenceMS(2000))
	setPresenceCell(after, "updated_ms", presenceMS(2000))
	setPresenceCell(after, "session_expires_ms", presenceMS(2000+(30*24*time.Hour).Milliseconds()))
	return b, before, after
}

func TestRecommissionWorkloadPresenceTransitions(t *testing.T) {
	_, before, online := presenceFixture(t)
	if !validRecommissionPresence(before, online, "queued", 3000) || !validRecommissionPresence(before, online, "succeeded", 3000) {
		t.Fatal("rejected authenticated online heartbeat")
	}
	offline := cloneRecommissionRow(online)
	setPresenceCell(offline, "runner_status", []byte(domain.RunnerStatusOffline))
	setPresenceCell(offline, "updated_ms", presenceMS(2400))
	if validRecommissionPresence(before, offline, "succeeded", 3000) {
		t.Fatal("one write cannot both renew and log out")
	}
	setPresenceCell(offline, "row_version", presenceMS(5))
	if !validRecommissionPresence(before, offline, "succeeded", 3000) || validRecommissionPresence(before, offline, "queued", 3000) {
		t.Fatal("unexpected post-heartbeat offline status")
	}
	if expiry := online.number("session_expires_ms"); validRecommissionPresence(before, online, "queued", expiry) ||
		!validRecommissionPresence(before, offline, "succeeded", expiry) {
		t.Fatal("expiry changed settled evidence or admitted a queued Run")
	}
	direct := cloneRecommissionRow(before)
	setPresenceCell(direct, "runner_status", []byte(domain.RunnerStatusOffline))
	setPresenceCell(direct, "updated_ms", presenceMS(2400))
	setPresenceCell(direct, "row_version", presenceMS(4))
	direct.cell("operation_id")[15] = 2
	if !validRecommissionPresence(before, direct, "succeeded", 3000) {
		t.Fatal("rejected authenticated offline-only write")
	}
	disconnected := cloneRecommissionRow(before)
	setPresenceCell(disconnected, "runner_status", []byte(domain.RunnerStatusOffline))
	if !validRecommissionPresence(disconnected, online, "queued", 3000) ||
		!validRecommissionPresence(disconnected, offline, "succeeded", 3000) ||
		validRecommissionPresence(disconnected, direct, "succeeded", 3000) {
		t.Fatal("a disconnected archive requires an actual renewal before reusing the Runner")
	}
	setPresenceCell(disconnected, "session_expires_ms", presenceMS(1999))
	if validRecommissionPresence(disconnected, online, "queued", 3000) {
		t.Fatal("a disconnected archive cannot revive an expired session")
	}
	for name, data := range map[string][]byte{
		"runner_id": []byte("other"), "runner_state": []byte(runnerRegistryRevoked), "runner_status": []byte("busy"),
		"owner_user_id": presenceMS(8), "shares": []byte("[]"), "session_hash": []byte(strings.Repeat("b", 64)),
		"session_generation": presenceMS(2), "created_ms": presenceMS(901), "cleanup_pending": {1}, "worker_claim_guard": {},
		"operation_id": before.cell("operation_id"), "row_version": before.cell("row_version"), "last_seen_ms": presenceMS(999),
		"updated_ms": presenceMS(1000), "session_expires_ms": presenceMS(online.number("session_expires_ms") + 1),
	} {
		changed := cloneRecommissionRow(online)
		setPresenceCell(changed, name, data)
		if validRecommissionPresence(before, changed, "succeeded", 3000) {
			t.Fatalf("accepted invalid %s", name)
		}
	}
	if validRecommissionPresence(before, online, "succeeded", 1999) {
		t.Fatal("accepted future heartbeat")
	}
	setPresenceCell(before, "session_expires_ms", presenceMS(1999))
	if validRecommissionPresence(before, online, "succeeded", 3000) {
		t.Fatal("renewed an expired archived session in one write")
	}
	setPresenceCell(online, "row_version", presenceMS(5))
	if !validRecommissionPresence(before, online, "queued", 3000) {
		t.Fatal("rejected the second renewal after the original expiry")
	}
}

func TestRecommissionWorkloadPresenceProfile(t *testing.T) {
	_, before, online := presenceFixture(t)
	for name, change := range map[string]func(*domain.Runner){
		"identity":          func(r *domain.Runner) { r.ID = "other" },
		"owner":             func(r *domain.Runner) { r.OwnerUserID++ },
		"OS":                func(r *domain.Runner) { r.OS = "linux" },
		"run limit":         func(r *domain.Runner) { r.RunLimit++ },
		"privileged":        func(r *domain.Runner) { r.AllowPrivilegedSandbox = true },
		"version rollback":  func(r *domain.Runner) { r.RunnerVersion = domain.RunnerVersionBoundWorkspaceIdentity },
		"native capability": func(r *domain.Runner) { r.NativeSandboxAvailable = false },
		"terminal":          func(r *domain.Runner) { r.Runtimes[1].Status = domain.RuntimeStatusOffline },
		"auth mode":         func(r *domain.Runner) { r.Runtimes[1].AuthMode = domain.RuntimeAuthPersonal },
		"duplicate runtime": func(r *domain.Runner) { r.Runtimes = append(r.Runtimes, r.Runtimes[1]) },
	} {
		var runner domain.Runner
		if err := json.Unmarshal(online.cell("profile"), &runner); err != nil {
			t.Fatal(err)
		}
		change(&runner)
		raw, err := json.Marshal(runner)
		if err != nil {
			t.Fatal(err)
		}
		changed := cloneRecommissionRow(online)
		setPresenceCell(changed, "profile", raw)
		if validRecommissionPresence(before, changed, "succeeded", 3000) {
			t.Fatalf("accepted modified %s", name)
		}
	}
}

func TestRecommissionWorkloadPresenceScanScope(t *testing.T) {
	b, before, online := presenceFixture(t)
	if _, err := b.scan().match(runnerRegistryTable, online.Columns, recommissionCells(online)); err == nil {
		t.Fatal("unscoped scan allowed presence changes")
	}
	var delta scyllaRecommissionWorkloadRows
	scan := b.scan()
	if err := delta.capture(scan, runnerRegistryTable, online.Columns, recommissionCells(online)); err != nil || scan.finish() != nil || delta.runnerAfter == nil {
		t.Fatalf("failed to capture the bound presence: %v", err)
	}
	if _, err := b.scan().match(runnerRegistryTable, before.Columns, recommissionCells(before)); err != nil {
		t.Fatal("capture modified the archive")
	}
	if err := b.scan().finish(); err == nil {
		t.Fatal("missing Runner was accepted")
	}
	other := cloneRecommissionRow(online)
	setPresenceCell(other, "runner_id", []byte("other"))
	if err := delta.capture(b.scan(), runnerRegistryTable, other.Columns, recommissionCells(other)); err == nil {
		t.Fatal("added Runner was accepted")
	}
	another := cloneRecommissionRow(before)
	setPresenceCell(another, "runner_id", []byte("other"))
	key, err := b.coordinate(runnerRegistryTable, another.Columns, recommissionCells(another))
	if err != nil {
		t.Fatal(err)
	}
	b.rows[key] = another
	if err := delta.capture(b.scan(), runnerRegistryTable, other.Columns, recommissionCells(other)); err == nil {
		t.Fatal("accepted updates for two archived Runners")
	}
	command := runCommand{run: domain.Run{ExecutionContext: domain.TelemetryContext{ExecutionRunnerID: "other"}}}
	if _, err := (&mySQLScyllaTarget{}).recommissionRunnerPresence(t.Context(), command, before, online); err == nil {
		t.Fatal("accepted presence for a different Run target")
	}
}
