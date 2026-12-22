// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"testing"

	"agentflow/internal/domain"
)

func TestRunnerAuthorityTraceKind(t *testing.T) {
	profile := domain.Runner{ID: "runner", NativeSandboxAvailable: true}
	raw, err := json.Marshal(profile)
	if err != nil {
		t.Fatal(err)
	}
	before := runnerRow{state: runnerRegistryActive, status: domain.RunnerStatusOnline,
		ownerID: 1, sessionGeneration: 1, expiresMS: 100, seenMS: 10, profile: profile, rawProfile: raw}
	after := before
	after.version++
	after.seenMS++
	after.expiresMS++
	if got := runnerAuthorityTraceKind(false, before, after); got != "other_authority_write" {
		t.Fatalf("non-heartbeat write classified as %q", got)
	}
	if got := runnerAuthorityTraceKind(true, before, after); got != "heartbeat_telemetry_only" {
		t.Fatalf("pure heartbeat classified as %q", got)
	}
	after.profile.NativeSandboxAvailable = false
	if got := runnerAuthorityTraceKind(true, before, after); got != "heartbeat_authority_change" {
		t.Fatalf("capability transition classified as %q", got)
	}
	after = before
	after.status = domain.RunnerStatusOffline
	if got := runnerAuthorityTraceKind(true, before, after); got != "heartbeat_authority_change" {
		t.Fatalf("status transition classified as %q", got)
	}
}
