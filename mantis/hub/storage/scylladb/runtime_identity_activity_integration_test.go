//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

// TestLiveScyllaTenantRecoversIdentityAfterHeadAdvances exercises native publication and two CQL sessions.
func TestLiveScyllaTenantRecoversIdentityAfterHeadAdvances(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	before, err := faults.readHead(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	faults.failBefore = context.DeadlineExceeded
	if report, err := writer.ReportRuntimeIdentity(ctx, project.Tenant, testAgentBearer, storage.RuntimePresence{}); err != nil || report.Actor.ID != "agent" {
		t.Fatalf("optional activity blocked identity: %v", err)
	}
	if after, err := faults.readHead(ctx, project.Tenant); err != nil || !sameTenantHeadPosition(after, before) {
		t.Fatalf("reading identity republished the missing activity: %v", err)
	}

	tasks, err := writer.CreateRuntimeTasks(ctx, taskBatch(project, testOwnerBearer, "create-identity-task"))
	if err != nil || len(tasks) != 1 {
		t.Fatalf("could not set up identity task: %v", err)
	}
	var peerHead tenantHead
	faults.interruptResult = func() error {
		claim, err := peer.Claim(ctx, storage.TaskClaimCommand{
			ProjectKey: project, TaskID: tasks[0].ID, Credential: testAgentBearer, RequestID: "claim-identity-task",
		})
		if err != nil || claim == nil {
			t.Fatalf("peer failed to advance the head by claiming a task: %v", err)
		}
		peerHead, err = faults.readHead(ctx, project.Tenant)
		if err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	original := storage.RuntimePresence{Machine: "fixture-machine", Model: "fixture-model"}
	report, err := writer.ReportRuntimeIdentity(ctx, project.Tenant, testAgentBearer, original)
	if err != nil || report.Actor.ID != "agent" || len(report.ActiveClaims) != 1 || report.ActiveClaims[0].TaskID != tasks[0].ID {
		t.Fatalf("confirmed presence did not return the peer's current claim: %+v (%v)", report, err)
	}
	if after, err := faults.readHead(ctx, project.Tenant); err != nil || !sameTenantHeadPosition(after, peerHead) {
		t.Fatalf("reconciliation created another root: %v", err)
	}

	newer := storage.RuntimePresence{Machine: "fixture-newer-machine"}
	faults.interruptResult = func() error {
		if _, err := peer.ReportRuntimeIdentity(ctx, project.Tenant, testAgentBearer, newer); err != nil {
			t.Fatal(err)
		}
		return context.DeadlineExceeded
	}
	report, err = writer.ReportRuntimeIdentity(ctx, project.Tenant, testAgentBearer, storage.RuntimePresence{Machine: "fixture-earlier-machine"})
	if !errors.Is(err, ErrCommitUnknown) || report.Actor.ID != "" {
		t.Fatalf("superseded metadata was acknowledged: %v", err)
	}
	agents, err := peer.ListRuntimeAgents(ctx, project, testOwnerBearer)
	if err != nil || len(agents) != 1 || agents[0].Machine != newer.Machine || agents[0].Model != original.Model {
		t.Fatalf("reconciliation overwrote the newer assignment or unrelated field: %+v (%v)", agents, err)
	}
}

// TestLiveScyllaTenantDeniesIdentityAfterRevocation checks both recovery paths against current authority.
func TestLiveScyllaTenantDeniesIdentityAfterRevocation(t *testing.T) {
	faults, writer, peer := liveRuntimeRaceStores(t)
	project, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	for _, scenario := range []struct {
		name     string
		presence storage.RuntimePresence
	}{
		{name: "activity"},
		{name: "presence", presence: storage.RuntimePresence{Model: "fixture-revoked-model"}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			change := storage.RuntimeCredentialChange{
				Tenant: project.Tenant, AgentID: "agent", OwnerCredential: testOwnerBearer,
				NewCredential: "fixture-identity-revocation-" + scenario.name,
				Channel:       storage.CredentialChannelBoth, Lifetime: time.Hour,
			}
			issued, err := writer.IssueRuntimeCredential(ctx, change)
			if err != nil {
				t.Fatal(err)
			}
			change.TokenID = issued.TokenID
			faults.interruptResult = func() error {
				if err := peer.RevokeRuntimeCredential(ctx, change); err != nil {
					t.Fatal(err)
				}
				return context.DeadlineExceeded
			}
			report, err := writer.ReportRuntimeIdentity(ctx, project.Tenant, issued.Token, scenario.presence)
			assertRuntimeFault(t, err, "UNAUTHORIZED")
			if report.Actor.ID != "" || len(report.ActiveClaims) != 0 {
				t.Fatal("revoked credential received identity data")
			}
		})
	}
}
