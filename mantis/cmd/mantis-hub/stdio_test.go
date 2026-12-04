package main

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"mantis.local/mantis/hub"
)

func TestProxyLeases_PreservesNewLease_WhenHandoffIsReplayed(t *testing.T) {
	state := &proxyLeases{active: time.Now(), leases: make(map[string]proxyLease)}
	state.record("next_task", nil, &mcp.CallToolResult{StructuredContent: map[string]any{"data": hub.Claim{
		TaskDetail: hub.TaskDetail{Task: hub.Task{ID: "task", Project: "project", Attempt: 2}},
		Token:      "current-token",
	}}})

	replayedInput, err := json.Marshal(hub.LeaseInput{Project: "project", TaskID: "task", ClaimToken: "previous-token"})
	if err != nil {
		t.Fatal(err)
	}
	state.record("handoff", replayedInput, &mcp.CallToolResult{})

	if got := state.leases["task"].ClaimToken; got != "current-token" {
		t.Fatalf("renewable task token after replay = %q, want current token", got)
	}
}

func TestProxyLeases_KeepsCurrentAttempt_WhenReplayedHandoffReturnsOlderNext(t *testing.T) {
	state := &proxyLeases{active: time.Now(), leases: make(map[string]proxyLease)}
	state.record("next_task", nil, &mcp.CallToolResult{StructuredContent: map[string]any{"data": hub.Claim{
		TaskDetail: hub.TaskDetail{Task: hub.Task{ID: "next", Project: "project", Attempt: 2}},
		Token:      "current-token",
	}}})

	replayedInput, err := json.Marshal(hub.LeaseInput{Project: "project", TaskID: "previous", ClaimToken: "previous-token"})
	if err != nil {
		t.Fatal(err)
	}
	state.record("handoff", replayedInput, &mcp.CallToolResult{StructuredContent: map[string]any{"data": hub.HandoffResult{
		Next: &hub.Claim{
			TaskDetail: hub.TaskDetail{Task: hub.Task{ID: "next", Project: "project", Attempt: 1}},
			Token:      "expired-token",
		},
	}}})

	if got := state.leases["next"].ClaimToken; got != "current-token" {
		t.Fatalf("renewable task token after replay = %q, want current token", got)
	}
}

func TestProxyLeases_RenewsForTwoHoursAndStopsAfterIdle_WhenUsingDefaultHeartbeat(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		state := &proxyLeases{active: time.Now(), leases: make(map[string]proxyLease)}
		state.record("next_task", nil, &mcp.CallToolResult{StructuredContent: map[string]any{"data": hub.Claim{
			TaskDetail: hub.TaskDetail{Task: hub.Task{ID: "task", Project: "project", Attempt: 1}},
			Token:      "lease-token",
		}}})
		expires := time.Now().Add(hub.DefaultLease)
		var ticks atomic.Int32
		done := make(chan struct{})
		go func() {
			defer close(done)
			state.renewPeriodically(ctx, stdioHeartbeatInterval, func(_ context.Context, lease hub.LeaseInput) error {
				now := time.Now()
				if !now.Before(expires) || lease.ClaimToken != "lease-token" {
					return &hub.Fault{Code: "LEASE_LOST"}
				}
				expires = now.Add(hub.DefaultLease)
				ticks.Add(1)
				return nil
			})
		}()
		synctest.Wait() // Wait for the ticker to start before advancing the simulated clock.
		for step := 1; step <= 12; step++ {
			time.Sleep(10 * time.Minute)
			synctest.Wait()
			if got := int(ticks.Load()); got != step {
				t.Fatalf("active session at minute %d sent %d heartbeats, want %d", step*10, got, step)
			}
			if step%4 == 0 {
				state.record("list_tasks", nil, &mcp.CallToolResult{})
			}
		}
		time.Sleep(60 * time.Minute)
		synctest.Wait()
		if got := ticks.Load(); got != 17 {
			t.Fatalf("heartbeats after inactivity = %d, want 17 (12 active plus 5 before the idle cutoff)", got)
		}
		time.Sleep(30 * time.Minute)
		synctest.Wait()
		cancel()
		<-done
		if time.Now().Before(expires) {
			t.Fatal("idle session kept its lease past expiration")
		}
	})
}

// TestProxyLeases_UsesResumedGeneration proves stale replay cannot erase a
// recovered lease that retained the original attempt number.
func TestProxyLeases_UsesResumedGeneration(t *testing.T) {
	state := &proxyLeases{active: time.Now(), leases: make(map[string]proxyLease)}
	initial := hub.Claim{TaskDetail: hub.TaskDetail{Task: hub.Task{
		ID: "task", Project: "project", Attempt: 1, LeaseGeneration: 1,
	}}, Token: "initial-token"}
	state.record("claim_task", nil, &mcp.CallToolResult{StructuredContent: map[string]any{"data": initial}})
	resumed := initial
	resumed.LeaseGeneration++
	resumed.Token = "recovered-token"
	state.record("resume_task", nil, &mcp.CallToolResult{StructuredContent: map[string]any{"data": resumed}})
	state.record("claim_task", nil, &mcp.CallToolResult{StructuredContent: map[string]any{"data": initial}})

	old, err := json.Marshal(hub.LeaseInput{Project: "project", TaskID: "task", ClaimToken: initial.Token, LeaseGeneration: 1})
	if err != nil {
		t.Fatal(err)
	}
	state.record("release_task", old, &mcp.CallToolResult{})
	if lease := state.leases["task"]; lease.ClaimToken != resumed.Token || lease.LeaseGeneration != 2 || lease.attempt != 1 {
		t.Fatal("proxy retained a stale lease or lost the recovered lease")
	}
}
