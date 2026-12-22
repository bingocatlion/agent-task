// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaAPIHeartbeatRecoversOnlyWithFreshRuntimeAuthority(t *testing.T) {
	var heartbeat scyllaAPIHeartbeat
	assertReady := func(want bool) {
		t.Helper()
		if heartbeat.ready() != want {
			t.Fatalf("heartbeat readiness = %t, want %t", heartbeat.ready(), want)
		}
	}
	assertReady(false)
	first := time.Now()
	heartbeat.confirmed.Store(&first)
	assertReady(true)
	unavailable := fmt.Errorf("fixture heartbeat: %w", &gocql.RequestErrUnavailable{
		Consistency: gocql.LocalQuorum, Required: 2, Alive: 1,
	})
	if !scyllaAPIHeartbeatTransient(unavailable) || scyllaAPIHeartbeatTransient(runstore.ErrRunLeaseLost) {
		t.Fatal("quorum unavailability and semantic lease loss must take separate paths")
	}
	blockedPublish := func(context.Context) error { return unavailable }
	unexpectedCheck := func(context.Context) error {
		t.Fatal("runtime authority was checked before a fresh heartbeat was confirmed")
		return nil
	}
	if err := heartbeat.renew(t.Context(), blockedPublish, unexpectedCheck); !errors.Is(err, unavailable) {
		t.Fatalf("lost heartbeat returned %v", err)
	}
	assertReady(false)

	publish := func(context.Context) error { return nil }
	if err := heartbeat.renew(t.Context(), publish, func(context.Context) error {
		assertReady(false)
		return runstore.ErrRunLeaseLost
	}); !errors.Is(err, runstore.ErrRunLeaseLost) {
		t.Fatalf("invalid runtime authority returned %v", err)
	}
	assertReady(false)
	checkRuntime := func(context.Context) error {
		assertReady(false)
		return nil
	}
	if err := heartbeat.renew(t.Context(), publish, checkRuntime); err != nil {
		t.Fatal(err)
	}
	assertReady(true)
	if err := heartbeat.renew(t.Context(), publish, unexpectedCheck); err != nil {
		t.Fatal(err)
	}
	assertReady(true)

	expired := time.Now().Add(-scyllaAPIHeartbeatTTL)
	heartbeat.confirmed.Store(&expired)
	assertReady(false)
	if err := heartbeat.renew(t.Context(), publish, checkRuntime); err != nil {
		t.Fatal(err)
	}
	assertReady(true)
}

func TestScyllaAPIHeartbeatDoesNotReopenOnCancelledAttempt(t *testing.T) {
	var heartbeat scyllaAPIHeartbeat
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err := heartbeat.renew(ctx, func(context.Context) error { return nil }, func(context.Context) error {
		cancel()
		return nil
	})
	if !errors.Is(err, context.Canceled) || heartbeat.ready() {
		t.Fatalf("cancelled heartbeat reopened the API: ready=%t error=%v", heartbeat.ready(), err)
	}
}
