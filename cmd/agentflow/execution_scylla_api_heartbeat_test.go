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

type scyllaHeartbeatQueryError struct {
	error
	potentiallyExecuted bool
}

func (e scyllaHeartbeatQueryError) Unwrap() error { return e.error }

func (e scyllaHeartbeatQueryError) PotentiallyExecuted() bool { return e.potentiallyExecuted }

func TestScyllaAPIHeartbeatRetriesUnexecutedReplicaAbortWithoutRestoringReadiness(t *testing.T) {
	cause := errors.New("abort requested")
	aborted := fmt.Errorf("heartbeat: %w", scyllaHeartbeatQueryError{error: cause})
	for _, err := range []error{
		cause,
		scyllaHeartbeatQueryError{error: cause, potentiallyExecuted: true},
		scyllaHeartbeatQueryError{error: errors.New("abort requested for another operation")},
		scyllaHeartbeatQueryError{error: runstore.ErrRunLeaseLost},
	} {
		if scyllaAPIHeartbeatTransient(err) {
			t.Fatalf("unexpected retry for %v", err)
		}
	}
	if !scyllaAPIHeartbeatTransient(aborted) {
		t.Fatal("unexecuted replica abort must retry")
	}

	var heartbeat scyllaAPIHeartbeat
	previous := time.Now()
	heartbeat.confirmed.Store(&previous)
	if err := heartbeat.renew(t.Context(), func(context.Context) error { return aborted }, func(context.Context) error {
		t.Fatal("an aborted heartbeat cannot begin runtime reauthorization")
		return nil
	}); !errors.Is(err, cause) || heartbeat.ready() {
		t.Fatalf("aborted heartbeat left readiness open: ready=%t err=%v", heartbeat.ready(), err)
	}
	checks := 0
	if err := heartbeat.renew(t.Context(), func(context.Context) error { return nil }, func(context.Context) error {
		checks++
		if heartbeat.ready() {
			t.Fatal("a heartbeat write alone reopened readiness before authorization")
		}
		return nil
	}); err != nil || checks != 1 || !heartbeat.ready() {
		t.Fatalf("fresh heartbeat and runtime authorization did not recover readiness: ready=%t checks=%d err=%v",
			heartbeat.ready(), checks, err)
	}
}
