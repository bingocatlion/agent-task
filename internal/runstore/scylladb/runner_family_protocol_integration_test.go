// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnertaskstore"

	"github.com/gocql/gocql"
)

func verifyFamilyRunnerProtocol(t *testing.T, ctx context.Context, first, second *gocql.Session,
	keyspace string, root domain.Run, child, runnerID string, families runFamilyAuthority,
) {
	t.Helper()
	registry := openTestRunners(t, ctx, first, keyspace)
	other := openTestRunners(t, ctx, second, keyspace)
	until := time.Now().Add(time.Hour)
	runner := domain.Runner{ID: runnerID, Name: "Family Runner", OwnerUserID: root.ExecutionContext.ResponsibleUserID,
		SessionTokenHash: strings.Repeat("a", 64), SessionExpiresAt: &until}
	if err := registry.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	peer := runner
	peer.ID, peer.SessionTokenHash = "different-family-runner", strings.Repeat("b", 64)
	if err := registry.RegisterRunner(peer, false); err != nil {
		t.Fatal(err)
	}
	store, err := OpenRunnerTasksRepo(ctx, first, keyspace, registry)
	if err != nil || !store.FamilyTasksEnabled() {
		t.Fatalf("original Runner queue did not audit the family catalog: %v", err)
	}
	reopened, err := OpenRunnerTasksRepo(ctx, second, keyspace, other)
	if err != nil || !reopened.FamilyTasksEnabled() {
		t.Fatalf("peer did not audit the family catalog: %v", err)
	}
	target := runFamilyTaskNode{RunID: child, NodeID: "session", Attempt: 1}
	candidate, err := families.stageFamilyTask(ctx, root.ID, target, root.OwnerInstanceID, root.Generation)
	if err != nil {
		t.Fatal(err)
	}
	if legacy, err := store.RunnerTaskAvailable(runner.ID, []string{"terminal"}, true); err != nil || legacy {
		t.Fatalf("ordinary poll saw an experimental family offer: %t, %v", legacy, err)
	}
	offer, cursor, err := reopened.OfferFamilyTask(ctx, runner, 0)
	if err != nil || offer.RootID != root.ID || offer.TaskID != candidate.TaskID || offer.Generation != candidate.Generation || cursor < 1 {
		t.Fatalf("authenticated peer did not see the staged task: %+v, %d, %v", offer, cursor, err)
	}
	if offer, _, err := reopened.OfferFamilyTask(ctx, peer, 0); err != nil || offer.TaskID != "" {
		t.Fatalf("the different Runner saw another machine's offer: %+v, %v", offer, err)
	}
	request := runnertaskstore.FamilyClaim{FamilyOffer: offer, Operation: newFixedRunTestOp(t).String()}
	invalid := runner
	invalid.SessionTokenHash = peer.SessionTokenHash
	if _, err := reopened.ClaimFamilyTask(ctx, invalid, request, time.Minute); !errors.Is(err, runnertaskstore.ErrRunnerSessionChanged) {
		t.Fatalf("a noncurrent session claimed the task: %v", err)
	}
	if _, err := reopened.ClaimFamilyTask(ctx, peer, request, time.Minute); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("a different registered Runner claimed the task: %v", err)
	}
	task, err := store.ClaimFamilyTask(ctx, runner, request, time.Minute)
	if err != nil || task.ID != request.TaskID || task.LeaseUntil == nil {
		t.Fatalf("the original authenticated claim failed: %q, %v", task.ID, err)
	}
	retry, err := reopened.ClaimFamilyTask(ctx, runner, request, 2*time.Minute)
	if err != nil || retry.LeaseUntil == nil || !retry.LeaseUntil.Equal(*task.LeaseUntil) || retry.Command != task.Command {
		t.Fatalf("a different API process did not recover the exact claim: %q, %v", retry.ID, err)
	}
	wrong := request
	wrong.Operation = newFixedRunTestOp(t).String()
	if err := reopened.StartFamilyTask(ctx, runner, wrong); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("a different request started the task: %v", err)
	}
	if fresh, _, err := reopened.OfferFamilyTask(ctx, runner, 0); err != nil || fresh.TaskID != "" {
		t.Fatalf("a claimed task remained advertised: %+v, %v", fresh, err)
	}
	events := []domain.RunnerTaskEvent{
		{Seq: 2, Type: "stderr", Data: "second log", Ts: time.Now().UTC()},
		{Seq: 1, Type: "stdout", Data: "first log", Ts: time.Now().UTC()},
	}
	if _, err := reopened.AppendFamilyTaskEvents(ctx, runner, request, events); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("a lease that had not started appended event evidence: %v", err)
	}
	if err := reopened.StartFamilyTask(ctx, runner, request); err != nil {
		t.Fatal(err)
	}
	if count, err := store.AppendFamilyTaskEvents(ctx, runner, request, events); err != nil || count != 2 {
		t.Fatalf("the live attempt failed to append its ordered log: %d, %v", count, err)
	}
	if count, err := reopened.AppendFamilyTaskEvents(ctx, runner, request, events); err != nil || count != 0 {
		t.Fatalf("retry on a different API appended the same log again: %d, %v", count, err)
	}
	replacement := events[0]
	replacement.Data = "replacement log"
	if _, err := reopened.AppendFamilyTaskEvents(ctx, runner, request, []domain.RunnerTaskEvent{replacement}); !errors.Is(err, runnertaskstore.ErrTaskConflict) {
		t.Fatalf("an existing event sequence accepted different content: %v", err)
	}
	page, err := reopened.FamilyTaskEvents(ctx, offer, 0, 1)
	if err != nil || len(page) != 1 || page[0] != events[1] {
		t.Fatalf("the committed logs did not return in order: %+v, %v", page, err)
	}
	page, err = reopened.FamilyTaskEvents(ctx, offer, page[0].Seq, 10)
	if err != nil || len(page) != 1 || page[0] != events[0] {
		t.Fatalf("the log cursor repeated or missed an event: %+v, %v", page, err)
	}
	next, err := store.RenewFamilyTask(ctx, runner, request, *task.LeaseUntil, 2*time.Minute)
	if err != nil || !next.After(*task.LeaseUntil) {
		t.Fatalf("authenticated heartbeat did not extend original lease: %v, %v", next, err)
	}
	if current, err := reopened.ControlFamilyTask(ctx, runner, request); err != nil || current.Status != domain.RunnerTaskRunning ||
		current.LeaseUntil == nil || !current.LeaseUntil.Equal(next) {
		t.Fatalf("control could not read the same live lease: %q, %v", current.ID, err)
	}
	outcome := domain.RunnerTask{Status: domain.RunnerTaskFailed, Result: "original HTTP protocol report", Error: "test failure"}
	if err := reopened.CompleteFamilyTask(ctx, runner, request, outcome); err != nil {
		t.Fatal(err)
	}
	if err := store.CompleteFamilyTask(ctx, runner, request, outcome); err != nil {
		t.Fatalf("exact report replay through different API peer: %v", err)
	}
	if _, err := store.AppendFamilyTaskEvents(ctx, runner, request, []domain.RunnerTaskEvent{{Seq: 3, Type: "stdout", Data: "late", Ts: time.Now().UTC()}}); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("a terminal attempt appended a late log: %v", err)
	}
	outcome.Result = "changed"
	if err := store.CompleteFamilyTask(ctx, runner, request, outcome); !errors.Is(err, runnertaskstore.ErrLeaseLost) {
		t.Fatalf("different completion replaced the original receipt: %v", err)
	}
}
