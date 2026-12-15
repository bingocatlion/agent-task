// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"bytes"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestScyllaExecutionRunnerQueueSkipsIneligibleLegacyHead(t *testing.T) {
	ctx, predecessor, current, _ := testScyllaRunnerTasks(t)
	// Reproduce the v10 write path against the same live task tables. The
	// current repository still uses its independently opened v11 authority.
	predecessor.nativeRuns = nil
	const runner = "scylla-task-runner-a"
	const unmappedRun = "legacy-unmapped-run"
	providers := []string{"terminal"}
	now := time.Now().UTC()
	denied := scriptTaskFixture("rt-sc-pre-v11-reserved-prefix", runner, unmappedRun, 1)
	denied.CreatedAt = now.Add(-2 * time.Second)
	if err := predecessor.PutRunnerTask(denied); err != nil {
		t.Fatal(err)
	}
	prior, err := predecessor.readTask(ctx, denied.ID, true)
	if err != nil || prior.status != domain.RunnerTaskQueued || prior.attempt != 0 {
		t.Fatalf("predecessor did not persist a queued row: status=%q attempt=%d error=%v", prior.status, prior.attempt, err)
	}
	if available, err := current.RunnerTaskAvailable(runner, providers, true); available || err != nil {
		t.Fatalf("denied row reported available work: available=%t error=%v", available, err)
	}

	healthy := scriptTaskFixture("legacy-healthy-terminal", runner, unmappedRun, 1)
	healthy.CreatedAt = now.Add(-time.Second)
	if err := predecessor.PutRunnerTask(healthy); err != nil {
		t.Fatal(err)
	}
	if available, err := current.RunnerTaskAvailable(runner, providers, true); !available || err != nil {
		t.Fatalf("denied first row hid healthy legacy work: available=%t error=%v", available, err)
	}
	leased, found, err := current.ClaimRunnerTask(runner, providers, now, time.Minute, true)
	if err != nil || !found || leased.ID != healthy.ID || leased.RunID != unmappedRun || leased.Attempt != 1 || leased.Command != healthy.Command {
		t.Fatalf("unexpected claim behind denied legacy row: id=%q attempt=%d found=%t error=%v", leased.ID, leased.Attempt, found, err)
	}
	if err := current.StartRunnerTask(leased.ID, runner, leased.Attempt, now); err != nil {
		t.Fatalf("unmapped legacy task could not start: %v", err)
	}
	exit := 0
	if err := current.CompleteRunnerTask(leased.ID, runner, leased.Attempt, domain.RunnerTaskSuccess, &exit, "legacy receipt", "", nil, nil, now); err != nil {
		t.Fatalf("unmapped legacy task could not complete: %v", err)
	}
	if attested, ok := predecessor.RunnerTask(healthy.ID); !ok || attested.Status != domain.RunnerTaskSuccess || attested.Result != "legacy receipt" {
		t.Fatal("normal legacy terminal receipt was not visible to the predecessor")
	}
	if _, found, err := current.ClaimRunnerTask(runner, providers, now, time.Minute, true); found || err != nil {
		t.Fatalf("denied legacy task remained claimable after the tail: found=%t error=%v", found, err)
	}
	after, err := current.readTask(ctx, denied.ID, true)
	if err != nil || after.status != prior.status || after.version != prior.version || after.operation != prior.operation ||
		after.attempt != 0 || after.owner != "" || after.lease != 0 || !bytes.Equal(after.input, prior.input) {
		t.Fatalf("v11 rewrote or consumed the denied predecessor task: status=%q attempt=%d error=%v", after.status, after.attempt, err)
	}
}
