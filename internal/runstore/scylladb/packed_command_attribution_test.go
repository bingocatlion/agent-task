package scylladb

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestScyllaPackedCommandAttributionRF3(t *testing.T) {
	_, session, keyspace := testScyllaCatalogWithReplication(t, 3)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	base, err := ApplyCatalog(ctx, session, keyspace, true)
	assertScyllaCatalogInstalled(t, base, base.TargetVersion, err)
	installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
	family, err := ApplyRunFamilyExecutionCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, family, family.TargetVersion, err)
	packed, err := ApplyPackedFixedAdmissionCatalog(ctx, session, keyspace)
	assertScyllaCatalogInstalled(t, packed, family.Version+1, err)

	runs, err := OpenRunsRepo(ctx, session, keyspace)
	if err != nil || runs.reportRuns == nil || runs.workflowReferences == nil {
		t.Fatalf("open complete migrated Run authority: %v", err)
	}
	proposal, dispatch := familyHandoffProposal(t, ctx, session, keyspace, []domain.WorkflowNode{
		{ID: "proof", Name: "Proof", Type: "script", ScriptLanguage: "shell", Script: "printf isolated-fixture", MaxAttempts: 1},
	}, nil)
	type sample struct {
		timing map[string]time.Duration
		id     string
		err    error
	}
	readPhase := func(workers int, n int) {
		t.Helper()
		results := make([]sample, n)
		for first := 0; first < n; first += workers {
			var batch sync.WaitGroup
			for i := first; i < min(first+workers, n); i++ {
				batch.Go(func() {
					result := &results[i]
					result.timing = make(map[string]time.Duration)
					requestCtx := WithFixedAdmissionSubmitTiming(ctx, func(stage string, elapsed time.Duration) {
						result.timing[stage] += elapsed
					})
					command := dispatch
					command.DispatchKey = fmt.Sprintf("command-attribution-%d-%d", workers, i)
					started := time.Now()
					run, fresh, err := runs.CreateFixedAdmissionRun(requestCtx, proposal, command)
					result.timing["elapsed"] = time.Since(started)
					if err != nil || !fresh {
						result.err = fmt.Errorf("could not persist a fresh Run: %v", err)
					}
					result.id = run.ID
				})
			}
			batch.Wait()
		}
		seen := make(map[string]bool, n)
		for _, row := range results {
			if row.err != nil || row.id == "" || seen[row.id] {
				t.Fatalf("invalid RF3 action: %v", row.err)
			}
			seen[row.id] = true
		}
		for _, stage := range []string{
			"elapsed", "command_read", "command_run_index", "command_report_index", "command_report_bucket_read",
			"command_report_entry_read", "command_report_cas", "command_workflow_reserve", "command_workflow_target",
			"command_workflow_guard", "command_insert_cas", "command_workflow_settle",
		} {
			ranks := make([]time.Duration, 0, n)
			for _, row := range results {
				elapsed, exists := row.timing[stage]
				if !exists {
					t.Fatalf("missing timing phase %s", stage)
				}
				ranks = append(ranks, elapsed)
			}
			slices.Sort(ranks)
			t.Logf("command-attribution concurrency=%d samples=%d stage=%s p50=%s p95=%s", workers, n,
				stage, ranks[(n+1)/2-1], ranks[(n*95+99)/100-1])
		}
	}
	readPhase(1, 24)
	readPhase(20, 80)
}
