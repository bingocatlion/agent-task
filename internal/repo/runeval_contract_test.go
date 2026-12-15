// SPDX-License-Identifier: GPL-3.0-only
package repo

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
)

func TestSQLiteRunEvalStoreContract(t *testing.T) {
	testRunEvalStoreContract(t, openSQLiteContractFixture(t))
}

func TestPostgresRunEvalStoreContract(t *testing.T) {
	testRunEvalStoreContract(t, openPostgresContractFixture(t, "MANTIS_EXECUTION_TEST_POSTGRES_RUNEVAL_DSN"))
}

func TestMySQLRunEvalStoreContract(t *testing.T) {
	testRunEvalStoreContract(t, openMySQLContractFixture(t, "MANTIS_EXECUTION_TEST_MYSQL_RUNEVAL_DSN"))
}

func testRunEvalStoreContract(t *testing.T, open func() (*Store, error)) {
	t.Helper()
	first, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(first.Close)
	peer, err := open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	var primary runstore.Evaluations = first.RunsRepo
	var secondary runstore.Evaluations = peer.RunsRepo
	const runID = "eval-contract"
	if first.RunExists(runID) {
		t.Fatal("expected a fresh run evaluation fixture")
	}
	if err := first.PutRun(domain.Run{ID: runID, Status: "succeeded"}); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	stale := domain.RunEvalRecord{ID: "eval-contract-stale", RunID: runID, Status: domain.RunEvalRunning, CreatedAt: now.Add(-time.Hour)}
	if ok, err := primary.StartRunEval(stale, now.Add(-2*time.Hour), "old attempt"); err != nil || !ok {
		t.Fatalf("seed stale evaluation: %v %v", ok, err)
	}

	var activeID string
	t.Run("concurrent start and stale worker fencing", func(t *testing.T) {
		var wg sync.WaitGroup
		var ids [8]string
		var failures [8]error
		stores := [2]runstore.Evaluations{primary, secondary}
		gate := make(chan struct{})
		for i := range ids {
			wg.Go(func() {
				<-gate
				record := domain.RunEvalRecord{ID: fmt.Sprintf("eval-contract-%d", i), RunID: runID,
					Status: domain.RunEvalRunning, CreatedAt: now}
				started, err := stores[i%len(stores)].StartRunEval(record, now.Add(-10*time.Minute), "interrupted")
				failures[i] = err
				if started {
					ids[i] = record.ID
				}
			})
		}
		close(gate)
		wg.Wait()
		for i := range ids {
			if failures[i] != nil {
				t.Fatalf("start %d: %v", i, failures[i])
			}
			if ids[i] != "" {
				if activeID != "" {
					t.Fatalf("two starts committed: %s and %s", activeID, ids[i])
				}
				activeID = ids[i]
			}
		}
		if activeID == "" || len(secondary.ListRunEvals(runID)) != 2 {
			t.Fatal("expected one new evaluation and the interrupted attempt")
		}
		old, applied, err := primary.FinishRunEval(runID, stale.ID, &domain.RunEvalResult{Score: 99, Passed: true}, "")
		if err != nil || applied || old.Status != domain.RunEvalFailed || old.Error != "interrupted" || old.FinishedAt.IsZero() {
			t.Fatalf("old worker changed its terminal result: %+v %t %v", old, applied, err)
		}
		if saved, err := secondary.SaveRunEvalFacts(runID, stale.ID, domain.RunEvalFacts{Input: "stale"}); err != nil || saved {
			t.Fatalf("stale worker saved facts: %t %v", saved, err)
		}
		if rec, found := primary.LatestRunEval(runID); !found || rec.ID != activeID || rec.Status != domain.RunEvalRunning {
			t.Fatalf("wrong active evaluation: %+v", rec)
		}
	})
	if activeID == "" {
		t.FailNow()
	}

	t.Run("terminal result and independent recommendation receipts", func(t *testing.T) {
		if ok, err := secondary.SaveRunEvalFacts(runID, activeID, domain.RunEvalFacts{Input: "captured by peer"}); err != nil || !ok {
			t.Fatalf("save facts: %t %v", ok, err)
		}
		a := domain.RunEvalRecommendation{ID: "a", Status: domain.RunEvalRecPending}
		b := domain.RunEvalRecommendation{ID: "b", Status: domain.RunEvalRecPending}
		result := domain.RunEvalResult{Score: 88, Passed: true, Recommendations: []domain.RunEvalRecommendation{a, b}}
		saved, applied, err := primary.FinishRunEval(runID, activeID, &result, "")
		if err != nil || !applied || saved.Status != domain.RunEvalSucceeded || saved.Score != 88 || saved.Facts.Input != "captured by peer" {
			t.Fatalf("partial or missing completion: %+v %t %v", saved, applied, err)
		}
		if old, applied, err := secondary.FinishRunEval(runID, activeID, nil, "late failure"); err != nil || applied || old.Status != domain.RunEvalSucceeded {
			t.Fatalf("late failure changed the outcome: %+v %t %v", old, applied, err)
		}
		a.Status, b.Status = domain.RunEvalRecApplied, domain.RunEvalRecApplied
		a.AppliedTargetID, b.AppliedTargetID = "asset-a", "asset-b"
		var results [2]error
		var wg sync.WaitGroup
		wg.Go(func() {
			_, results[0] = primary.SaveRunEvalRecommendationResults(runID, activeID, []domain.RunEvalRecommendation{a})
		})
		wg.Go(func() {
			_, results[1] = secondary.SaveRunEvalRecommendationResults(runID, activeID, []domain.RunEvalRecommendation{b})
		})
		wg.Wait()
		if results[0] != nil || results[1] != nil {
			t.Fatalf("merge receipts: %v", results)
		}
		stale := domain.RunEvalRecommendation{ID: a.ID, Status: domain.RunEvalRecPending, ApplyError: "outdated"}
		final, err := secondary.SaveRunEvalRecommendationResults(runID, activeID, []domain.RunEvalRecommendation{stale})
		if err != nil || len(final.Result.Recommendations) != 2 ||
			final.Result.Recommendations[0].AppliedTargetID != a.AppliedTargetID || final.Result.Recommendations[0].ApplyError != "" ||
			final.Result.Recommendations[1].AppliedTargetID != b.AppliedTargetID {
			t.Fatalf("recommendation receipts lost: %+v %v", final, err)
		}
	})

	t.Run("deleted run cannot acquire or resurrect evaluations", func(t *testing.T) {
		if err := peer.DeleteRun(runID); err != nil {
			t.Fatal(err)
		}
		record, applied, err := primary.FinishRunEval(runID, activeID, &domain.RunEvalResult{Score: 5}, "")
		if err != nil || applied || record.ID != "" {
			t.Fatalf("deleted result: %+v %t %v", record, applied, err)
		}
		if _, exists := secondary.RunEval(activeID); exists {
			t.Fatal("late worker restored a deleted evaluation")
		}
		if started, err := primary.StartRunEval(stale, now, ""); err == nil || started {
			t.Fatalf("start on deleted run: %t %v", started, err)
		}
	})
}
