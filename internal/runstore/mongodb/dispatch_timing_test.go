// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"context"
	"testing"
	"time"

	"agentflow/internal/runstore"
)

func TestMongoExecutionDispatchTimingAggregatesAbandonedAttempts(t *testing.T) {
	ctx, repo := testRepo(t, nil)
	for _, tc := range []struct {
		key     string
		retries int
	}{
		{key: "first-attempt"}, {key: "known-aborted-attempts", retries: 2},
	} {
		t.Run(tc.key, func(t *testing.T) {
			spans := make(map[string][]time.Duration)
			observed := runstore.WithDispatchTiming(ctx, func(stage string, elapsed time.Duration) {
				spans[stage] = append(spans[stage], elapsed)
			})
			entry := dispatchCommand{ID: dispatchID{ProjectID: "timed-dispatch-fixture", Key: tc.key}, AppliedAt: time.Now().UTC()}
			attempts := 0
			result, err := repo.applyDispatch(observed, entry, nil, func(context.Context) (createDispatchRun, error) {
				attempts++
				if attempts <= tc.retries {
					return nil, errWriteRace
				}
				return nil, nil
			})
			if err != nil || result.command.ID != entry.ID || attempts != tc.retries+1 {
				t.Fatalf("dispatch did not finish its expected transaction: attempts=%d err=%v", attempts, err)
			}
			total, retry := spans["mongo_transaction"], spans["mongo_retry"]
			if len(total) != 1 || total[0] <= 0 {
				t.Fatalf("expected one positive transaction duration, got %v", spans)
			}
			if tc.retries == 0 && len(retry) != 0 {
				t.Fatalf("a single attempt reported retry time: %v", spans)
			}
			if tc.retries == 2 && (len(retry) != 1 || retry[0] < 6*time.Millisecond || retry[0] >= total[0]) {
				t.Fatalf("the two abandoned attempts and backoffs did not produce one retry duration: %v", spans)
			}
		})
	}
}
