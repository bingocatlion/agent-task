// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"
)

type fifoOpBatchTimingTrial struct {
	Round       int       `json:"round"`
	Layout      string    `json:"layout"`
	BatchWidths []int     `json:"batch_widths"`
	EnqueueMS   []float64 `json:"enqueue_ms"`
	ElapsedMS   float64   `json:"elapsed_ms"`
}

func TestScyllaExecutionFixedAdmissionFIFOOperationRowV2BatchTimingRF3(t *testing.T) {
	ctx, writer, observer := fifoOpV2Fixture(t)
	v2Writer, v2Observer := writer, observer
	v2Writer.fenced, v2Observer.fenced = true, true
	const requests = 20
	trials := make([]fifoOpBatchTimingTrial, 0, 24)
	for cycle := 1; cycle <= 6; cycle++ {
		for position, modern := range []bool{false, true, true, false} {
			runner := fmt.Sprintf("v2-timing-%d-%d", cycle, position)
			entries := make([]fixedAdmissionEnqueueEntry, requests)
			for i := range entries {
				run := fixedAdmissionTestRun(t, fmt.Sprintf("%s-%d", runner, i))
				entries[i] = fixedAdmissionEnqueueEntry{runID: run, op: fifoOpV2InitialOperation(run)}
			}
			trial := fifoOpBatchTimingTrial{Round: len(trials) + 1, Layout: "v1", EnqueueMS: make([]float64, requests)}
			width := fixedAdmissionEnqueueBatchLimit
			var head fixedAdmissionHead
			if modern {
				trial.Layout, width = "v2", fifoOpV2Width
				if applied, err := v2Writer.activateFence(ctx, runner, head); err != nil || !applied {
					t.Fatalf("%s: activate V2 fixture: applied=%t err=%v", runner, applied, err)
				}
				var err error
				head, err = v2Writer.readHead(ctx, runner)
				if err != nil {
					t.Fatal(err)
				}
			}
			tickets := make([]FixedAdmissionTicket, 0, requests)
			start := time.Now()
			for offset := 0; offset < requests; {
				count := min(width, requests-offset)
				// Keep the singleton first turn observed on the Windows burst.
				// All remaining requests are already ready behind that turn.
				if offset == 0 {
					count = 1
				}
				group := entries[offset : offset+count]
				if modern {
					batch, offered, err := v2Writer.planAppend(ctx, runner, head, group)
					if err != nil || len(batch.Entries) != count+2 || len(batch.Entries) > fifoOpV2MaxCQL {
						t.Fatalf("%s: plan V2 append: err=%v", runner, err)
					}
					v2Writer.execute(t, batch, true)
					head.version += int64(count)
					head.sequence += int64(count)
					head.queued += int64(count)
					tickets = append(tickets, offered...)
				} else {
					results := writer.enqueueBatchWithConfirmedHead(ctx, runner, group, &head)
					for _, result := range results {
						if result.err != nil {
							t.Fatalf("%s: append V1 ticket: %v", runner, result.err)
						}
						tickets = append(tickets, result.ticket)
					}
				}
				ms := float64(time.Since(start)) / float64(time.Millisecond)
				trial.BatchWidths = append(trial.BatchWidths, count)
				for i := offset; i < offset+count; i++ {
					trial.EnqueueMS[i] = ms
				}
				offset += count
			}
			trial.ElapsedMS = trial.EnqueueMS[requests-1]
			if head.queued != requests || head.sequence != requests || len(tickets) != requests {
				t.Fatalf("%s: final counts differ: head=%+v tickets=%d", runner, head, len(tickets))
			}
			for i, want := range tickets {
				if want.RunID != entries[i].runID || want.OperationID != entries[i].op || want.Sequence != int64(i+1) {
					t.Fatalf("%s: ticket %d has the wrong identity or sequence", runner, i)
				}
				actual, found, err := observer.ReadOperation(ctx, runner, want.OperationID)
				if err != nil || !found || actual != want {
					t.Fatalf("%s: exact ticket %d not independently readable: found=%t err=%v", runner, i, found, err)
				}
				if modern {
					current, _, err := v2Observer.readCurrent(ctx, runner, want.RunID)
					if err != nil || current != want {
						t.Fatalf("%s: V2 current ticket %d differs: %v", runner, i, err)
					}
				}
			}
			trials = append(trials, trial)
		}
	}
	for _, trial := range trials {
		payload, err := json.Marshal(trial)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("fifo-op-v2-batch-timing %s", payload)
	}
}
