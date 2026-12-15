// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"math"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestScyllaReverseReworkPreservesTaskIDsAndSparseGlobalCursors(t *testing.T) {
	first := fixedNativeScriptEvidence{TaskID: "rt-sc-first", NodeID: "shell",
		Result: &fixedNativeScriptResult{EventCursor: 9}}
	second := fixedNativeScriptEvidence{TaskID: "rt-sc-rework-second", NodeID: "shell",
		Result: &fixedNativeScriptResult{EventCursor: 13}, Reworks: []fixedNativeReworkProof{{Script: first}}}
	spans, cursor, err := scyllaReverseScriptSpans(second)
	if err != nil || cursor != 22 || len(spans) != 2 {
		t.Fatalf("unexpected rework timeline: %d %+v %v", cursor, spans, err)
	}
	run := domain.Run{ID: "run-sc-test"}
	codec := scyllaReverseCodec{widening: make(map[string]int), widths: make(map[string]int)}
	instant := time.Date(2026, 12, 15, 1, 2, 3, 456789123, time.UTC)
	for i, expected := range []struct {
		sequence, global int64
		task, kind       string
	}{{3, 3, first.TaskID, "stdout"}, {2, 11, second.TaskID, "stdout"}} {
		event := domain.RunnerTaskEvent{Seq: expected.sequence, Ts: instant, Type: expected.kind, Data: "hi"}
		payload, err := json.Marshal(event)
		if err != nil {
			t.Fatal(err)
		}
		task := scyllaTaskRow{id: expected.task, run: run.ID, node: "shell"}
		command := runCommand{run: run, workspaceCleanup: &fixedNativeCleanupEvidence{TaskID: "cleanup"}}
		if err := codec.addRunnerTimeline(command, task, spans[i], event.Seq, payload); err != nil {
			t.Fatal(err)
		}
		row := codec.rows[i]
		var log domain.LogRecord
		body := row.Values[slices.Index(row.Columns, "payload")].(json.RawMessage)
		if err := json.Unmarshal(body, &log); err != nil || row.Table != "run_logs" ||
			row.Values[slices.Index(row.Columns, "seq")] != expected.global || log.ID != timelineEventID(expected.task, event.Seq) ||
			log.Context.Attempt != i+1 || log.Sequence != expected.global || !log.Timestamp.Equal(instant) {
			t.Fatalf("wrong attempt-aware sparse projection: %+v %v", log, err)
		}
	}
	second.Result.EventCursor = math.MaxInt64
	if _, _, err := scyllaReverseScriptSpans(second); err == nil {
		t.Fatal("native cumulative rework cursor overflow was accepted")
	}
}
