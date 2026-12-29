// SPDX-License-Identifier: GPL-3.0-only

package evolution

import (
	"encoding/json"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestRecoveredToolTraceKeepsNodeAttemptsAndAgentSessionsSeparate(t *testing.T) {
	base := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	start := func(seq int64, node string, attempt int, session, name string) domain.TelemetryEvent {
		return domain.TelemetryEvent{ID: name + "-start", RunID: "budget-replay", Category: "tool", Name: name,
			NodeID: node, Sequence: seq, Timestamp: base.Add(time.Duration(seq) * time.Second), Phase: "start",
			SessionID: session, Tool: &domain.ToolObservation{CallID: "call-1", Name: name},
			Context:    domain.TelemetryContext{Attempt: attempt},
			Attributes: map[string]any{"args": map[string]any{"command": []any{"git", "status", "--short", "ignored detail"}}},
		}
	}
	first := start(1, "implement", 1, "agent-a", "shell")
	failed := first
	failed.ID, failed.Sequence, failed.Phase = "first-failed", 2, "error"
	failed.Timestamp = base.Add(5 * time.Second)
	failed.Message = "worktree unavailable"
	failed.Attributes = map[string]any{"outputBytes": 8192}
	retry := start(3, "implement", 2, "agent-a", "shell")
	parallel := start(4, "implement", 2, "agent-b", "inspect")
	review := start(5, "review", 2, "agent-a", "report")
	telemetry, err := json.Marshal([]domain.TelemetryEvent{review, parallel, retry, failed, first})
	if err != nil {
		t.Fatal(err)
	}
	var recovered []domain.TelemetryEvent
	if err := json.Unmarshal(telemetry, &recovered); err != nil {
		t.Fatal(err)
	}
	trace := BuildToolTraceSummary(recovered, "")
	if trace == nil || trace.TotalCalls != 4 || trace.FailedCalls != 1 || trace.DuplicateCalls != 1 {
		t.Fatalf("recovered summary merged separate calls: %+v", trace)
	}
	if len(trace.TopTools) != 3 || trace.TopTools[0] != (ToolHotspot{Tool: "shell", Calls: 2, Failed: 1, Duplicates: 1, TotalMs: 4000}) {
		t.Fatalf("incorrect recovered shell hotspot: %+v", trace.TopTools)
	}
	if len(trace.HeavyCalls) != 1 || !strings.Contains(trace.HeavyCalls[0], "shell(git status --short) (4.0s, 8.0KB)") ||
		len(trace.Failures) != 1 || !strings.Contains(trace.Failures[0], "worktree unavailable") {
		t.Fatalf("missing persisted target, duration, size or error: %+v", trace)
	}
	for _, want := range []struct {
		node         string
		calls, fails int
	}{{"implement", 3, 1}, {"review", 1, 0}} {
		if focused := BuildToolTraceSummary(recovered, want.node); focused == nil ||
			focused.TotalCalls != want.calls || focused.FailedCalls != want.fails {
			t.Fatalf("wrong node scope %s: %+v", want.node, focused)
		}
	}
}

func TestRecoveredToolTraceResolvesOnlyUnambiguousLegacySession(t *testing.T) {
	start := domain.TelemetryEvent{ID: "event-1", Category: "tool", Name: "shell", ToolCallID: "call-1", Sequence: 1,
		Context: domain.TelemetryContext{RunID: "legacy-run", NodeID: "step", Attempt: 2}}
	finish := start
	finish.ID, finish.Sequence, finish.Context.SessionID = "event-2", 2, "agent-a"
	finish.Phase = "finish"
	if got := BuildToolTraceSummary([]domain.TelemetryEvent{finish, start}, "step"); got == nil || got.TotalCalls != 1 {
		t.Fatalf("single legacy session failed to correlate: %+v", got)
	}
	other := finish
	other.ID, other.Sequence, other.Context.SessionID = "event-3", 3, "agent-b"
	if got := BuildToolTraceSummary([]domain.TelemetryEvent{other, finish, start}, "step"); got == nil || got.TotalCalls != 3 {
		t.Fatalf("ambiguous legacy session was assigned to a named agent: %+v", got)
	}
}

func TestRecoveredToolTraceBoundsRankedEvidenceWhileCountingEveryCall(t *testing.T) {
	var events []domain.TelemetryEvent
	for tool := range 9 {
		for call := range 2 {
			sequence := int64(len(events) + 1)
			events = append(events, domain.TelemetryEvent{
				ID: fmt.Sprintf("event-%d", sequence), Category: "tool", Sequence: sequence, Phase: "error",
				Tool:       &domain.ToolObservation{Name: fmt.Sprintf("tool-%02d", tool), DurationMs: 3100},
				Attributes: map[string]any{"args": map[string]any{"c": "extra", "b": "second", "a": "first"}, "bytes": int64(9000 + call)},
			})
		}
	}
	forward := BuildToolTraceSummary(events, "")
	slices.Reverse(events)
	backward := BuildToolTraceSummary(events, "")
	if !reflect.DeepEqual(forward, backward) {
		t.Fatalf("recovered telemetry order changed summary: %+v / %+v", forward, backward)
	}
	if forward.TotalCalls != 18 || forward.FailedCalls != 18 || forward.DuplicateCalls != 9 || len(forward.TopTools) != maxTraceHotspotTools ||
		len(forward.HeavyCalls) != maxTraceHeavyCalls || len(forward.Failures) != maxTraceFailures ||
		len(forward.Duplicates) != maxTraceDuplicates || len(forward.Steps) != maxTraceSteps {
		t.Fatalf("wrong bounded evidence: %+v", forward)
	}
	if forward.TopTools[0].Tool != "tool-00" || forward.Duplicates[0] != "tool-00(a=first b=second) ×2" ||
		!strings.HasPrefix(forward.Failures[0], "#1 tool-00(") || !strings.HasPrefix(forward.HeavyCalls[0], "#1 tool-00(") {
		t.Fatalf("unexpected trace tie-breaking: %+v", forward)
	}
}

func TestRecoveredToolTraceOrdersMixedLegacyEventsConsistently(t *testing.T) {
	base := time.Date(2026, 12, 29, 9, 0, 0, 0, time.UTC)
	a := domain.TelemetryEvent{ID: "a", Category: "tool", Name: "last", Sequence: 1, Timestamp: base.Add(3 * time.Second)}
	b := domain.TelemetryEvent{ID: "b", Category: "tool", Name: "first", Sequence: 2, Timestamp: base.Add(time.Second)}
	c := domain.TelemetryEvent{ID: "c", Category: "tool", Name: "middle", Timestamp: base.Add(2 * time.Second)}
	want := []string{"1. first [ok]", "2. middle [ok]", "3. last [ok]"}
	for _, events := range [][]domain.TelemetryEvent{{a, b, c}, {b, c, a}, {c, a, b}} {
		if trace := BuildToolTraceSummary(events, ""); !reflect.DeepEqual(trace.Steps, want) {
			t.Fatalf("mixed legacy order depends on input: %v", trace.Steps)
		}
	}
	if trace := BuildToolTraceSummary([]domain.TelemetryEvent{b, a}, ""); !reflect.DeepEqual(trace.Steps, []string{"1. last [ok]", "2. first [ok]"}) {
		t.Fatalf("complete storage sequence did not take precedence: %v", trace.Steps)
	}
}
