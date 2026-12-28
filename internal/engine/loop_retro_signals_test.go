package engine

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
)

func loopRetroSignalRun() domain.Run {
	executor := domain.TelemetrySource{Layer: "executor"}
	return domain.Run{Telemetry: []domain.TelemetryEvent{
		{NodeID: "node", Category: "process", Name: "process.finished", Source: executor, Message: "ok"},
		{NodeID: "node", Category: "process", Name: "process.finished", Source: executor, Message: "执行失败"},
		{NodeID: "node", Name: "agent.loop", Message: "第 1 轮"},
		{NodeID: "node", Category: "tool", Name: "tool.call", Phase: "finish"},
		{NodeID: "node", Category: "tool", Name: "tool.call", Phase: "start"},
		{NodeID: "node", Category: "verification", Name: "process.finished", Level: "error"},
		{NodeID: "node", Name: "agent.completed"},
		{NodeID: "node", Category: "process", Name: "process.finished", Source: executor, Message: "ok"},
		{NodeID: "node", Category: "verification", Name: "process.finished", Level: "info"},
		{NodeID: "node", Name: "agent.loop", Message: "第 2 轮"},
		{NodeID: "other", Name: "agent.completed"},
		{NodeID: "other", Name: "agent.loop", Message: "别的节点"},
		{NodeID: "other", Category: "tool", Name: "tool.call", Phase: "finish"},
	}}
}

func TestCollectLoopRetroSignalsCountsOnlyTheNode(t *testing.T) {
	got := collectLoopRetroSignals(loopRetroSignalRun(), "node")
	want := loopRetroSignals{
		completed:     1,
		missingResult: 1, // the executor finish after agent.completed no longer counts
		gatePass:      1,
		gateFail:      1,
		loopStarts:    2,
		toolFinishes:  1,
		loopIssues:    []string{"- Loop：第 1 轮", "- Loop：第 2 轮"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("signals = %+v, want %+v", got, want)
	}
	if empty := collectLoopRetroSignals(loopRetroSignalRun(), "missing"); !reflect.DeepEqual(empty, loopRetroSignals{}) {
		t.Fatalf("unknown node signals = %+v, want zero", empty)
	}
}

func TestBuildLoopRetroRendersCollectedSignals(t *testing.T) {
	body := buildLoopRetro(loopRetroSignalRun(), "node", 2, errors.New("gate failed"), "loop")
	for _, want := range []string{
		"- agent.completed：1\n- 门禁通过 / 失败：1 / 1\n- 工具调用（finish）：1\n- 进入自修正：2\n",
		"## 问题\n\n- Loop：第 1 轮\n- Loop：第 2 轮\n- 执行器有退出 0 但没有 `agent.completed`（可能撞 max-turns / 协议中断）\n",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("retro missing %q:\n%s", want, body)
		}
	}
}

func TestLoopRetroUsesSelectedExecutionStorage(t *testing.T) {
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	testLoopRetroUsesSelectedExecutionStorage(t, selected)
}

func TestMySQLLoopRetroUsesSelectedExecutionStorage(t *testing.T) {
	testLoopRetroUsesSelectedExecutionStorage(t, openMySQLExecutionAccountFixture(t))
}

// A separately supplied timeline must take precedence even when a relational
// lifecycle also supports reading the whole run with its old observations.
type loopRetroTimeline struct {
	runstore.Timeline
	reads int
}

func (timeline *loopRetroTimeline) QueryRunTelemetry(runID, nodeID, adapter string, after, before int64, afterSet, beforeSet bool, limit int) (runstore.TelemetryPage, error) {
	timeline.reads++
	return timeline.Timeline.QueryRunTelemetry(runID, nodeID, adapter, after, before, afterSet, beforeSet, limit)
}

func testLoopRetroUsesSelectedExecutionStorage(t *testing.T, selected *repo.Store) {
	t.Helper()
	primary, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(primary.Close)
	put := func(store *repo.Store, runID, project, message string) {
		t.Helper()
		run := domain.Run{
			ID: runID, Status: "succeeded", TelemetrySequence: 2,
			ExecutionContext: domain.TelemetryContext{ProjectID: project},
			Telemetry: []domain.TelemetryEvent{
				{Sequence: 1, NodeID: "other", Name: "agent.loop", Message: "another node"},
				{Sequence: 2, NodeID: "node", Name: "agent.loop", Message: message},
			},
		}
		if err := store.PutRun(run); err != nil {
			t.Fatal(err)
		}
	}
	const runID = "loop-retro-collision"
	const primaryOnly = "loop-retro-primary-only"
	const selectedOnly = "loop-retro-selected-only"
	put(primary, runID, "primary", "primary observation")
	put(primary, primaryOnly, "primary", "primary only")
	put(selected, runID, "selected", "selected observation")
	put(selected, selectedOnly, "selected", "selected only")
	check := func(t *testing.T, e *Engine, id, project, message string) {
		t.Helper()
		run, signals, found := e.loopRetroRun(id, "node")
		if !found || run.ID != id || run.ExecutionContext.ProjectID != project ||
			signals.loopStarts != 1 || !reflect.DeepEqual(signals.loopIssues, []string{"- Loop：" + message}) {
			t.Fatalf("retro lookup %q: ID=%q project=%q found=%v signals=%+v",
				id, run.ID, run.ExecutionContext.ProjectID, found, signals)
		}
	}

	t.Run("default legacy storage", func(t *testing.T) {
		check(t, New(primary, nil), runID, "primary", "primary observation")
	})
	t.Run("selected lifecycle and timeline", func(t *testing.T) {
		e := NewWithExecutionRuntime(primary, nil, nil, nil, ExecutionConfiguration{}, ExecutionRuntimeStores{
			Lifecycle: selected.RunsRepo,
		})
		check(t, e, runID, "selected", "selected observation")
		check(t, e, selectedOnly, "selected", "selected only")
		if _, _, found := e.loopRetroRun(primaryOnly, "node"); found {
			t.Fatal("selected lifecycle reported a run found only in the primary database")
		}
	})
	t.Run("explicit timeline uses selected run scope and filters nodes", func(t *testing.T) {
		timeline := &loopRetroTimeline{Timeline: selected.RunsRepo}
		e := NewWithExecutionRuntime(primary, nil, nil, nil, ExecutionConfiguration{}, ExecutionRuntimeStores{
			Lifecycle: selected.RunsRepo, Timeline: timeline,
		})
		check(t, e, runID, "selected", "selected observation")
		check(t, e, selectedOnly, "selected", "selected only")
		if timeline.reads != 2 {
			t.Fatalf("explicit timeline reads = %d, want one read for each selected run", timeline.reads)
		}
	})
}
