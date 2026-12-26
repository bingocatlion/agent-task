// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"encoding/json"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
)

func TestScyllaExecutionRunHTTPProjectsOriginalRunnerTimeline(t *testing.T) {
	f := testFixedNativeScript(t, "native-http-timeline", nil)
	runs := f.peer.runs
	httpStore, err := OpenExecutionRunHTTPRepo(runs, f.peerBlobs, f.peerTasks)
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := f.first.runs.PrepareFixedNativeScript(f.ctx, f.fence, f.task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.firstTasks.PutRunnerTask(prepared.Task); err != nil {
		t.Fatal(err)
	}
	task, found, err := f.firstTasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found {
		t.Fatalf("claim: %t %v", found, err)
	}
	if err := f.firstTasks.StartRunnerTask(task.ID, task.RunnerID, task.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	start, found, err := httpStore.ReadRunStreamPosition(f.ctx, task.RunID)
	if err != nil || !found || start.LogSequence != 0 || start.TelemetrySequence != 0 {
		t.Fatalf("initial stream position: %+v, found=%t, err=%v", start, found, err)
	}
	body, err := json.Marshal(domain.TelemetryEvent{Category: "tool", Name: "tool.call", RunID: "wrong-run",
		NodeID: "wrong-node", Context: domain.TelemetryContext{ProjectID: "wrong-project"}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	input := []domain.RunnerTaskEvent{
		{Seq: 1, Type: "stdout", Data: "hello stdout", Ts: now},
		{Seq: 2, Type: "observation", Data: string(body), Ts: now},
		{Seq: 3, Type: "stderr", Data: "hello stderr", Ts: now},
		{Seq: 4, Type: "system", Data: "runner complete marker", Ts: now},
	}
	if count, err := f.firstTasks.AppendLeasedRunnerTaskEvents(task.ID, task.RunnerID, task.Attempt, now, input); err != nil || count != len(input) {
		t.Fatalf("append original event window: %d %v", count, err)
	}
	live, found, err := httpStore.ReadRunStreamPosition(f.ctx, task.RunID)
	if err != nil || !found || live.Revision != start.Revision || live.LogSequence != 4 || live.TelemetrySequence != 4 {
		t.Fatalf("independent live event position: %+v, found=%t, err=%v", live, found, err)
	}
	page, err := httpStore.QueryRunLogs(task.RunID, task.NodeID, 0, 0, false, false, 2)
	if err != nil || page.Sequence != 4 || !page.HasMore || len(page.Logs) != 2 || page.NextBefore != 3 || page.NextAfter != 4 ||
		page.Logs[0].Stream != "stderr" || page.Logs[1].Stream != "worker" {
		t.Fatalf("latest log page: %+v %v", page, err)
	}
	earlier, err := httpStore.QueryRunLogs(task.RunID, task.NodeID, 0, page.NextBefore, false, true, 2)
	if err != nil || len(earlier.Logs) != 1 || earlier.Logs[0].Body != "hello stdout" || earlier.HasMore {
		t.Fatalf("earlier log page did not skip observation: %+v %v", earlier, err)
	}
	later, err := httpStore.QueryRunLogs(task.RunID, task.NodeID, 1, 0, true, false, 1)
	if err != nil || len(later.Logs) != 1 || later.NextAfter != 3 || !later.HasMore {
		t.Fatalf("after cursor restarted or skipped a visible log: %+v %v", later, err)
	}
	unrelated, err := httpStore.QueryRunLogs(task.RunID, "another-node", 0, 0, false, false, 2)
	if err != nil || len(unrelated.Logs) != 0 || unrelated.Sequence != 4 {
		t.Fatalf("node scope leaked output: %+v %v", unrelated, err)
	}
	observed, err := httpStore.QueryRunTelemetry(task.RunID, task.NodeID, "live", 0, 0, false, false, 5)
	if err != nil || len(observed.Events) != 1 || observed.Sequence != 4 ||
		observed.Events[0].Context.ProjectID != coordinatorProject || observed.Events[0].NodeID != task.NodeID ||
		observed.Events[0].RunID != task.RunID || !httpStore.TelemetryEventExists(task.RunID, observed.Events[0].ID) {
		t.Fatalf("scoped telemetry did not follow the durable attempt: %+v %v", observed, err)
	}
	// Only this reader points at an unavailable Runner authority. The
	// workflow command and the independent peer keep their real data.
	offline := *httpStore
	offline.tasks = &RunnerTasksRepo{session: f.peerTasks.session, authority: f.peerTasks.authority + "_unavailable"}
	if _, found, err := offline.RunViewContext(f.ctx, task.RunID); found || err == nil {
		t.Fatalf("unreadable live Runner cursor was reported as absent or readable: found=%t err=%v", found, err)
	}
	if _, found, err := httpStore.RunViewContext(f.ctx, "missing-timeline-run"); found || err != nil {
		t.Fatalf("absent run was reported as an outage: found=%t err=%v", found, err)
	}
	tools, err := httpStore.SOPDetectionTools(task.RunID, 3)
	if err != nil || len(tools) != 1 || tools[0].ID != observed.Events[0].ID {
		t.Fatalf("tool detection emitted a different observation: %+v %v", tools, err)
	}
	const file = "report.txt"
	const data = "persisted document from the same attempt"
	blob, err := f.firstBlobs.SaveArtifactBlob(f.ctx, task.RunID,
		domain.RunnerOutputBlobID(task.ID, file, task.Attempt), strings.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	code := 0
	if err := f.firstTasks.CompleteRunnerTask(task.ID, task.RunnerID, task.Attempt, domain.RunnerTaskSuccess, &code,
		"original result", "", nil, &domain.RunnerTaskOutputs{FileBlobs: map[string]domain.ArtifactBlob{file: blob}}, now); err != nil {
		t.Fatal(err)
	}
	finished, err := f.peer.runs.CompleteFixedNativeScript(f.ctx, f.fence, f.peerTasks, f.peerBlobs)
	if err != nil || finished.Status != "succeeded" {
		t.Fatalf("project terminal attempt: %q %v", finished.Status, err)
	}
	detail, found, err := offline.RunViewContext(f.ctx, task.RunID)
	if err != nil || !found || detail.Status != finished.Status || detail.Revision != finished.Revision ||
		detail.LogSequence != 4 || detail.TelemetrySequence != 4 || len(detail.Artifacts) != 1 {
		t.Fatalf("settled detail did not use the sealed Runner cursor: %+v found=%t err=%v", detail, found, err)
	}
	if _, err := offline.QueryRunLogs(task.RunID, task.NodeID, 0, 0, false, false, 2); err == nil {
		t.Fatal("log query accepted an unreadable original Runner partition")
	}
	view, ok := httpStore.RunStreamView(task.RunID)
	if !ok || view.Revision != finished.Revision || view.LogSequence != 4 || len(view.Logs) != 3 ||
		len(view.Telemetry) != 1 || len(view.Artifacts) != 1 {
		t.Fatalf("stream did not include original timeline/artifact: %+v", view)
	}
	artifact, read, err := httpStore.OpenArtifactContent(f.ctx, task.RunID, view.Artifacts[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	defer read.Close()
	actual, err := io.ReadAll(read)
	if err != nil || string(actual) != data || artifact.SHA256 != blob.SHA256 {
		t.Fatalf("exact artifact bytes were not retained: %q %v", actual, err)
	}
	dump, err := httpStore.DumpRunLogs(task.RunID, task.NodeID)
	if err != nil || len(dump) != 3 || !slices.EqualFunc(dump, view.Logs, func(a, b domain.LogRecord) bool { return a.ID == b.ID }) {
		t.Fatalf("log dump identity diverged from streaming: %+v %v", dump, err)
	}
}

func TestScyllaExecutionRunDetailReadsWaitingGateFromSealedReceipt(t *testing.T) {
	const approvalID = "detail-review"
	f := testFixedNativeWorkflow(t, "native-detail-waiting", nil, approvalID)
	waiting, blob, _ := finishApprovalScript(t, f)
	httpStore, err := OpenExecutionRunHTTPRepo(f.peer.runs, f.peerBlobs, f.peerTasks)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate loss of the live task read after the Worker has sealed its
	// result. The API still needs the original approval and artifact metadata.
	httpStore.tasks = &RunnerTasksRepo{session: f.peerTasks.session, authority: f.peerTasks.authority + "_unavailable"}
	run, found, err := httpStore.RunViewContext(f.ctx, waiting.ID)
	if err != nil || !found || run.Status != "waiting" || run.Revision != waiting.Revision ||
		run.Nodes[approvalID] == nil || run.Nodes[approvalID].Status != "waiting_approval" ||
		run.Nodes[approvalID].Attempt != 1 || len(run.Artifacts) != 1 || run.Artifacts[0].SHA256 != blob.SHA256 {
		t.Fatalf("waiting detail lost its sealed approval or artifact: %+v found=%t err=%v", run, found, err)
	}
}

func TestScyllaExecutionFixedRunnerLoadsDistinguishesReservationAndRunningState(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	first := f.submit(t, "load-first", f.actor)
	tail := f.submit(t, "load-tail", f.actor)
	check := func(occupied, running, queued int) {
		t.Helper()
		loads, err := f.peer.runs.FixedRunnerLoads(f.ctx, []string{coordinatorRunner, "unused-runner", coordinatorRunner})
		want := domain.RunnerLoad{OccupiedRuns: occupied, RunningRuns: running, QueuedRuns: queued}
		if err != nil || len(loads) != 2 || loads[coordinatorRunner] != want || loads["unused-runner"] != (domain.RunnerLoad{}) {
			t.Fatalf("runner load = %+v, expected %+v: %v", loads, want, err)
		}
	}
	check(0, 0, 2)
	queued := f.ticket(t, first, FixedAdmissionQueued)
	held, err := f.first.queue.Reserve(f.ctx, queued, 1, newFixedRunTestOp(t))
	if err != nil {
		t.Fatal(err)
	}
	check(1, 0, 1)
	if _, err := f.peer.PromoteRunner(f.ctx, coordinatorRunner); err != nil {
		t.Fatal(err)
	}
	check(1, 1, 1)
	if _, err := f.first.runs.CancelUnstartedFixedRun(f.ctx, held, "release view"); err != nil {
		t.Fatal(err)
	}
	check(1, 0, 1)
	if _, err := f.peer.CancelUnstarted(f.ctx, first.ID); err != nil {
		t.Fatal(err)
	}
	f.ticket(t, tail, FixedAdmissionQueued)
	check(0, 0, 1)
}
