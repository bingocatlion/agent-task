package repo

import (
	"fmt"
	"os"
	"testing"
	"time"

	"agentflow/internal/domain"
)

// Runs on MySQL too: gorm renders Offset without Limit as a bare OFFSET,
// which MySQL rejects, and the failed prune rolled back every write.
func TestScheduleJobExecutionsPruneAndFollowJobDelete(t *testing.T) {
	for _, backend := range []string{"sqlite", "mysql"} {
		t.Run(backend, func(t *testing.T) {
			var st *Store
			var err error
			if backend == "mysql" {
				dsn := os.Getenv("AGENTFLOW_TEST_MYSQL_DSN")
				if dsn == "" {
					t.Skip("AGENTFLOW_TEST_MYSQL_DSN is not set")
				}
				st, err = Open(dsn)
			} else {
				st, err = OpenTest()
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(st.Close)
			suffix := time.Now().UnixNano()
			jobID, otherID := fmt.Sprintf("exec-job-%d", suffix), fmt.Sprintf("exec-other-%d", suffix)
			trace := func(i int) string { return fmt.Sprintf("%d-%03d", suffix, i) }
			if err := st.PutScheduleJob(domain.ScheduleJob{ID: jobID, Name: "AI", ProjectID: "platform", SkipDispatch: true, AssistantPrompt: "p"}); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				_ = st.DeleteScheduleJob(jobID)
				_ = st.DB.Where("job_id = ?", otherID).Delete(&scheduleJobExecutionRow{}).Error
			})
			base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
			total := MaxScheduleJobExecutionsPerJob + 5
			for i := range total {
				e := domain.ScheduleJobExecution{JobID: jobID, ProjectID: "platform", TraceID: trace(i), Status: "running", StartedAt: base.Add(time.Duration(i) * time.Minute)}
				if err := st.PutScheduleJobExecution(e); err != nil {
					t.Fatal(err)
				}
			}
			// Finishing an execution rewrites the same row.
			finished := base.Add(time.Duration(total) * time.Minute)
			last := domain.ScheduleJobExecution{JobID: jobID, ProjectID: "platform", TraceID: trace(total - 1), Status: "failed", Error: "boom", StartedAt: base.Add(time.Duration(total-1) * time.Minute), FinishedAt: &finished}
			if err := st.PutScheduleJobExecution(last); err != nil {
				t.Fatal(err)
			}
			if err := st.PutScheduleJobExecution(domain.ScheduleJobExecution{JobID: otherID, TraceID: trace(999), Status: "failed", StartedAt: base}); err != nil {
				t.Fatal(err)
			}
			got := st.ScheduleJobExecutions(ScheduleJobExecutionQuery{JobIDs: []string{jobID}, Limit: 500})
			if len(got) != MaxScheduleJobExecutionsPerJob {
				t.Fatalf("kept %d executions", len(got))
			}
			if got[0].TraceID != trace(total-1) || got[0].Status != "failed" || got[0].Error != "boom" || got[len(got)-1].TraceID != trace(5) {
				t.Fatalf("order, update or prune wrong: first=%+v last=%s", got[0], got[len(got)-1].TraceID)
			}
			if byTrace := st.ScheduleJobExecutions(ScheduleJobExecutionQuery{TraceID: trace(total - 1)}); len(byTrace) != 1 {
				t.Fatalf("trace lookup = %+v", byTrace)
			}
			if none := st.ScheduleJobExecutions(ScheduleJobExecutionQuery{JobIDs: []string{}}); len(none) != 0 {
				t.Fatalf("empty job set returned %d", len(none))
			}
			if err := st.DeleteScheduleJob(jobID); err != nil {
				t.Fatal(err)
			}
			if left := st.ScheduleJobExecutions(ScheduleJobExecutionQuery{JobIDs: []string{jobID, otherID}, Limit: 500}); len(left) != 1 || left[0].JobID != otherID {
				t.Fatalf("executions after delete = %+v", left)
			}
		})
	}
}

func TestScheduleRecoverySettlesStaleExecutionsExactlyOnce(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	cutoff := time.Now().UTC().Truncate(time.Second)
	stale := cutoff.Add(-3 * time.Minute)
	completedAt := cutoff.Add(-time.Minute)
	const reason = "worker restarted"
	const current, legacy = "recover-current", "recover-legacy"
	jobs := []domain.ScheduleJob{
		{ID: current, ProjectID: "platform", Name: "Running job", LastStatus: "running", LastRunAt: stale, LastTraceID: "attached"},
		{ID: legacy, ProjectID: "platform", Name: "Previously completed job", LastStatus: "success", LastRunAt: stale, LastTraceID: "finished"},
	}
	for _, job := range jobs {
		if err := store.PutScheduleJob(job); err != nil {
			t.Fatal(err)
		}
	}
	attempts := []domain.ScheduleJobExecution{
		{JobID: current, TraceID: "attached", Status: "running", StartedAt: stale},
		{JobID: legacy, TraceID: "orphaned", Status: "running", StartedAt: stale, Error: "earlier diagnosis"},
		{JobID: legacy, TraceID: "on-boundary", Status: "running", StartedAt: cutoff},
		{JobID: legacy, TraceID: "fresh", Status: "running", StartedAt: cutoff.Add(time.Second)},
		{JobID: legacy, TraceID: "finished", Status: "success", StartedAt: stale, FinishedAt: &completedAt, DurationMs: 120000},
	}
	for _, attempt := range attempts {
		attempt.ProjectID = "platform"
		if err := store.PutScheduleJobExecution(attempt); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		if err := store.RecoverScheduleJobs(cutoff, reason); err != nil {
			t.Fatal(err)
		}
	}
	read := func(trace string) domain.ScheduleJobExecution {
		t.Helper()
		row, ok := store.ScheduleJobExecution(domain.ScheduleJobExecutionID(trace))
		if !ok {
			t.Fatalf("execution %s disappeared", trace)
		}
		return row
	}
	for trace, want := range map[string]string{"attached": reason, "orphaned": "earlier diagnosis"} {
		row := read(trace)
		if row.Status != "failed" || row.Error != want || row.FinishedAt == nil || !row.FinishedAt.Equal(cutoff) || row.DurationMs != 180000 {
			t.Fatalf("%s was not recovered with the original identity and time: %+v", trace, row)
		}
	}
	for _, trace := range []string{"on-boundary", "fresh"} {
		row := read(trace)
		if row.Status != "running" || row.FinishedAt != nil {
			t.Fatalf("recovered an execution outside the cutoff: %+v", row)
		}
	}
	if row := read("finished"); row.Status != "success" || row.FinishedAt == nil || !row.FinishedAt.Equal(completedAt) {
		t.Fatalf("recovery changed a settled execution: %+v", row)
	}
	for id, status := range map[string]string{current: "failed", legacy: "success"} {
		job, ok := store.ScheduleJob(id)
		if !ok || job.LastStatus != status {
			t.Fatalf("job %s status changed incorrectly: %+v", id, job)
		}
	}
	stats, _ := store.ScheduleJobExecutionOverview([]string{current, legacy}, cutoff.Add(time.Hour))
	if stats.Finished != 3 || stats.Failed != 2 || stats.Success != 1 || stats.Running != 2 || stats.Total != 5 || stats.AvgMs != 160000 {
		t.Fatalf("recovery did not preserve exact dashboard counts and timings: %+v", stats)
	}
}
