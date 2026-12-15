package repo

import (
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/observability"
	"agentflow/internal/runstore"

	"github.com/go-sql-driver/mysql"
)

func TestQueryRunLogsPagesNewestThenOlder(t *testing.T) {
	s := openSQLiteRunPagesFixture(t)
	testQueryRunLogsPagesNewestThenOlder(t, s)
}

func openSQLiteRunPagesFixture(t *testing.T) *Store {
	t.Helper()
	path := filepath.Join(t.TempDir(), "execution.sqlite")
	if _, err := executionstorage.MigrateSQLite(t.Context(), path); err != nil {
		t.Fatal(err)
	}
	s, err := OpenSQLite(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func testQueryRunLogsPagesNewestThenOlder(t *testing.T, s *Store) {
	t.Helper()
	var timeline runstore.Timeline = s.RunsRepo
	run := domain.Run{ID: "run-logs", Status: "succeeded", Nodes: map[string]*domain.NodeRun{}, LogSequence: 250}
	for i := 1; i <= 250; i++ {
		node := "fix"
		if i <= 120 {
			node = "comments"
		}
		run.Logs = append(run.Logs, domain.LogRecord{ID: "l", Sequence: int64(i), Body: node, Context: domain.TelemetryContext{NodeID: node}})
	}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	view, ok := s.RunView(run.ID)
	if !ok || len(view.Logs) != 0 {
		t.Fatalf("RunView should omit logs: ok=%v n=%d", ok, len(view.Logs))
	}
	latest, err := timeline.QueryRunLogs(run.ID, "comments", 0, 0, false, false, 100)
	if err != nil {
		t.Fatal(err)
	}
	if !latest.HasMore || len(latest.Logs) != 100 || latest.Logs[0].Sequence != 21 || latest.Logs[99].Sequence != 120 {
		t.Fatalf("latest comments page = seq %d-%d hasMore=%v n=%d", latest.Logs[0].Sequence, latest.Logs[len(latest.Logs)-1].Sequence, latest.HasMore, len(latest.Logs))
	}
	older, err := timeline.QueryRunLogs(run.ID, "comments", 0, latest.NextBefore, false, true, 100)
	if err != nil {
		t.Fatal(err)
	}
	if older.HasMore || len(older.Logs) != 20 || older.Logs[0].Sequence != 1 || older.Logs[19].Sequence != 20 {
		t.Fatalf("older comments page = n=%d hasMore=%v first=%d last=%d", len(older.Logs), older.HasMore, older.Logs[0].Sequence, older.Logs[len(older.Logs)-1].Sequence)
	}
	fromStart, err := timeline.QueryRunLogs(run.ID, "fix", 0, 0, true, false, 100)
	if err != nil {
		t.Fatal(err)
	}
	if !fromStart.HasMore || len(fromStart.Logs) != 100 || fromStart.Logs[0].Sequence != 121 {
		t.Fatalf("after=0 fix page = %+v", fromStart)
	}
	next, err := timeline.QueryRunLogs(run.ID, "fix", fromStart.NextAfter, 1, true, true, 100)
	if err != nil || next.HasMore || len(next.Logs) != 30 || next.NextBefore != 221 || next.NextAfter != 250 || next.Sequence != 250 {
		t.Fatalf("after cursor must take precedence over before: %+v (%v)", next, err)
	}
	snapshot, ok := timeline.RunStreamView(run.ID)
	if !ok || len(snapshot.Logs) != 80 || snapshot.Logs[0].Sequence != 171 || snapshot.LogSequence != 250 {
		t.Fatalf("stream snapshot uses a bounded tail: logs=%d sequence=%d ok=%v", len(snapshot.Logs), snapshot.LogSequence, ok)
	}
}

func TestQueryRunTelemetryFiltersAdapter(t *testing.T) {
	testQueryRunTelemetryFiltersAdapter(t, openSQLiteRunPagesFixture(t))
}

func TestPostgresExecutionRunPages(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_POSTGRES_PAGES_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_POSTGRES_PAGES_DSN to a fresh PostgreSQL execution fixture")
	}
	s, err := OpenPostgresTest(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	t.Run("logs", func(t *testing.T) { testQueryRunLogsPagesNewestThenOlder(t, s) })
	t.Run("telemetry", func(t *testing.T) { testQueryRunTelemetryFiltersAdapter(t, s) })
}

func TestMySQLExecutionRunPages(t *testing.T) {
	dsn := os.Getenv("MANTIS_EXECUTION_TEST_MYSQL_PAGES_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_EXECUTION_TEST_MYSQL_PAGES_DSN to a fresh MySQL execution fixture")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal("invalid MySQL fixture configuration")
	}
	host, _, err := net.SplitHostPort(cfg.Addr)
	if err != nil || cfg.Net != "tcp" || host != "127.0.0.1" || !strings.HasPrefix(cfg.DBName, "mantis_test_") {
		t.Fatal("MySQL run pages fixture requires a fresh mantis_test_* database on 127.0.0.1")
	}
	db, err := executionstorage.ConnectMySQL(t.Context(), dsn, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	var count int64
	if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = DATABASE()").Scan(&count); err != nil || count != 0 {
		t.Fatalf("MySQL run pages fixture must be empty: tables=%d error=%v", count, err)
	}
	if _, err := executionstorage.ApplyMySQL(t.Context(), db, true, PrepareMySQLExecution); err != nil {
		t.Fatal(err)
	}
	s, err := OpenMySQLExecution(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	t.Run("logs", func(t *testing.T) { testQueryRunLogsPagesNewestThenOlder(t, s) })
	t.Run("telemetry", func(t *testing.T) { testQueryRunTelemetryFiltersAdapter(t, s) })
}

func testQueryRunTelemetryFiltersAdapter(t *testing.T, s *Store) {
	t.Helper()
	var timeline runstore.Timeline = s.RunsRepo
	run := domain.Run{ID: "run-tel", Status: "succeeded", Nodes: map[string]*domain.NodeRun{}, TelemetrySequence: 6, Telemetry: []domain.TelemetryEvent{
		{ID: "event-1", Sequence: 1, NodeID: "fix", Message: "live", Source: domain.TelemetrySource{Adapter: "anthropic-stream-v1"}},
		{Sequence: 2, NodeID: "fix", Message: "hook", Source: domain.TelemetrySource{Adapter: observability.AdapterLegacyHooks}},
		{Sequence: 3, NodeID: "fix", Message: "otel", Source: domain.TelemetrySource{Adapter: observability.AdapterLegacyOTEL}},
		{Sequence: 4, NodeID: "fix", Message: "old event without adapter"},
		{Sequence: 5, NodeID: "fix", Message: "new hook", Source: domain.TelemetrySource{Adapter: observability.AdapterHooks}},
		{Sequence: 6, NodeID: "review", Message: "different node", Source: domain.TelemetrySource{Adapter: observability.AdapterOTEL}},
	}}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		adapter     string
		first, last int64
	}{
		{"live", 1, 4}, {"hooks", 2, 5}, {"otel", 3, 3},
	} {
		page, err := timeline.QueryRunTelemetry(run.ID, "fix", tc.adapter, 0, 0, false, false, 100)
		wantCount := 2
		if tc.first == tc.last {
			wantCount = 1
		}
		if err != nil || page.HasMore || page.Sequence != 6 || len(page.Events) != wantCount || page.NextBefore != tc.first || page.NextAfter != tc.last {
			t.Fatalf("%s page = %+v (%v)", tc.adapter, page, err)
		}
	}
	first, err := timeline.QueryRunTelemetry(run.ID, "fix", "hooks", 0, 0, true, false, 1)
	if err != nil || !first.HasMore || len(first.Events) != 1 || first.NextAfter != 2 {
		t.Fatalf("first hook page = %+v (%v)", first, err)
	}
	next, err := timeline.QueryRunTelemetry(run.ID, "fix", "hooks", first.NextAfter, 0, true, false, 1)
	if err != nil || next.HasMore || len(next.Events) != 1 || next.NextAfter != 5 {
		t.Fatalf("second hook page = %+v (%v)", next, err)
	}
	if !timeline.TelemetryEventExists(run.ID, "event-1") || timeline.TelemetryEventExists("different-run", "event-1") {
		t.Fatal("observation lookup did not match the persisted run scope")
	}
}

func TestSQLiteRunTimelineSkipsMalformedPayloadsBeforePaging(t *testing.T) {
	s := openSQLiteRunPagesFixture(t)
	const id = "sqlite-corrupt-timeline"
	run := domain.Run{ID: id, Status: "succeeded", LogSequence: 3, TelemetrySequence: 3}
	for sequence := int64(1); sequence <= 3; sequence++ {
		run.Logs = append(run.Logs, domain.LogRecord{Sequence: sequence, Context: domain.TelemetryContext{NodeID: "fix"}})
		event := domain.TelemetryEvent{Sequence: sequence, NodeID: "fix"}
		if sequence == 3 {
			event.ID = "saved-event"
		}
		run.Telemetry = append(run.Telemetry, event)
	}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	if err := s.DB.Model(&runLogRow{}).Where("run_id = ? AND seq = 2", id).Update("payload", []byte("{truncated")).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.DB.Model(&runTelemetryRow{}).Where("run_id = ? AND seq = 2", id).Update("payload", []byte("{truncated")).Error; err != nil {
		t.Fatal(err)
	}
	logs, err := s.QueryRunLogs(id, "fix", 0, 0, true, false, 2)
	if err != nil || logs.HasMore || len(logs.Logs) != 2 || logs.NextBefore != 1 || logs.NextAfter != 3 {
		t.Fatalf("corrupt payload interrupted the log page: %+v (%v)", logs, err)
	}
	events, err := s.QueryRunTelemetry(id, "fix", "live", 0, 0, true, false, 2)
	if err != nil || events.HasMore || len(events.Events) != 2 || events.NextBefore != 1 || events.NextAfter != 3 {
		t.Fatalf("corrupt payload interrupted the telemetry page: %+v (%v)", events, err)
	}
	if !s.TelemetryEventExists(id, "saved-event") {
		t.Fatal("a damaged row prevented finding a later persisted ID")
	}
}

func TestAdapterSQLKeepsLegacyHooksAndOTLPVisible(t *testing.T) {
	hooks := adapterSQLFilter("hooks", "adapter")
	if hooks.clause != " AND adapter IN (?, ?)" || len(hooks.args) != 2 {
		t.Fatalf("hooks SQL filter = %+v", hooks)
	}
	otel := adapterSQLFilter("otel", "adapter")
	if otel.clause != " AND adapter IN (?, ?)" || len(otel.args) != 2 {
		t.Fatalf("OTLP SQL filter = %+v", otel)
	}
	live := adapterSQLFilter("live", "adapter")
	if live.clause != " AND adapter NOT IN (?, ?, ?, ?)" || len(live.args) != 4 {
		t.Fatalf("live SQL filter = %+v", live)
	}
}

func TestArtifactReturnsSingleFileWithoutHydratingRun(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	run := domain.Run{ID: "run-art", Status: "succeeded", Nodes: map[string]*domain.NodeRun{}, Artifacts: []domain.Artifact{
		{ID: "a1", Name: "fix-report", Path: "fix-report.md", Content: "hello artifact", Size: 14},
	}}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	got, ok := s.Artifact("run-art", "a1")
	if !ok || got.Content != "hello artifact" {
		t.Fatalf("artifact = ok=%v %#v", ok, got)
	}
	view, ok := s.RunView("run-art")
	if !ok || (len(view.Artifacts) > 0 && view.Artifacts[0].Content != "") {
		t.Fatalf("RunView leaked artifact content: %#v", view.Artifacts)
	}
}

func TestDumpRunLogsWalksPagesInOrder(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	run := domain.Run{ID: "run-dump-all", Status: "succeeded", Nodes: map[string]*domain.NodeRun{}, LogSequence: 250}
	for i := 1; i <= 250; i++ {
		run.Logs = append(run.Logs, domain.LogRecord{Sequence: int64(i), Body: "line", Context: domain.TelemetryContext{NodeID: "fix"}})
	}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	got, err := s.DumpRunLogs("run-dump-all", "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 250 || got[0].Sequence != 1 || got[249].Sequence != 250 {
		t.Fatalf("dump n=%d first=%d last=%d", len(got), got[0].Sequence, got[len(got)-1].Sequence)
	}
}

func TestRunSummariesKeepSnapshotNameOnly(t *testing.T) {
	s, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	run := domain.Run{
		ID: "run-snap-name", WorkflowID: "sop-sandbox", Status: "succeeded",
		WorkflowSnapshot: domain.WorkflowDefinition{
			ID: "sop-sandbox", Name: "Issue修复·沙箱",
			Nodes: []domain.WorkflowNode{{ID: "comments", Name: "评论", Script: "echo secret"}},
		},
		Nodes: map[string]*domain.NodeRun{"comments": {NodeID: "comments", Status: "succeeded", Output: "big"}},
	}
	if err := s.PutRun(run); err != nil {
		t.Fatal(err)
	}
	summaries, err := s.RunSummaries()
	if err != nil {
		t.Fatal(err)
	}
	var summary *domain.Run
	for i := range summaries {
		if summaries[i].ID == run.ID {
			summary = &summaries[i]
			break
		}
	}
	if summary == nil {
		t.Fatal("summary missing")
	}
	if summary.WorkflowSnapshot.ID != "sop-sandbox" || summary.WorkflowSnapshot.Name != "Issue修复·沙箱" {
		t.Fatalf("summary snapshot identity: %+v", summary.WorkflowSnapshot)
	}
	if len(summary.WorkflowSnapshot.Nodes) != 0 || summary.Nodes["comments"].Output != "" {
		t.Fatalf("summary transferred the graph or node output: %+v", summary.WorkflowSnapshot)
	}
}
