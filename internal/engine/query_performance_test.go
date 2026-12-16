package engine

import (
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runstore"
	"agentflow/internal/runtime"

	"gorm.io/gorm"
)

func TestSubscriptionSkipsUnchangedRunPayloads(t *testing.T) {
	t.Parallel()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := s.PutRun(domain.Run{ID: "poll-query", Status: "succeeded", Nodes: map[string]*domain.NodeRun{}}); err != nil {
		t.Fatal(err)
	}
	var childReads atomic.Int64
	if err := s.DB.Callback().Query().After("gorm:query").Register("count_poll_children", func(tx *gorm.DB) {
		switch tx.Statement.Table {
		case "run_nodes", "run_artifacts", "run_logs", "run_telemetry":
			childReads.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	e := New(s, runtime.NewManager(filepath.Join(t.TempDir(), "workspaces")))
	updates, cancel, err := e.Subscribe("poll-query")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	initial := <-updates
	before := childReads.Load()
	select {
	case <-updates:
		t.Fatal("unchanged revision was republished")
	case <-time.After(750 * time.Millisecond):
	}
	if childReads.Load() != before {
		t.Fatal("idle subscription reread run payloads")
	}
	if err := s.DB.Exec("UPDATE runs SET revision=revision+1, status='failed' WHERE id=?", "poll-query").Error; err != nil {
		t.Fatal(err)
	}
	select {
	case next := <-updates:
		if next.Revision != initial.Revision+1 || next.Status != "failed" {
			t.Fatal("external update was not observed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("subscription did not observe revision change")
	}
}

func TestRunUpdateLoadsStreamOnlyForSubscribers(t *testing.T) {
	t.Parallel()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	const runID = "stream-update"
	if err := s.PutRun(domain.Run{ID: runID, Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	var streamReads atomic.Int64
	if err := s.DB.Callback().Query().After("gorm:query").Register("count_worker_stream_reads", func(tx *gorm.DB) {
		if tx.Statement.Table == "run_logs" {
			streamReads.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	e := New(s, runtime.NewManager(t.TempDir()))
	if err := e.updateRunErr(runID, func(run *domain.Run) { run.HumanContext = "before subscribing" }); err != nil {
		t.Fatal(err)
	}
	if got := streamReads.Load(); got != 0 {
		t.Fatalf("write without subscribers loaded %d stream snapshots", got)
	}
	updates, cancel, err := e.Subscribe(runID)
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	initial := <-updates
	if initial.HumanContext != "before subscribing" {
		t.Fatalf("initial snapshot missed a committed update: %+v", initial)
	}
	if err := e.updateRunErr(runID, func(run *domain.Run) { run.HumanContext = "with subscriber" }); err != nil {
		t.Fatal(err)
	}
	select {
	case updated := <-updates:
		if updated.Revision != initial.Revision+1 || updated.HumanContext != "with subscriber" {
			t.Fatalf("wrong active update: %+v", updated)
		}
	default:
		t.Fatal("run update did not deliver its committed snapshot to the active subscriber")
	}
}

type pausedInitialRunSnapshot struct {
	runstore.Timeline
	pause    atomic.Bool
	started  chan struct{}
	register chan struct{}
}

func (s *pausedInitialRunSnapshot) RunStreamView(id string) (domain.Run, bool) {
	run, ok := s.Timeline.RunStreamView(id)
	if s.pause.CompareAndSwap(false, true) {
		close(s.started)
		<-s.register
	}
	return run, ok
}

func TestSubscriptionPollsWriteBetweenSnapshotAndRegistration(t *testing.T) {
	t.Parallel()
	s, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	const runID = "stream-registration"
	if err := s.PutRun(domain.Run{ID: runID, Status: "failed"}); err != nil {
		t.Fatal(err)
	}
	timeline := &pausedInitialRunSnapshot{Timeline: s.RunsRepo, started: make(chan struct{}), register: make(chan struct{}, 1)}
	t.Cleanup(func() { close(timeline.register) })
	e := New(s, runtime.NewManager(t.TempDir()))
	e.timelineStore = timeline
	type subscription struct {
		updates <-chan domain.Run
		cancel  func()
		err     error
	}
	subscribed := make(chan subscription)
	go func() {
		updates, cancel, err := e.Subscribe(runID)
		select {
		case subscribed <- subscription{updates: updates, cancel: cancel, err: err}:
		case <-t.Context().Done():
			if cancel != nil {
				cancel()
			}
		}
	}()
	select {
	case <-timeline.started:
	case <-time.After(3 * time.Second):
		t.Fatal("subscriber did not read its initial snapshot")
	}
	if err := e.updateRunErr(runID, func(run *domain.Run) { run.HumanContext = "during registration" }); err != nil {
		t.Fatal(err)
	}
	timeline.register <- struct{}{}
	var sub subscription
	select {
	case sub = <-subscribed:
	case <-time.After(3 * time.Second):
		t.Fatal("subscriber did not register")
	}
	if sub.err != nil {
		t.Fatal(sub.err)
	}
	defer sub.cancel()
	initial := <-sub.updates
	if initial.HumanContext != "" {
		t.Fatalf("expected the older initial snapshot, got %+v", initial)
	}
	select {
	case updated := <-sub.updates:
		if updated.Revision != initial.Revision+1 || updated.HumanContext != "during registration" {
			t.Fatalf("poll did not recover the committed update during registration: %+v", updated)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("poll did not deliver the update committed before registration finished")
	}
}
