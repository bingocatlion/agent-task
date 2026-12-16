// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/runstore"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func mysqlDispatchBatchFixture(t *testing.T, count int) ([2]*Store, mysqlDispatchScope, []*mysqlDispatchRequest) {
	t.Helper()
	stores, prefix := admissionMySQLStores(t)
	store := stores[0]
	scope := mysqlDispatchScope{project: prefix + "-project", runner: prefix + "-runner"}
	if err := store.PutProject(domain.Project{ID: scope.project, Name: "Batch project", OwnerID: 1}); err != nil {
		t.Fatal(err)
	}
	if err := store.PutRunner(domain.Runner{ID: scope.runner, Name: "Batch runner", OwnerUserID: 1}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := store.DB.Where("project_id = ?", scope.project).Delete(&runDispatchRow{}).Error; err != nil {
			t.Error(err)
		}
		if err := store.DB.Where("id = ?", scope.project).Delete(&projectRow{}).Error; err != nil {
			t.Error(err)
		}
		if err := store.DB.Where("id = ?", scope.runner).Delete(&runnerRow{}).Error; err != nil {
			t.Error(err)
		}
		if err := store.DB.Where("id = ?", runnerAdmissionBucketKey(scope.runner)).Delete(&runAdmissionLockRow{}).Error; err != nil {
			t.Error(err)
		}
	})
	ids := make([]string, count)
	group := make([]*mysqlDispatchRequest, count)
	for i := range group {
		ids[i] = fmt.Sprintf("%s-run-%02d", prefix, i)
		run := admissionMySQLRun(ids[i], scope.project)
		run.WorkflowID, run.Input = "simple-sop", fmt.Sprintf("batch input %d", i)
		run.ExecutionContext.ExecutionRunnerID = scope.runner
		run.ExecutionContext.ExecutionMode, run.ExecutionContext.ExecutionPinned = domain.ExecutionModeRunner, true
		run.ExecutionContext.ResponsibleUserID = 1
		run.CreatedAt = run.CreatedAt.Add(time.Duration(i) * time.Millisecond)
		run.OwnerInstanceID, run.LeaseUntil, run.Generation = "batch-control", time.Now().UTC().Add(time.Minute), 1
		run.Nodes["proof"] = &domain.NodeRun{NodeID: "proof", Status: "pending"}
		run.Events = []domain.RunEvent{{ID: "started", RunID: run.ID, Type: "run.started", Timestamp: run.CreatedAt}}
		entry := runDispatchRow{ProjectID: scope.project, DispatchKey: fmt.Sprintf("d_%d", i),
			Fingerprint: strings.Repeat("a", 64), RunID: run.ID}
		group[i] = &mysqlDispatchRequest{run: run, entry: entry, done: make(chan mysqlDispatchOutcome, 1)}
	}
	admissionMySQLCleanup(t, store, ids)
	return stores, scope, group
}

func TestMySQLDispatchedRunStateMatchesDurableGraph(t *testing.T) {
	stores, scope, group := mysqlDispatchBatchFixture(t, 2)
	first, peer := stores[0], stores[1]
	if err := first.SetRunnerRunLimit(scope.runner, 1); err != nil {
		t.Fatal(err)
	}
	var committed []domain.Run
	for i, req := range group {
		run := req.run
		run.OwnerInstanceID, run.LeaseUntil, run.Generation = "", time.Time{}, 0
		run.Nodes["secondary"] = &domain.NodeRun{NodeID: "secondary", Status: "pending"}
		for j := range 11 {
			run.Events = append(run.Events, domain.RunEvent{ID: fmt.Sprintf("event-%d", j), RunID: run.ID,
				Type: domain.RunEventSandboxSelected, Timestamp: run.CreatedAt.Add(time.Duration(j) * time.Nanosecond)})
		}
		stored, created, err := first.CreateDispatchedRunContext(t.Context(), run, runstore.Dispatch{
			ProjectID: req.entry.ProjectID, DispatchKey: req.entry.DispatchKey, Fingerprint: req.entry.Fingerprint,
		})
		if err != nil || !created || stored.AdmissionState != []string{"held", "queued"}[i] {
			t.Fatalf("initial SQL dispatch %d: state=%q new=%t err=%v", i, stored.AdmissionState, created, err)
		}
		committed = append(committed, stored)
		want, found := peer.RunState(stored.ID)
		got, ok := first.ReadDispatchedRunState(t.Context(), stored)
		if !ok || !found || !reflect.DeepEqual(got, want) {
			t.Fatalf("compact dispatch state differs from the full read: ok=%t found=%t\n got: %#v\nwant: %#v", ok, found, got, want)
		}
		if i == 1 && (got.Events[0].Type != "run.queued" || got.QueueEnteredAt.IsZero()) {
			t.Fatal("queued dispatch lost its durable admission event and timestamp")
		}
	}
	if err := peer.TryAcquireRunLease(committed[0].ID, "peer-worker", 1, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, ok := first.ReadDispatchedRunState(t.Context(), committed[0]); ok {
		t.Fatal("compact state accepted a run after a peer Worker acquired its lease")
	}
	if run, ok := first.RunState(committed[0].ID); !ok || run.Generation != 1 || run.OwnerInstanceID != "peer-worker" {
		t.Fatal("full state did not reflect the peer's original Run lease")
	}
	if err := peer.DB.Create(&runArtifactRow{ID: committed[1].ID + "-file", RunID: committed[1].ID, Content: "durable content"}).Error; err != nil {
		t.Fatal(err)
	}
	if _, ok := first.ReadDispatchedRunState(t.Context(), committed[1]); ok {
		t.Fatal("compact state omitted an artifact written by another connection")
	}
	if run, ok := first.RunState(committed[1].ID); !ok || len(run.Artifacts) != 1 || run.Artifacts[0].Content != "durable content" {
		t.Fatal("full state did not retain the original artifact body")
	}
}

func TestMySQLDispatchBatchesWaitingPinnedStarts(t *testing.T) {
	stores, scope, group := mysqlDispatchBatchFixture(t, 24)
	first, peer := stores[0], stores[1]
	if err := first.SetRunnerRunLimit(scope.runner, 2); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	holder := peer.DB.WithContext(ctx).Begin(peer.admissionTxOptions()...)
	if holder.Error != nil {
		t.Fatal(holder.Error)
	}
	defer holder.Rollback()
	if err := lockAdmissionGate(peer.deps, holder, runnerAdmissionBucketKey(scope.runner)); err != nil {
		t.Fatal(err)
	}

	launch := func(i int) {
		req := group[i]
		go func() {
			run, created, err := first.CreateDispatchedRunContext(ctx, req.run, runstore.Dispatch{
				ProjectID: req.entry.ProjectID, DispatchKey: req.entry.DispatchKey, Fingerprint: req.entry.Fingerprint,
			})
			req.done <- mysqlDispatchOutcome{run: run, created: created, err: err}
		}()
	}
	waitFor := func(predicate func() bool) {
		t.Helper()
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for !predicate() {
			select {
			case <-ctx.Done():
				t.Fatal("pinned dispatches did not reach the expected batch lane state")
			case <-ticker.C:
			}
		}
	}
	waiters := func() int {
		lanes := &first.mysqlDispatch
		lanes.mu.Lock()
		defer lanes.mu.Unlock()
		if lane := lanes.lanes[scope]; lane != nil {
			return len(lane.waiters)
		}
		return -1
	}

	var writes atomic.Int32
	callbacks := first.DB.Callback().Create()
	if err := callbacks.Before("gorm:create").Register("test:mysql_dispatch_group_insert", func(tx *gorm.DB) {
		if tx.Statement.Table == "run_dispatch_keys" {
			writes.Add(1)
		}
	}); err != nil {
		t.Fatal(err)
	}
	launch(0)
	waitFor(func() bool { return waiters() == 0 })
	for i := 1; i < len(group); i++ {
		launch(i)
		waitFor(func() bool { return waiters() == i })
	}
	if got := writes.Load(); got != 0 {
		t.Fatalf("receipt insert escaped the SQL bucket lock: %d writes", got)
	}
	if err := holder.Commit().Error; err != nil {
		t.Fatal(err)
	}
	for i, req := range group {
		select {
		case out := <-req.done:
			if !out.created || out.err != nil || out.run.ID != req.run.ID {
				t.Fatalf("request %d: id=%s, created=%v, err=%v", i, out.run.ID, out.created, out.err)
			}
		case <-ctx.Done():
			t.Fatal("pinned dispatch did not finish")
		}
		status, state, event := "running", "held", "run.started"
		if i >= 2 {
			status, state, event = "queued", "queued", "run.queued"
		}
		stored := admissionMySQLState(t, peer, req.run.ID, status)
		if stored.AdmissionState != state || !stored.ConcurrencyExempt || stored.Revision != 1 || stored.Generation != 1 ||
			stored.Input != req.run.Input || stored.Nodes["proof"] == nil || len(stored.Events) != 1 || stored.Events[0].Type != event {
			t.Fatalf("request %d persisted an unexpected snapshot: %+v", i, stored)
		}
		if status == "running" && (stored.OwnerInstanceID != req.run.OwnerInstanceID || stored.LeaseUntil.IsZero()) {
			t.Fatalf("request %d lost its lease: %+v", i, stored)
		}
		if status == "queued" && (stored.OwnerInstanceID != "" || !stored.LeaseUntil.IsZero() || stored.QueueEnteredAt.IsZero()) {
			t.Fatalf("request %d retained a lease before admission: %+v", i, stored)
		}
		replay, err := peer.RunForDispatch(scope.project, req.entry.DispatchKey, req.entry.Fingerprint)
		if replay.ID != req.run.ID || err != nil {
			t.Fatalf("request %d receipt does not resolve across stores: id=%s err=%v", i, replay.ID, err)
		}
	}
	if got := writes.Load(); got != 2 {
		t.Fatalf("%d arrivals should share two receipt insert statements, got %d", len(group), got)
	}
	// When a slot becomes available, an older queue must keep its place ahead
	// of a newly dispatched run even before the promoter has run.
	running := admissionMySQLState(t, peer, group[0].run.ID, "running")
	running.Status = "succeeded"
	if err := peer.PutRun(running); err != nil {
		t.Fatal(err)
	}
	req := group[0]
	recent := req.run
	recent.ID += "-late"
	admissionMySQLCleanup(t, peer, []string{recent.ID})
	_, created, err := first.CreateDispatchedRunContext(ctx, recent, runstore.Dispatch{
		ProjectID: scope.project, DispatchKey: "d_late", Fingerprint: req.entry.Fingerprint,
	})
	if !created || err != nil {
		t.Fatalf("later dispatch: created=%v, err=%v", created, err)
	}
	admissionMySQLState(t, peer, recent.ID, "queued")
}

func TestMySQLDispatchBatchResolvesSealedAndDuplicateKeysAfterRollback(t *testing.T) {
	stores, scope, group := mysqlDispatchBatchFixture(t, 4)
	first, peer := stores[0], stores[1]
	if _, err := peer.SealRunDispatch(scope.project, group[0].entry.DispatchKey); !errors.Is(err, runstore.ErrRunDispatchSealed) {
		t.Fatalf("seal failed: %v", err)
	}
	group[2].entry.DispatchKey = group[1].entry.DispatchKey
	group[3].entry.DispatchKey, group[3].entry.Fingerprint = group[1].entry.DispatchKey, strings.Repeat("b", 64)

	first.executeMySQLDispatchGroup(scope, group)
	for i, req := range group {
		result := <-req.done
		switch i {
		case 0:
			if result.created || !errors.Is(result.err, runstore.ErrRunDispatchSealed) {
				t.Fatalf("sealed receipt: %+v", result)
			}
		case 1:
			if !result.created || result.err != nil || result.run.ID != req.run.ID {
				t.Fatalf("fresh receipt: %+v", result)
			}
		case 2:
			if result.created || result.err != nil || result.run.ID != group[1].run.ID {
				t.Fatalf("matching replay: %+v", result)
			}
		case 3:
			if result.created || !errors.Is(result.err, runstore.ErrRunDispatchConflict) {
				t.Fatalf("conflicting replay: %+v", result)
			}
		}
		if stored, err := peer.RunWithNodes(req.run.ID); err != nil || (stored.ID != "") != (i == 1) {
			t.Fatalf("request %d stored run %q: %v", i, stored.ID, err)
		}
	}
}

func TestMySQLDispatchBatchHonorsArchiveAndRollsBackReceipts(t *testing.T) {
	stores, scope, group := mysqlDispatchBatchFixture(t, 2)
	first, peer := stores[0], stores[1]
	archive := archiveCommandFor(t, peer)
	result, err := archive.ArchiveProject(t.Context(), projectstore.ArchiveRequest{ProjectID: scope.project, ActorID: 1, At: time.Now()})
	if err != nil || result.Project.ArchivedAt == nil {
		t.Fatalf("archive fixture: %+v, %v", result, err)
	}

	first.executeMySQLDispatchGroup(scope, group)
	for _, req := range group {
		out := <-req.done
		if out.created || !errors.Is(out.err, projectstore.ErrProjectArchived) {
			t.Fatalf("archived batch produced %+v", out)
		}
		if _, err := peer.RunForDispatch(scope.project, req.entry.DispatchKey, ""); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			t.Fatalf("rolled back receipt still exists: %v", err)
		}
		if stored, err := peer.RunWithNodes(req.run.ID); err != nil || stored.ID != "" {
			t.Fatalf("archived dispatch stored run %q: %v", stored.ID, err)
		}
	}
}

var errMySQLCommitReplyLost = errors.New("test lost the MySQL commit reply")

type mysqlDispatchCommitFaultPool struct {
	*sql.DB
	commits atomic.Int32
}

func (p *mysqlDispatchCommitFaultPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	tx, err := p.DB.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &mysqlDispatchCommitFaultTx{Tx: tx, commits: &p.commits}, nil
}

type mysqlDispatchCommitFaultTx struct {
	*sql.Tx
	commits *atomic.Int32
}

func (tx *mysqlDispatchCommitFaultTx) Commit() error {
	tx.commits.Add(1)
	if err := tx.Tx.Commit(); err != nil {
		return err
	}
	return errMySQLCommitReplyLost
}

func TestMySQLDispatchBatchDoesNotRetryWithoutCommitReply(t *testing.T) {
	stores, scope, group := mysqlDispatchBatchFixture(t, 2)
	baseDB, err := stores[0].DB.DB()
	if err != nil {
		t.Fatal(err)
	}
	pool := &mysqlDispatchCommitFaultPool{DB: baseDB}
	db, err := gorm.Open(mysql.New(mysql.Config{Conn: pool}), &gorm.Config{
		TranslateError: true,
		Logger:         logger.Default.LogMode(logger.Silent),
	})
	if err != nil {
		t.Fatal(err)
	}
	writer := newStore(db)
	writer.executeMySQLDispatchGroup(scope, group)
	for _, req := range group {
		out := <-req.done
		if !errors.Is(out.err, errMySQLCommitReplyLost) || out.created {
			t.Fatalf("lost commit reply produced %+v", out)
		}
		durable, err := stores[1].RunForDispatch(scope.project, req.entry.DispatchKey, req.entry.Fingerprint)
		if err != nil || durable.ID != req.run.ID {
			t.Fatalf("durable receipt after lost reply: id=%q, err=%v", durable.ID, err)
		}
	}
	if got := pool.commits.Load(); got != 1 {
		t.Fatalf("expected one commit attempt for the group, got %d", got)
	}
}
