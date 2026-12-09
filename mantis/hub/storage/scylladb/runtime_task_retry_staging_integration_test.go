//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestLiveScyllaTenantPublishesAtMostTenReadySingleTasks(t *testing.T) {
	_, writer, peer := liveRuntimeRaceStores(t)
	key, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	before, err := peer.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	calls := make([]*queuedTaskCreation, 0, maxGroupedSingleTasks+1)
	for i := range maxGroupedSingleTasks + 1 {
		input := taskBatch(key, testAgentBearer, fmt.Sprintf("ready-native-%d", i))
		call := testQueuedTaskCreation(t, ctx, input)
		if i < maxGroupedTaskCommands {
			call.status.Store(taskCreationAdmitted)
		}
		calls = append(calls, call)
	}
	writer.taskCreations.pending = map[string][]*queuedTaskCreation{
		key.Tenant: append([]*queuedTaskCreation(nil), calls[maxGroupedTaskCommands:]...),
	}
	waitForFixtureReplicaStop(t)
	started := time.Now()
	writer.publishTaskCreations(key.Tenant, calls[:maxGroupedTaskCommands:maxGroupedTaskCommands])
	published := time.Since(started)
	after, err := peer.Read(ctx, key.Tenant)
	if err != nil || after.head.revision != before.head.revision+1 {
		t.Fatalf("expected exactly one shared publication: before=%+v after=%+v err=%v", before.head, after.head, err)
	}
	for _, call := range calls[:maxGroupedSingleTasks] {
		select {
		case result := <-call.done:
			rows, err := peer.CreateRuntimeTasks(ctx, call.command.input)
			if err != nil || result.err != nil || len(rows) != 1 || !reflect.DeepEqual(rows, result.tasks) {
				t.Fatalf("independent CQL session could not replay the original task: %v, %v", err, result.err)
			}
		default:
			t.Fatal("one of the ten admitted commands did not return a result")
		}
	}
	if !reflect.DeepEqual(writer.taskCreations.pending[key.Tenant], calls[maxGroupedSingleTasks:]) {
		t.Fatal("the eleventh request did not remain queued")
	}
	board, err := peer.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil || len(board.Tasks) != maxGroupedSingleTasks {
		t.Fatalf("expected ten durable tasks after replays: %v (%d tasks)", err, len(board.Tasks))
	}
	t.Logf("shared publication of ten commands: %.2f ms; all ten receipts verified", float64(published)/float64(time.Millisecond))
}

type taskRetryObservation struct {
	*stagedHeadBackend
	mu      sync.Mutex
	inserts map[string]int
	changes int
}

func (db *taskRetryObservation) compareProtection(ctx context.Context, tenant string, previous int64, next tenantProtectionState) (bool, error) {
	applied, err := db.cqlCatalog.compareProtection(ctx, tenant, previous, next)
	if applied && err == nil {
		db.changes++
	}
	return applied, err
}

func (db *taskRetryObservation) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	db.mu.Lock()
	db.inserts[ref]++
	db.mu.Unlock()
	return db.cqlCatalog.insertNode(ctx, tenant, ref, body)
}

func (db *taskRetryObservation) insertNodeGroup(ctx context.Context, tenant string, refs []string, bodies map[string][]byte) (bool, error) {
	db.mu.Lock()
	for _, ref := range refs {
		db.inserts[ref]++
	}
	db.mu.Unlock()
	return db.cqlCatalog.insertNodeGroup(ctx, tenant, refs, bodies)
}

func TestLiveScyllaTenantRetriesTaskCreationUsingVerifiedStage(t *testing.T) {
	backend, writer, peer := liveRuntimeRaceStores(t)
	project, other := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	input := taskBatch(project, testAgentBearer, "retry-staged-task")
	observed := &taskRetryObservation{stagedHeadBackend: backend, inserts: make(map[string]int)}
	writer.db = observed
	var originalRef, originalID string
	var attemptsBeforeRetry int
	backend.before = func(_, next tenantHead) {
		view := Snapshot{store: writer, tenant: project.Tenant, head: next, readScope: &snapshotReadScope{}}
		receipt, found, err := record[taskReceipt](ctx, view, taskCreationReceiptKey(input, "agent"))
		if err != nil || !found || receipt.Single == nil || receipt.Single.ID == "" {
			t.Fatalf("first proposal had no staged response: %+v, %v", receipt, err)
		}
		result := *receipt.Single
		key := taskRecordKey(project.Project, result.ID)
		_, ref, leaf, err := (nodeTree{snapshot: view}).walk(ctx, next.root, keyDigest(key))
		if err != nil || leaf.Key != key {
			t.Fatalf("first proposal had no verified task node: %v", err)
		}
		originalRef, originalID = ref, result.ID
		attemptsBeforeRetry = observed.inserts[ref]
		tasks, err := peer.CreateRuntimeTasks(ctx, taskBatch(other, testOwnerBearer, "concurrent-commit"))
		if err != nil || len(tasks) != 1 {
			t.Fatalf("peer could not commit before the first comparison: %v", err)
		}
	}
	tasks, err := writer.CreateRuntimeTasks(ctx, input)
	if err != nil || len(tasks) != 1 || tasks[0].ID != originalID || !backend.compared || backend.applied {
		t.Fatalf("retry lost the original task or the fixture did not race: %+v, %v", tasks, err)
	}
	if attemptsBeforeRetry < 1 || observed.inserts[originalRef] != attemptsBeforeRetry {
		t.Fatal("the retry repeated conditional staging for the original immutable task node")
	}
	if observed.changes != 5 {
		t.Errorf("writer used %d protection commits, want reservation, two witnesses, exchange and cleanup", observed.changes)
	}
	replay, err := peer.CreateRuntimeTasks(ctx, input)
	if err != nil || len(replay) != 1 || replay[0].ID != originalID {
		t.Fatalf("the independent session did not replay the original task: %+v, %v", replay, err)
	}
}
