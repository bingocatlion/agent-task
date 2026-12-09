// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func testQueuedTaskCreation(t *testing.T, ctx context.Context, input storage.RuntimeTaskBatch) *queuedTaskCreation {
	t.Helper()
	if err := storage.ValidateRuntimeTaskBatch(input); err != nil {
		t.Fatal(err)
	}
	fingerprint, _, err := input.CreationReceiptFingerprint()
	if err != nil {
		t.Fatal(err)
	}
	digest, err := input.CreationInputDigest()
	if err != nil {
		t.Fatal(err)
	}
	return &queuedTaskCreation{ctx: ctx, done: make(chan taskCreationOutcome, 1),
		command: newTaskCreationCommand(input, taskReceipt{Fingerprint: fingerprint, ContentDigest: digest, Count: len(input.Drafts)})}
}

type forbiddenTaskCreationContextKey struct{}

type observedTaskCreationReads struct {
	*observedBatchReadBackend
	forbiddenDirect map[string]int
}

func (db *observedTaskCreationReads) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	if ctx.Value(forbiddenTaskCreationContextKey{}) == true {
		db.forbiddenDirect[ref]++
	}
	return db.observedBatchReadBackend.readNode(ctx, tenant, ref)
}

func TestScyllaGroupedTaskPlanningBatchesVerifiedPathsAndPreservesAuthority(t *testing.T) {
	ctx := t.Context()
	db := &observedTaskCreationReads{
		observedBatchReadBackend: &observedBatchReadBackend{memoryTenantBackend: newMemoryTenantBackend()},
	}
	store := &TenantStore{db: db}
	key, neighbor := setupRuntimeFixture(t, store)
	replay := taskBatch(key, testAgentBearer, "original-task")
	stored, err := store.CreateRuntimeTasks(ctx, replay)
	if err != nil || len(stored) != 1 {
		t.Fatalf("seed the receipt and dependency: %v", err)
	}
	create := taskBatch(key, testOwnerBearer, "new-task")
	create.Drafts[0].DependsOn = []string{stored[0].ID}
	forbiddenCtx := context.WithValue(ctx, forbiddenTaskCreationContextKey{}, true)
	calls := []*queuedTaskCreation{
		testQueuedTaskCreation(t, ctx, replay),
		testQueuedTaskCreation(t, forbiddenCtx, taskBatch(neighbor, testAgentBearer, "outside-project")),
		testQueuedTaskCreation(t, ctx, create),
	}
	view, err := store.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := view.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	refs := make(map[string]string)
	for _, recordKey := range []string{
		credentialKey(testAgentBearer), "agent/agent", grantKey(key.Project, "agent"),
		"receipt/create-task/" + key.Project + "/agent/" + replay.RequestID,
		taskDirectoryKey(key.Project), taskDirectoryPageKey(key.Project, 0),
		taskRecordKey(key.Project, stored[0].ID), "project/" + neighbor.Project,
	} {
		_, ref, leaf, err := (nodeTree{snapshot: view}).walk(ctx, view.head.root, keyDigest(recordKey))
		if err != nil || leaf.Key != recordKey {
			t.Fatalf("read fixture record %q: %v", recordKey, err)
		}
		refs[recordKey] = ref
	}
	for _, sample := range []struct{ name, omit string }{
		{name: "shared quorum paths"},
		{name: "partial speculative read", omit: refs["project/"+neighbor.Project]},
	} {
		t.Run(sample.name, func(t *testing.T) {
			db.batched, db.direct, db.omit = make(map[string]int), make(map[string]int), sample.omit
			db.forbiddenDirect = make(map[string]int)
			tx := &runtimeMutation{snapshot: view}
			tx.snapshot.verifiedNodes = make(map[string]treeNode)
			out, err := planTaskCreations(ctx, tx, calls)
			if err != nil || len(out) != len(calls) {
				t.Fatalf("plan the grouped commands: %v", err)
			}
			if out[0].err != nil || !reflect.DeepEqual(out[0].tasks, stored) {
				t.Fatalf("original receipt did not replay: %+v", out[0])
			}
			assertRuntimeFault(t, out[1].err, "FORBIDDEN")
			if out[2].err != nil || len(out[2].tasks) != 1 || len(out[2].tasks[0].Dependencies) != 1 ||
				out[2].tasks[0].Dependencies[0].ID != stored[0].ID {
				t.Fatalf("creation lost its dependency: %+v", out[2])
			}
			if sample.omit == "" {
				for recordKey, ref := range refs {
					if db.batched[ref] != 1 || db.direct[ref] != 0 {
						t.Errorf("expected one batched and zero individual reads for %q, got %d/%d", recordKey, db.batched[ref], db.direct[ref])
					}
				}
			} else {
				// A permitted absent-key lookup can terminate at the omitted leaf
				// in the compressed tree. Count fallback reads by the denied call.
				if db.batched[sample.omit] != 1 || db.forbiddenDirect[sample.omit] != 0 {
					t.Errorf("omitted project leaf: batched reads=%d, denied command reads=%d",
						db.batched[sample.omit], db.forbiddenDirect[sample.omit])
				}
			}
		})
	}
}

func TestScyllaGroupedTaskCreationsKeepAuthorityReceiptsAndOrder(t *testing.T) {
	ctx := t.Context()
	db := newProtectionTestBackend()
	store := &TenantStore{db: nativeMutationProtectionFixture{protectionTestBackend: db, group: t.Name()}}
	key, neighbor := setupRuntimeFixture(t, store)
	if _, err := store.ImportRuntimePlan(ctx, checklistImport(t, key, "group", "- [ ] 1.1 Initial task\n", false)); err != nil {
		t.Fatal(err)
	}
	if _, err := runRuntimeMutation(ctx, store, key.Tenant, func(tx *runtimeMutation) (bool, error) {
		coordinate := credentialKey(testAgentBearer)
		token, _, err := record[runtimeCredential](ctx, tx.snapshot, coordinate)
		token.Channel = storage.CredentialChannelMCP
		if err != nil {
			return false, err
		}
		return true, tx.put(coordinate, token)
	}); err != nil {
		t.Fatal(err)
	}
	mcp := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelMCP)
	rest := storage.WithCredentialRequestChannel(ctx, storage.CredentialChannelREST)
	first := taskBatch(key, testAgentBearer, "same-command")
	first.Change = "group"
	first.Drafts = append(first.Drafts, storage.RuntimeTaskDraft{Ref: "followup", Title: "Followup", DependsRefs: []string{"task"}})
	modified := first
	modified.Drafts = []storage.RuntimeTaskDraft{{Ref: "task", Title: "Different content for the same key"}}
	missing := taskBatch(key, testOwnerBearer, "bad-prerequisite")
	missing.Change = "group"
	missing.Drafts[0].DependsOn = []string{"missing-task"}
	last := taskBatch(key, testOwnerBearer, "owner-command")
	last.Change = "group"
	other := taskBatch(neighbor, testOwnerBearer, "neighbor-command")
	calls := []*queuedTaskCreation{
		testQueuedTaskCreation(t, mcp, first),
		testQueuedTaskCreation(t, rest, first),
		testQueuedTaskCreation(t, mcp, first),
		testQueuedTaskCreation(t, mcp, modified),
		testQueuedTaskCreation(t, rest, missing),
		testQueuedTaskCreation(t, rest, last),
		testQueuedTaskCreation(t, rest, other),
	}
	before, err := store.Read(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	original, err := projectRecord(ctx, before, key.Project)
	if err != nil {
		t.Fatal(err)
	}
	store.publishTaskCreations(key.Tenant, calls)
	results := make([]taskCreationOutcome, len(calls))
	for i, call := range calls {
		results[i] = <-call.done
	}
	if first := results[0]; first.err != nil || len(first.tasks) != 2 || len(first.tasks[1].Dependencies) != 1 ||
		first.tasks[1].Dependencies[0].ID != first.tasks[0].ID {
		t.Fatalf("first command lost its dependency: %+v", first)
	}
	assertRuntimeFault(t, results[1].err, "FORBIDDEN")
	if results[2].err != nil || !reflect.DeepEqual(results[2].tasks, results[0].tasks) {
		t.Fatalf("duplicate was not replayed against the staged receipt: %+v", results[2])
	}
	assertRuntimeFault(t, results[3].err, "CONFLICT")
	assertRuntimeFault(t, results[4].err, "NOT_FOUND")
	for _, position := range []int{5, 6} {
		if len(results[position].tasks) != 1 || results[position].err != nil {
			t.Fatalf("legitimate command %d failed: %+v", position, results[position])
		}
	}

	after, err := store.Read(ctx, key.Tenant)
	if err != nil || after.head.revision != before.head.revision+1 {
		t.Fatalf("expected one shared publication: %+v, %v", after.head, err)
	}
	plan, found, err := record[runtimePlan](ctx, after, runtimePlanKey(key.Project, "group"))
	if err != nil || !found || plan.TaskCount != 4 {
		t.Fatalf("a rejected child changed the plan count: %+v, %t, %v", plan, found, err)
	}
	events, err := store.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, original.Cursor, true)
	if err != nil || len(events.Items) != 3 || events.Items[0].TaskID != results[0].tasks[0].ID ||
		events.Items[1].TaskID != results[0].tasks[1].ID || events.Items[2].TaskID != results[5].tasks[0].ID {
		t.Fatalf("grouped events lost task order or uniqueness: %+v, %v", events, err)
	}
	board, err := store.SnapshotRuntimeProject(mcp, key, testAgentBearer)
	if err != nil || len(board.Tasks) != 4 {
		t.Fatalf("grouped publication lost directory positions: %+v, %v", board, err)
	}
}

func TestScyllaGroupedTaskCreationSkipsCanceledQueuedRequest(t *testing.T) {
	key := storage.ProjectKey{Tenant: "tenant", Project: "project"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	skipped := testQueuedTaskCreation(t, ctx, taskBatch(key, testAgentBearer, "canceled"))
	active := testQueuedTaskCreation(t, t.Context(), taskBatch(key, testAgentBearer, "active"))
	queue := taskCreationQueue{pending: map[string][]*queuedTaskCreation{key.Tenant: {skipped, active}}}
	calls := queue.take(key.Tenant)
	if len(calls) != 1 || calls[0] != active || active.status.Load() != taskCreationAdmitted || skipped.status.Load() != taskCreationCanceled {
		t.Fatalf("unexpected admission for canceled request: %v", calls)
	}
}

func TestScyllaGroupedTaskCreationTakesAtMostTenSinglesAndPreservesOrder(t *testing.T) {
	key := storage.ProjectKey{Tenant: "tenant", Project: "project"}
	for _, mixed := range []bool{false, true} {
		var calls []*queuedTaskCreation
		for index := range 12 {
			input := taskBatch(key, testAgentBearer, fmt.Sprintf("ready-%d", index))
			if mixed && index == 5 {
				input.Drafts = append(input.Drafts, storage.RuntimeTaskDraft{Ref: "extra", Title: "Another task"})
			}
			calls = append(calls, testQueuedTaskCreation(t, t.Context(), input))
		}
		calls[4].status.Store(taskCreationCanceled)
		queue := taskCreationQueue{pending: map[string][]*queuedTaskCreation{key.Tenant: append([]*queuedTaskCreation(nil), calls...)}}
		initial := queue.take(key.Tenant)
		late := queue.takeReadySingles(key.Tenant, initial)
		if mixed {
			if len(late) != 0 || queue.pending[key.Tenant][0] != calls[5] {
				t.Fatal("late admission overtook the first mixed request")
			}
			continue
		}
		if len(initial)+len(late) != 10 || !reflect.DeepEqual(late, calls[5:11]) ||
			!reflect.DeepEqual(queue.pending[key.Tenant], calls[11:]) || calls[11].status.Load() != taskCreationWaiting {
			t.Fatal("late admission changed the queue order or exceeded ten single-task commands")
		}
	}
}

func TestScyllaGroupedTaskCreationGatherFinishesWhenTenAreReady(t *testing.T) {
	key := storage.ProjectKey{Tenant: "tenant", Project: "project"}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var calls []*queuedTaskCreation
	for i := range maxGroupedSingleTasks {
		input := taskBatch(key, testAgentBearer, fmt.Sprintf("gather-%d", i))
		calls = append(calls, testQueuedTaskCreation(t, ctx, input))
	}
	pending := append([]*queuedTaskCreation(nil), calls[:maxGroupedTaskCommands+1]...)
	queue := taskCreationQueue{pending: map[string][]*queuedTaskCreation{key.Tenant: pending}}
	initial := queue.take(key.Tenant)
	done := make(chan struct{})
	go func() {
		queue.waitForFirstTaskCohort(ctx, key.Tenant, initial, false, 2*time.Second)
		close(done)
	}()
	deadline := time.NewTimer(time.Second)
	defer deadline.Stop()
	for {
		queue.mu.Lock()
		wake := queue.arrival[key.Tenant]
		if wake != nil {
			queue.pending[key.Tenant] = append(queue.pending[key.Tenant], calls[maxGroupedTaskCommands+1:]...)
			close(wake)
			delete(queue.arrival, key.Tenant)
		}
		queue.mu.Unlock()
		if wake != nil {
			break
		}
		select {
		case <-deadline.C:
			t.Fatal("the partly filled cohort never waited for arrivals")
		case <-time.After(time.Millisecond):
		}
	}
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("a filled cohort waited for its deadline")
	}
	late := queue.takeReadySingles(key.Tenant, initial)
	if !reflect.DeepEqual(late, calls[maxGroupedTaskCommands:]) || len(queue.arrival) != 0 {
		t.Fatal("the gather changed FIFO order or left a waiter")
	}
}

func TestScyllaGroupedTaskCreationGathersOneWithPendingTransportAuthorization(t *testing.T) {
	key := storage.ProjectKey{Tenant: "tenant", Project: "project"}
	q := taskCreationQueue{pending: map[string][]*queuedTaskCreation{key.Tenant: nil}}
	transport := transportAuthQueue{pending: map[string][]transportAuthRequest{key.Tenant: nil}}
	if q.partlyFilledSingleTaskCohort(key.Tenant, 1, transport.activeFor("other")) ||
		!q.partlyFilledSingleTaskCohort(key.Tenant, 1, transport.activeFor(key.Tenant)) {
		t.Fatal("a single ready request did not distinguish its tenant's pending authorization")
	}
	batch := taskBatch(key, testAgentBearer, "multi-task-boundary")
	batch.Drafts = append(batch.Drafts, storage.RuntimeTaskDraft{Ref: "second", Title: "Stay in order"})
	q.pending[key.Tenant] = []*queuedTaskCreation{testQueuedTaskCreation(t, t.Context(), batch)}
	if q.partlyFilledSingleTaskCohort(key.Tenant, 1, transport.activeFor(key.Tenant)) {
		t.Fatal("pending authorization must not delay a queued multi-task command")
	}
}

func TestScyllaGroupedTaskCreationCanReplayAfterAcceptedCallerDisconnects(t *testing.T) {
	store, db, key := runtimeMutationScopeFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	release := make(chan struct{})
	var once sync.Once
	resume := func() { once.Do(func() { close(release) }) }
	defer resume()
	var invoke sync.Once
	db.beforeCAS = func() {
		invoke.Do(cancel)
		<-release
	}
	input := taskBatch(key, testOwnerBearer, "accepted-disconnect")
	done := make(chan error, 1)
	go func() {
		_, err := store.CreateRuntimeTasks(ctx, input)
		done <- err
	}()
	select {
	case err := <-done:
		assertRuntimeFault(t, err, "COMMIT_UNKNOWN")
	case <-time.After(5 * time.Second):
		t.Fatal("caller was not released during the shared publication")
	}
	resume()
	rows, err := store.CreateRuntimeTasks(t.Context(), input)
	if err != nil || len(rows) != 1 {
		t.Fatalf("unable to replay the accepted request: %+v, %v", rows, err)
	}
	board, err := store.SnapshotRuntimeProject(t.Context(), key, testOwnerBearer)
	if err != nil || len(board.Tasks) != 1 || board.Tasks[0].ID != rows[0].ID {
		t.Fatalf("canceled caller caused a duplicate publication: %+v, %v", board, err)
	}
}

type taskCreationRetryFixture struct {
	nativeMutationProtectionFixture
	beforeCompare func(tenantHead, tenantHead)
	mu            sync.Mutex
	inserts       map[string]int
	protection    int
}

func (db *taskCreationRetryFixture) compareProtection(ctx context.Context, tenant string, previous int64, next tenantProtectionState) (bool, error) {
	applied, err := db.protectionTestBackend.compareProtection(ctx, tenant, previous, next)
	if applied && err == nil {
		db.protection++
	}
	return applied, err
}

func (db *taskCreationRetryFixture) compareHead(ctx context.Context, tenant string, previous, next tenantHead) (bool, error) {
	db.beforeCompare(previous, next)
	return db.protectionTestBackend.compareHead(ctx, tenant, previous, next)
}

func (db *taskCreationRetryFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	db.mu.Lock()
	db.inserts[ref]++
	db.mu.Unlock()
	return db.protectionTestBackend.insertNode(ctx, tenant, ref, body)
}

func (db *taskCreationRetryFixture) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	rows := make(map[string][]byte, len(refs))
	for _, ref := range refs {
		body, err := db.readNode(ctx, tenant, ref)
		if err != nil || len(body) == 0 {
			return nil, errors.Join(ErrNodeIntegrity, err)
		}
		rows[ref] = body
	}
	return rows, nil
}

func TestScyllaGroupedTaskCreationRetainsStagedIDsAfterHeadLoss(t *testing.T) {
	writer, memory, project := runtimeMutationScopeFixture(t)
	peer := &TenantStore{db: nativeMutationProtectionFixture{protectionTestBackend: memory, group: t.Name() + "-peer"}}
	ctx := t.Context()
	first := taskBatch(project, testAgentBearer, "task-attempt-one")
	second := taskBatch(project, testOwnerBearer, "task-attempt-two")
	var initialTiming, lateTiming TaskCreationTiming
	original := testQueuedTaskCreation(t, WithTaskCreationTiming(ctx, func(sample TaskCreationTiming) { initialTiming = sample }), first)
	late := testQueuedTaskCreation(t, WithTaskCreationTiming(ctx, func(sample TaskCreationTiming) { lateTiming = sample }), second)
	original.enqueuedAt, late.enqueuedAt = time.Now(), time.Now()
	calls := []*queuedTaskCreation{original, late}
	afterPlanning := testQueuedTaskCreation(t, ctx, taskBatch(project, testOwnerBearer, "after-planning"))
	writer.taskCreations.pending = map[string][]*queuedTaskCreation{project.Tenant: {late}}
	keys := []string{taskCreationReceiptKey(first, "agent"), taskCreationReceiptKey(second, runtimeOwner)}
	var submitted [][]storage.RuntimeTask
	var shared []string
	fixture := &taskCreationRetryFixture{nativeMutationProtectionFixture: writer.db.(nativeMutationProtectionFixture), inserts: make(map[string]int)}
	fixture.beforeCompare = func(previous, next tenantHead) {
		view := Snapshot{store: writer, tenant: project.Tenant, head: next, readScope: &snapshotReadScope{}}
		var attempted []storage.RuntimeTask
		for _, key := range keys {
			receipt, found, err := record[taskReceipt](ctx, view, key)
			if err != nil || !found || receipt.Single == nil || receipt.Single.ID == "" {
				t.Fatalf("staged publication did not contain its response: %v", err)
			}
			attempted = append(attempted, *receipt.Single)
		}
		submitted = append(submitted, attempted)
		if len(submitted) == 1 {
			writer.taskCreations.pending[project.Tenant] = []*queuedTaskCreation{afterPlanning}
			for _, row := range attempted {
				_, ref, leaf, err := (nodeTree{snapshot: view}).walk(ctx, next.root, keyDigest(taskRecordKey(project.Project, row.ID)))
				if err != nil || leaf.Key != taskRecordKey(project.Project, row.ID) {
					t.Fatalf("could not identify the materialized task leaf: %v", err)
				}
				shared = append(shared, ref)
			}
			view := Snapshot{store: peer, tenant: project.Tenant, head: previous}
			if _, err := view.Apply(ctx, []Mutation{{Key: "fixture/peer", Value: []byte("advanced")}}); err != nil {
				t.Fatalf("peer could not publish while the task batch was staged: %v", err)
			}
		}
	}
	writer.db = fixture
	writer.publishTaskCreations(project.Tenant, calls[:1:1])
	if afterPlanning.status.Load() != taskCreationWaiting ||
		!reflect.DeepEqual(writer.taskCreations.pending[project.Tenant], []*queuedTaskCreation{afterPlanning}) {
		t.Fatal("retry admitted a new command after the first plan")
	}
	if lateTiming.Started != initialTiming.Started || lateTiming.Publication >= initialTiming.Publication ||
		lateTiming.Queue <= initialTiming.Queue || lateTiming.Pin >= initialTiming.Pin {
		t.Fatalf("late timing included work before admission: initial=%+v late=%+v", initialTiming, lateTiming)
	}
	for _, sample := range []TaskCreationTiming{initialTiming, lateTiming} {
		if sum := sample.PinInitialRead + sample.PinRegister + sample.PinConfirm + sample.PinWait + sample.PinOther; sum != sample.Pin {
			t.Fatalf("pin measurements do not account for the whole phase: %+v", sample)
		}
	}
	if lateTiming.PinInitialRead >= initialTiming.PinInitialRead || lateTiming.PinRegister >= initialTiming.PinRegister ||
		lateTiming.PinConfirm >= initialTiming.PinConfirm {
		t.Fatalf("late timing included pin measurements from before admission: initial=%+v late=%+v", initialTiming, lateTiming)
	}
	if len(submitted) != 2 {
		t.Fatalf("expected a conflicting proposal and one retry, got %d proposals", len(submitted))
	}
	if fixture.protection != 5 {
		t.Errorf("writer used %d protection commits, want reservation, two witnesses, exchange and cleanup", fixture.protection)
	}
	if !reflect.DeepEqual(submitted[0], submitted[1]) {
		t.Error("replanning assigned new task coordinates to the same admitted calls")
	}
	for _, ref := range shared {
		if fixture.inserts[ref] != 1 {
			t.Errorf("retry issued %d conditional inserts for a verified task leaf, want one", fixture.inserts[ref])
		}
	}
	for i, call := range calls {
		result := <-call.done
		if result.err != nil || !reflect.DeepEqual(result.tasks, submitted[1][i:i+1]) {
			t.Fatalf("caller %d did not receive the durable task response: %v", i, result.err)
		}
	}
	board, err := peer.SnapshotRuntimeProject(ctx, project, testOwnerBearer)
	if err != nil || len(board.Tasks) != 2 {
		t.Fatalf("retry must publish exactly the two accepted tasks: %v", err)
	}
	view, err := peer.Read(ctx, project.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	if body, found, err := view.Get(ctx, "fixture/peer"); err != nil || !found || string(body) != "advanced" {
		t.Fatalf("replanning discarded the independent commit: %v", err)
	}
}

type taskCreationDelayFixture struct {
	nativeMutationProtectionFixture
	pause atomic.Bool
	until time.Time
}

func (db *taskCreationDelayFixture) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	if db.pause.CompareAndSwap(true, false) {
		select {
		case <-time.After(time.Until(db.until)):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return db.protectionTestBackend.insertNode(ctx, tenant, ref, body)
}

func TestScyllaGroupedTaskCreationReplansAfterOneCredentialExpires(t *testing.T) {
	store, backend, key := runtimeMutationScopeFixture(t)
	ctx := t.Context()
	expiry := time.Now().Add(180 * time.Millisecond)
	coordinate := credentialKey(testAgentBearer)
	if _, err := runRuntimeMutation(ctx, store, key.Tenant, func(tx *runtimeMutation) (bool, error) {
		token, _, err := record[runtimeCredential](ctx, tx.snapshot, coordinate)
		if err != nil {
			return false, err
		}
		token.Expires = expiry
		return true, tx.put(coordinate, token)
	}); err != nil {
		t.Fatal(err)
	}
	delayed := &taskCreationDelayFixture{nativeMutationProtectionFixture: nativeMutationProtectionFixture{
		protectionTestBackend: backend, group: t.Name(),
	}, until: expiry.Add(10 * time.Millisecond)}
	delayed.pause.Store(true)
	store.db = delayed
	expiring := testQueuedTaskCreation(t, ctx, taskBatch(key, testAgentBearer, "cannot-survive-staging"))
	owner := testQueuedTaskCreation(t, ctx, taskBatch(key, testOwnerBearer, "survives-staging"))
	store.publishTaskCreations(key.Tenant, []*queuedTaskCreation{expiring, owner})
	assertRuntimeFault(t, (<-expiring.done).err, "UNAUTHORIZED")
	result := <-owner.done
	if result.err != nil || len(result.tasks) != 1 {
		t.Fatalf("one expired credential invalidated another command: %+v", result)
	}
	board, err := store.SnapshotRuntimeProject(ctx, key, testOwnerBearer)
	if err != nil || len(board.Tasks) != 1 || board.Tasks[0].ID != result.tasks[0].ID {
		t.Fatalf("an expired command was published: %+v, %v", board, err)
	}
}

func TestScyllaGroupedTaskCreationCanceledBeforeEnqueue(t *testing.T) {
	store, _, key := runtimeMutationScopeFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := store.CreateRuntimeTasks(ctx, taskBatch(key, testOwnerBearer, "pre-canceled")); !errors.Is(err, context.Canceled) {
		t.Fatalf("already canceled command returned %v", err)
	}
}

func TestScyllaGroupedTaskProfileKeepsExclusivePhasesAndOriginalReply(t *testing.T) {
	store, _, key := runtimeMutationScopeFixture(t)
	profiles := make(chan taskCreationProfile, 1)
	ctx := context.WithValue(t.Context(), taskCreationProfileKey{}, func(profile taskCreationProfile) { profiles <- profile })
	input := taskBatch(key, testAgentBearer, "profile-task")
	first, err := store.CreateRuntimeTasks(ctx, input)
	if err != nil || len(first) != 1 {
		t.Fatalf("profiled request failed: %+v (%v)", first, err)
	}
	var profile taskCreationProfile
	select {
	case profile = <-profiles:
	default:
		t.Fatal("successful command did not report timing before replying")
	}
	elapsed := profile.queue
	for _, duration := range profile.stages {
		elapsed += duration
	}
	if elapsed != profile.total || profile.attempts != 1 || profile.queue < 0 {
		t.Fatalf("phases did not account for the request: %+v", profile)
	}
	second, err := store.CreateRuntimeTasks(t.Context(), input)
	if err != nil || len(second) != 1 || second[0].ID != first[0].ID {
		t.Fatalf("original request disagrees with replay: %+v (%v)", second, err)
	}
}
