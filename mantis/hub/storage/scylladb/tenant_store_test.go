// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestTenantMutationPublishesOnlyThroughHead(t *testing.T) {
	db := newMemoryTenantBackend()
	writer := &TenantStore{db: db}
	reader := &TenantStore{db: db}
	base, err := writer.Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	db.beforeCAS = func() {
		other, err := reader.Read(t.Context(), "tenant")
		if err != nil {
			t.Fatal(err)
		}
		if _, found, err := other.Get(t.Context(), "work"); err != nil || found || len(db.nodes) == 0 {
			t.Fatalf("staged nodes bypassed the head: found=%v nodes=%d err=%v", found, len(db.nodes), err)
		}
	}
	if _, err := base.Apply(t.Context(), []Mutation{{Key: "work", Value: []byte("review")}}); err != nil {
		t.Fatal(err)
	}
	other, err := reader.Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if value, found, err := other.Get(t.Context(), "work"); err != nil || !found || string(value) != "review" {
		t.Fatalf("published value was not readable: %q %v %v", value, found, err)
	}
}

func TestRuntimeMutationReusesVerifiedTreeNodesWithinOneAttempt(t *testing.T) {
	db := &countedTenantReads{memoryTenantBackend: newMemoryTenantBackend()}
	store := &TenantStore{db: db}
	ctx := t.Context()
	base, err := store.Read(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("one")}}); err != nil {
		t.Fatal(err)
	}
	_, err = runRuntimeMutation(ctx, store, "tenant", func(tx *runtimeMutation) (bool, error) {
		first, found, err := tx.snapshot.Get(ctx, "task")
		if err != nil || !found || string(first) != "one" {
			t.Fatalf("unexpected first read: %q %v %v", first, found, err)
		}
		first[0] = 'x'
		reads := db.reads
		second, found, err := tx.snapshot.Get(ctx, "task")
		if err != nil || !found || string(second) != "one" {
			t.Fatalf("first caller could change the verified value: %q %v %v", second, found, err)
		}
		if db.reads != reads {
			t.Fatalf("repeated lookup performed %d additional native node reads", db.reads-reads)
		}
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

type countedTenantReads struct {
	*memoryTenantBackend
	reads int
}

func (db *countedTenantReads) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	db.reads++
	return db.memoryTenantBackend.readNode(ctx, tenant, ref)
}

func TestNativeRuntimeMutationWaitsAcrossSessionsForSameTenant(t *testing.T) {
	db := newProtectionTestBackend()
	store := &TenantStore{db: &protectionGateFixture{protectionTestBackend: db, group: t.Name()}}
	peer := &TenantStore{db: &protectionGateFixture{protectionTestBackend: db, group: t.Name()}}
	entered := make(chan struct{})
	release := make(chan struct{})
	finished := make(chan error, 1)
	t.Cleanup(func() {
		close(release)
		if err := <-finished; err != nil {
			t.Error(err)
		}
	})
	go func() {
		_, err := runRuntimeMutation(t.Context(), store, "team", func(*runtimeMutation) (bool, error) {
			close(entered)
			<-release
			return true, nil
		})
		finished <- err
	}()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	_, err := runRuntimeMutation(ctx, peer, "team", func(*runtimeMutation) (bool, error) {
		return false, errors.New("second command started before the first command completed")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("same-tenant command did not wait for cancellation: %v", err)
	}
}

func TestNativeRuntimeMutationDoesNotQueueBehindUnrelatedDeployment(t *testing.T) {
	store := &TenantStore{db: &protectionGateFixture{protectionTestBackend: newProtectionTestBackend(), group: t.Name() + "/east"}}
	peer := &TenantStore{db: &protectionGateFixture{protectionTestBackend: newProtectionTestBackend(), group: t.Name() + "/west"}}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err := runRuntimeMutation(ctx, store, "team", func(*runtimeMutation) (bool, error) {
		return runRuntimeMutation(ctx, peer, "team", func(*runtimeMutation) (bool, error) {
			return true, nil
		})
	})
	if err != nil {
		t.Fatalf("an unrelated deployment was queued behind another deployment: %v", err)
	}
}

func TestNativeRuntimeMutationDoesNotQueueBehindUnrelatedTenant(t *testing.T) {
	store := &TenantStore{db: &protectionGateFixture{protectionTestBackend: newProtectionTestBackend(), group: t.Name()}}
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	// These identifiers have the same first SHA-256 byte and must remain independent.
	_, err := runRuntimeMutation(ctx, store, "team-7", func(*runtimeMutation) (bool, error) {
		return runRuntimeMutation(ctx, store, "team-8", func(*runtimeMutation) (bool, error) {
			return true, nil
		})
	})
	if err != nil {
		t.Fatalf("an unrelated tenant was queued behind another tenant: %v", err)
	}
}

type memoryTenantBackend struct {
	mu                          sync.Mutex
	heads                       map[string]tenantHead
	nodes                       map[memoryNodeKey][]byte
	beforeCAS                   func()
	leaseNow                    time.Time
	leaseSamples                []time.Time
	hideNodes                   bool
	loseCASReply, failBeforeCAS bool
}

type memoryNodeKey struct{ tenant, ref string }

func (db *memoryTenantBackend) leaseTime(context.Context) (time.Time, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if len(db.leaseSamples) != 0 {
		at := db.leaseSamples[0]
		db.leaseSamples = db.leaseSamples[1:]
		return at, nil
	}
	if db.leaseNow.IsZero() {
		return time.Now().UTC().Truncate(time.Millisecond), nil
	}
	return db.leaseNow, nil
}

func newMemoryTenantBackend() *memoryTenantBackend {
	return &memoryTenantBackend{heads: make(map[string]tenantHead), nodes: make(map[memoryNodeKey][]byte)}
}

func (db *memoryTenantBackend) readHead(_ context.Context, tenant string) (tenantHead, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.heads[tenant], nil
}

func (db *memoryTenantBackend) compareHead(_ context.Context, tenant string, previous, next tenantHead) (bool, error) {
	if db.beforeCAS != nil {
		db.beforeCAS()
	}
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.heads[tenant] != previous {
		return false, nil
	}
	if db.failBeforeCAS {
		db.failBeforeCAS = false
		return false, errors.New("simulated CAS timeout before publication")
	}
	db.heads[tenant] = next
	if db.loseCASReply {
		db.loseCASReply = false
		return false, errors.New("simulated CAS reply lost after publication")
	}
	return true, nil
}

func (db *memoryTenantBackend) readNode(_ context.Context, tenant, ref string) ([]byte, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.hideNodes {
		return nil, nil
	}
	return bytes.Clone(db.nodes[memoryNodeKey{tenant, ref}]), nil
}

func (db *memoryTenantBackend) insertNode(_ context.Context, tenant, ref string, body []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	key := memoryNodeKey{tenant, ref}
	if _, exists := db.nodes[key]; !exists {
		db.nodes[key] = bytes.Clone(body)
	}
	return nil
}

func TestTenantSurvivingSnapshotRejectsStaleCrossProjectWrite(t *testing.T) {
	db := newMemoryTenantBackend()
	first, second := &TenantStore{db: db}, &TenantStore{db: db}
	base, err := first.Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	old, err := base.Apply(t.Context(), []Mutation{
		{Key: "project-a:grant", Value: []byte("allowed")},
		{Key: "project-b:task", Value: []byte("in-progress")},
	})
	if err != nil {
		t.Fatal(err)
	}
	stale, err := second.Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	winning, err := old.Apply(t.Context(), []Mutation{
		{Key: "project-a:grant", Delete: true},
		{Key: "project-b:task", Value: []byte("review")},
		{Key: "project-b:event", Value: []byte("submitted")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stale.Apply(t.Context(), []Mutation{{Key: "project-b:task", Value: []byte("overwritten")}}); !errors.Is(err, ErrHeadChanged) {
		t.Fatalf("expected stale head to fence the write, got %v", err)
	}
	current, err := second.Read(t.Context(), "tenant")
	if err != nil || current.head != winning.head {
		t.Fatalf("unexpected published head: %+v, %v", current.head, err)
	}
	assertNode(t, current, "project-a:grant", "", false)
	assertNode(t, current, "project-b:task", "review", true)
	assertNode(t, current, "project-b:event", "submitted", true)
	assertNode(t, old, "project-a:grant", "allowed", true)
	assertNode(t, old, "project-b:task", "in-progress", true)
}

func TestTenantRequiresEveryStagedNodeToBeReadableBeforeCAS(t *testing.T) {
	db := newMemoryTenantBackend()
	db.hideNodes = true
	db.beforeCAS = func() { t.Fatal("called head CAS before reading staged nodes") }
	base, err := (&TenantStore{db: db}).Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(t.Context(), []Mutation{{Key: "task", Value: []byte("ready")}}); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("missing readback was accepted: %v", err)
	}
	if len(db.heads) != 0 || len(db.nodes) != 1 {
		t.Fatalf("expected staging without publication, got %d heads and %d nodes", len(db.heads), len(db.nodes))
	}
}

func TestTenantRetriesImmutableInsertWhenItsFirstResultCannotBeConfirmed(t *testing.T) {
	db := &unconfirmedNodeInsert{memoryTenantBackend: newMemoryTenantBackend()}
	store := &TenantStore{db: db}
	ctx := t.Context()
	base, err := store.Read(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	db.beforeCAS = func() {
		if db.attempts != 2 || len(db.nodes) != 1 {
			t.Fatal("head comparison started before the retry had staged the original node")
		}
	}
	committed, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("ready")}})
	if err != nil || committed.head.revision != 1 || db.attempts != 2 {
		t.Fatalf("could not publish after a single unconfirmed immutable insert: attempts=%d err=%v", db.attempts, err)
	}
	assertNode(t, committed, "task", "ready", true)
}

type unconfirmedNodeInsert struct {
	*memoryTenantBackend
	attempts int
}

func (db *unconfirmedNodeInsert) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	db.attempts++
	if db.attempts == 1 {
		return errors.New("fixture node insert timed out before publication")
	}
	return db.memoryTenantBackend.insertNode(ctx, tenant, ref, body)
}

func TestNativeTenantStagesIndependentNodesConcurrentlyAndWaitsForReadback(t *testing.T) {
	backend := &pipelinedNativeBackend{
		protectionGateFixture: &protectionGateFixture{protectionTestBackend: newProtectionTestBackend(), group: t.Name()},
		leaves:                make(chan string, 2), allowWrites: make(chan struct{}),
		readback: make(chan struct{}, 1), allowReadback: make(chan struct{}),
	}
	writer := &TenantStore{db: backend}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	base, err := writer.Read(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := base.Apply(ctx, []Mutation{
			{Key: "task-a", Value: []byte("queued")},
			{Key: "task-b", Value: []byte("ready")},
		})
		result <- err
	}()
	seen := make(map[string]bool)
	for range 2 {
		select {
		case key := <-backend.leaves:
			seen[key] = true
		case <-ctx.Done():
			t.Fatalf("independent leaf writes did not overlap: started %v", seen)
		}
	}
	if !seen["task-a"] || !seen["task-b"] {
		t.Fatalf("unexpected reachable leaves: %v", seen)
	}
	close(backend.allowWrites)
	select {
	case <-backend.readback:
	case <-ctx.Done():
		t.Fatal("the native write did not start quorum readback")
	}
	current, err := writer.Read(ctx, "tenant")
	if err != nil || current.head != base.head {
		t.Fatalf("head changed before the second leaf was verified: %+v, %v", current.head, err)
	}
	stages, err := writer.ListTenantPublicationStages(ctx, "tenant")
	if err != nil || len(stages) != 1 || stages[0].State != "staging" || stages[0].Publication != nil {
		t.Fatalf("publication was prepared before all nodes were verified: %+v, %v", stages, err)
	}
	close(backend.allowReadback)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	current, err = writer.Read(ctx, "tenant")
	if err != nil || current.head.revision != 1 {
		t.Fatalf("the verified nodes were not published: %+v, %v", current.head, err)
	}
	assertNode(t, current, "task-a", "queued", true)
	assertNode(t, current, "task-b", "ready", true)
}

func TestNativeTenantDoesNotPublishWhenOneStagedNodeCannotBeVerified(t *testing.T) {
	backend := &pipelinedNativeBackend{
		protectionGateFixture: &protectionGateFixture{protectionTestBackend: newProtectionTestBackend(), group: t.Name()},
		leaves:                make(chan string, 2), allowWrites: make(chan struct{}),
		readback: make(chan struct{}, 1), allowReadback: make(chan struct{}), rejectReadback: true,
	}
	close(backend.allowWrites)
	close(backend.allowReadback)
	writer := &TenantStore{db: backend}
	ctx := t.Context()
	base, err := writer.Read(ctx, "tenant")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := base.Apply(ctx, []Mutation{
		{Key: "task-a", Value: []byte("queued")},
		{Key: "task-b", Value: []byte("ready")},
	}); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("failed readback must abort the whole publication: %v", err)
	}
	current, err := writer.Read(ctx, "tenant")
	if err != nil || current.head != base.head {
		t.Fatalf("failed native batch changed the head: %+v, %v", current.head, err)
	}
	stages, err := writer.ListTenantPublicationStages(ctx, "tenant")
	if err != nil || len(stages) != 0 {
		t.Fatalf("confirmed abort left a publication stage: %+v, %v", stages, err)
	}
}

type pipelinedNativeBackend struct {
	*protectionGateFixture
	leaves         chan string
	allowWrites    chan struct{}
	readback       chan struct{}
	allowReadback  chan struct{}
	rejectReadback bool
}

func (db *pipelinedNativeBackend) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	node, err := decodeTreeNode(ref, body)
	if err != nil {
		return err
	}
	if node.Branch == nil {
		db.leaves <- node.Key
		select {
		case <-db.allowWrites:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return db.protectionGateFixture.insertNode(ctx, tenant, ref, body)
}

func (db *pipelinedNativeBackend) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	body, err := db.protectionGateFixture.readNode(ctx, tenant, ref)
	if err != nil {
		return nil, err
	}
	node, err := decodeTreeNode(ref, body)
	if err != nil {
		return nil, err
	}
	if node.Key == "task-b" {
		if db.rejectReadback {
			return nil, nil
		}
		select {
		case db.readback <- struct{}{}:
		default:
		}
		select {
		case <-db.allowReadback:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return body, nil
}

func TestTenantTreeCopiesOnlyChangedPathAndKeepsTenantScope(t *testing.T) {
	db := newMemoryTenantBackend()
	store := &TenantStore{db: db}
	base, err := store.Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	changes := make([]Mutation, 64)
	for i := range changes {
		changes[i] = Mutation{Key: fmt.Sprintf("task-%d", i), Value: []byte("queued")}
	}
	original, err := base.Apply(t.Context(), changes)
	if err != nil || len(db.nodes) != 127 {
		t.Fatalf("first publish persisted intermediate paths: nodes=%d err=%v", len(db.nodes), err)
	}
	path, _, _, err := (nodeTree{snapshot: original}).walk(t.Context(), original.head.root, keyDigest("task-31"))
	if err != nil {
		t.Fatal(err)
	}
	updated, err := original.Apply(t.Context(), []Mutation{{Key: "task-31", Value: []byte("review")}})
	if err != nil || len(db.nodes)-127 != len(path)+1 {
		t.Fatalf("update must write only the changed leaf and ancestors: nodes=%d path=%d err=%v", len(db.nodes)-127, len(path), err)
	}
	for i := range changes {
		assertNode(t, original, changes[i].Key, "queued", true)
		want := "queued"
		if i == 31 {
			want = "review"
		}
		assertNode(t, updated, changes[i].Key, want, true)
	}
	other, err := store.Read(t.Context(), "other-tenant")
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, other, "task-31", "", false)
	other = Snapshot{store: store, tenant: "other-tenant", head: original.head}
	if _, _, err := other.Get(t.Context(), "task-31"); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("same reference could read a node from another tenant: %v", err)
	}
}

func TestTenantConcurrentPublishersHaveOneWinner(t *testing.T) {
	db := newMemoryTenantBackend()
	first, second := &TenantStore{db: db}, &TenantStore{db: db}
	readFirst, err := first.Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	readSecond, err := second.Read(t.Context(), "tenant")
	if err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for i, snapshot := range []Snapshot{readFirst, readSecond} {
		go func() {
			_, err := snapshot.Apply(t.Context(), []Mutation{{Key: "lease", Value: fmt.Appendf(nil, "agent-%d", i)}})
			results <- err
		}()
	}
	wins, conflicts := 0, 0
	for range 2 {
		switch err := <-results; {
		case err == nil:
			wins++
		case errors.Is(err, ErrHeadChanged):
			conflicts++
		default:
			t.Fatalf("unexpected publish result: %v", err)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("got %d publishes and %d conflicts", wins, conflicts)
	}
}

func TestTenantTreeRootIsDeterministicAndCorruptionFailsClosed(t *testing.T) {
	db := newMemoryTenantBackend()
	store := &TenantStore{db: db}
	first, err := store.Read(t.Context(), "first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Read(t.Context(), "second")
	if err != nil {
		t.Fatal(err)
	}
	changes := make([]Mutation, 32)
	for i := range changes {
		changes[i] = Mutation{Key: fmt.Sprintf("key-%d", i), Value: fmt.Appendf(nil, "%d", i)}
	}
	first, err = first.Apply(t.Context(), changes)
	if err != nil {
		t.Fatal(err)
	}
	slices.Reverse(changes)
	second, err = second.Apply(t.Context(), changes)
	if err != nil || first.head.root != second.head.root {
		t.Fatalf("equal content yielded different root references: %v", err)
	}
	for i := range changes {
		changes[i].Delete = true
	}
	empty, err := second.Apply(t.Context(), changes)
	if err != nil || empty.head.root != "" {
		t.Fatalf("removing all keys did not produce an empty snapshot: %+v, %v", empty.head, err)
	}
	assertNode(t, second, "key-11", "11", true)
	db.nodes[memoryNodeKey{tenant: "first", ref: first.head.root}] = []byte(`{"key":"unexpected"}`)
	if _, _, err := first.Get(t.Context(), "key-11"); !errors.Is(err, ErrNodeIntegrity) {
		t.Fatalf("corrupt head payload was accepted: %v", err)
	}
	assertNode(t, second, "key-11", "11", true)
}

func assertNode(t *testing.T, snapshot Snapshot, key, want string, exists bool) {
	t.Helper()
	if value, found, err := snapshot.Get(t.Context(), key); err != nil || found != exists || string(value) != want {
		t.Fatalf("key %q=%q found=%t, want %q found=%t, err=%v", key, value, found, want, exists, err)
	}
}
