// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"
)

type protectionTestBackend struct {
	*inventoryTestBackend
	mu        sync.Mutex
	states    map[string][]byte
	loseReply bool
	rejectCAS int
	failCAS   bool
}

func newProtectionTestBackend() *protectionTestBackend {
	return &protectionTestBackend{
		inventoryTestBackend: &inventoryTestBackend{memoryTenantBackend: newMemoryTenantBackend(), created: map[string]time.Time{}},
		states:               make(map[string][]byte),
	}
}

func (db *protectionTestBackend) readProtection(_ context.Context, tenant string) (tenantProtectionState, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	var state tenantProtectionState
	if body := db.states[tenant]; body != nil {
		if err := json.Unmarshal(body, &state); err != nil {
			return tenantProtectionState{}, err
		}
	}
	return state, nil
}

func (db *protectionTestBackend) compareProtection(_ context.Context, tenant string, before int64, after tenantProtectionState) (bool, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	if db.rejectCAS > 0 {
		db.rejectCAS--
		return false, nil
	}
	if db.failCAS {
		db.failCAS = false
		return false, errors.New("simulated protection timeout before publication")
	}
	var state tenantProtectionState
	if body := db.states[tenant]; body != nil {
		if err := json.Unmarshal(body, &state); err != nil {
			return false, err
		}
	}
	if state.Revision != before {
		return false, nil
	}
	body, err := json.Marshal(after)
	if err != nil {
		return false, err
	}
	db.states[tenant] = body
	if db.loseReply {
		db.loseReply = false
		return false, errors.New("simulated lost protection confirmation")
	}
	return true, nil
}

func TestNativeProtectionWaitRespectsCancellationAcrossSessions(t *testing.T) {
	db := newProtectionTestBackend()
	first := &TenantStore{db: &protectionGateFixture{protectionTestBackend: db, group: t.Name()}}
	second := &TenantStore{db: &protectionGateFixture{protectionTestBackend: db, group: t.Name()}}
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
		_, err := changeTenantProtection(t.Context(), first, "team", func(*tenantProtectionState) (bool, bool, error) {
			close(entered)
			<-release
			return true, true, nil
		})
		finished <- err
	}()
	<-entered
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	_, err := changeTenantProtection(ctx, second, "team", func(*tenantProtectionState) (bool, bool, error) {
		return false, true, errors.New("second update entered while the first native update was active")
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("same-tenant protection did not wait for cancellation: %v", err)
	}
}

type protectionGateFixture struct {
	*protectionTestBackend
	group string
}

func (db *protectionGateFixture) protectionGroup() string { return db.group }

func TestTenantCollectionPreservesPinsAcrossInstancesAndRejectsStaleFences(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	base, err := a.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	old, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("review")}})
	if err != nil {
		t.Fatal(err)
	}
	current, err := old.Apply(ctx, []Mutation{{Key: "task", Value: []byte("done")}})
	if err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().UTC().Add(-time.Minute).Truncate(time.Millisecond)
	db.created[old.head.root], db.created[current.head.root] = cutoff.Add(-time.Second), cutoff.Add(-time.Second)

	// when
	db.loseReply = true
	pin, err := old.PinTenantSnapshot(ctx, "backup-read", TenantPinBackup)
	if err != nil {
		t.Fatal(err)
	}
	db.loseReply = true
	fence, err := b.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatal(err)
	}

	// then
	if _, err := current.Apply(ctx, []Mutation{{Key: "task", Value: []byte("staging under fence")}}); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("an ordinary task write bypassed the fence: %v", err)
	}
	if _, err := current.PinTenantSnapshot(ctx, "new-read", TenantPinSnapshot); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("new root pin was admitted during collection: %v", err)
	}
	if err := a.ReleaseTenantPin(ctx, pin); err != nil {
		t.Fatal(err)
	}
	fence.Roots = nil
	plan, err := b.PlanProtectedTenantCollection(ctx, fence)
	if err != nil || plan.Reachable != 2 || len(plan.Candidates) != 0 {
		t.Fatalf("collection forgot a root freed after fencing: %+v %v", plan, err)
	}
	if err := a.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	next, err := b.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil || next.Generation <= fence.Generation {
		t.Fatalf("new fence did not advance the generation: %+v %v", next, err)
	}
	if err := a.EndTenantCollection(ctx, fence); !errors.Is(err, ErrCollectionFenceLost) {
		t.Fatalf("expired token released its replacement: %v", err)
	}
	plan, err = a.PlanProtectedTenantCollection(ctx, next)
	if err != nil || len(plan.Candidates) != 1 || plan.Candidates[0] != old.head.root {
		t.Fatalf("the released root did not become eligible: %+v %v", plan, err)
	}
}

func TestTenantCollectionDiscardsScanWhenAnotherGenerationTakesOver(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	cutoff := time.Now().UTC().Add(-time.Minute)
	fence, err := a.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	other, err := b.Read(ctx, "other")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Apply(ctx, []Mutation{{Key: "task", Value: []byte("independent")}}); err != nil {
		t.Fatalf("collection blocked another tenant: %v", err)
	}
	db.onVisit = func() {
		if err := b.EndTenantCollection(ctx, fence); err != nil {
			t.Fatal(err)
		}
		if _, err := b.BeginTenantCollection(ctx, "team", "sweep", cutoff); err != nil {
			t.Fatal(err)
		}
	}

	// when
	plan, err := a.PlanProtectedTenantCollection(ctx, fence)

	// then
	if !errors.Is(err, ErrCollectionFenceLost) || len(plan.Candidates) != 0 {
		t.Fatalf("scan outlived its collection generation: %+v %v", plan, err)
	}
}

func TestTenantCollectionFencesAnActualInFlightWriter(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	writer, collector := &TenantStore{db: db}, &TenantStore{db: db}
	base, err := writer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	cutoff := time.Now().UTC().Add(-time.Minute)
	db.beforeCAS = func() {
		db.beforeCAS = nil
		if _, err := collector.BeginTenantCollection(ctx, "team", "sweep", cutoff); !errors.Is(err, ErrTenantWritesInFlight) {
			t.Fatalf("collector could race an unpublished write: %v", err)
		}
	}

	// when
	published, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("published")}})

	// then
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, published, "task", "published", true)
	fence, err := collector.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil || fence.Generation < 1 {
		t.Fatalf("write completion did not release its durable pin: %+v %v", fence, err)
	}
}

func TestTenantWriteReconcilesLostHeadReplyBeforeReleasingStagePin(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	writer, collector := &TenantStore{db: db}, &TenantStore{db: db}
	blank, err := writer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.loseCASReply = true

	// when
	published, err := blank.Apply(ctx, []Mutation{{Key: "task", Value: []byte("accepted")}})

	// then
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, published, "task", "accepted", true)
	if _, err := collector.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); err != nil {
		t.Fatalf("confirmed publish left a write pin behind: %v", err)
	}
}

func TestTenantCollectionRetainsUnconfirmedWriteAfterRestart(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	writer := &TenantStore{db: db}
	blank, err := writer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.failBeforeCAS = true

	// when
	_, err = blank.Apply(ctx, []Mutation{{Key: "task", Value: []byte("possibly published")}})

	// then
	if !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("write lost its uncertain status: %v", err)
	}
	restarted := &TenantStore{db: db}
	if _, err := restarted.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); !errors.Is(err, ErrTenantWritesInFlight) {
		t.Fatalf("restarted collector ignored the unresolved stage: %v", err)
	}
}

func TestTenantCollectionFencesArchiveRestoreUntilReleased(t *testing.T) {
	// given
	ctx := t.Context()
	source := &TenantStore{db: newProtectionTestBackend()}
	empty, err := source.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	published, err := empty.Apply(ctx, []Mutation{{Key: "task", Value: []byte("queued")}})
	if err != nil {
		t.Fatal(err)
	}
	archive, err := published.ExportTenantArchive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	archive.CatalogVersion = 1
	archive.ManifestSHA256, err = archive.manifestDigest()
	if err != nil {
		t.Fatal(err)
	}
	targetDB := newProtectionTestBackend()
	restorer, collector := &TenantStore{db: targetDB}, &TenantStore{db: targetDB}
	fence, err := collector.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}

	// when
	_, err = restorer.RestoreTenantArchive(ctx, archive)

	// then
	if !errors.Is(err, ErrCollectionActive) || len(targetDB.nodes) != 0 {
		t.Fatalf("archive restore bypassed the fence: nodes=%d %v", len(targetDB.nodes), err)
	}
	if err := collector.EndTenantCollection(ctx, fence); err != nil {
		t.Fatal(err)
	}
	restored, err := restorer.RestoreTenantArchive(ctx, archive)
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, restored, "task", "queued", true)
}

func TestTenantWriteRejectsStaleSnapshotBeforeReusingItsNodes(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	a, b := &TenantStore{db: db}, &TenantStore{db: db}
	initial, err := a.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	old, err := initial.Apply(ctx, []Mutation{{Key: "task", Value: []byte("old")}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Apply(ctx, []Mutation{{Key: "task", Value: []byte("current")}}); err != nil {
		t.Fatal(err)
	}
	stale := old
	stale.store = b
	delete(db.nodes, memoryNodeKey{tenant: "team", ref: old.head.root})

	// when
	_, err = stale.Apply(ctx, []Mutation{{Key: "task", Value: []byte("stale edit")}})

	// then
	if !errors.Is(err, ErrHeadChanged) {
		t.Fatalf("retired snapshot was reused as a write input: %v", err)
	}
	current, err := a.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, current, "task", "current", true)
}

func TestTenantCollectionRefusesCorruptProtectionRecords(t *testing.T) {
	const tenant = "team"
	root := contentRef([]byte("protected"))
	cutoff := time.Now().Add(-time.Minute)
	backup := TenantPin{Tenant: tenant, ID: "backup", Root: root, Generation: 1, Kind: TenantPinBackup}
	writer := TenantPin{Tenant: tenant, ID: "stage", Generation: 1, Kind: tenantPinStage}
	fence := TenantCollectionFence{Tenant: tenant, ID: "sweep", Generation: 2, Before: cutoff}
	wrongTenant := backup
	wrongTenant.Tenant = "foreign"
	wrongKind := backup
	wrongKind.Kind = "unknown"
	futureFence := fence
	futureFence.Generation++
	duplicateRoots := fence
	duplicateRoots.Roots = []string{root, root}
	frozenRoot := fence
	frozenRoot.Roots = []string{root}
	futurePin := backup
	futurePin.Generation = fence.Generation
	for _, scenario := range []struct {
		name  string
		state tenantProtectionState
	}{
		{"negative revision", tenantProtectionState{Revision: -1}},
		{"foreign backup", tenantProtectionState{Revision: 1, Pins: map[string]TenantPin{"backup": wrongTenant}}},
		{"unknown pin kind", tenantProtectionState{Revision: 1, Pins: map[string]TenantPin{"backup": wrongKind}}},
		{"writer and collector", tenantProtectionState{Revision: 2, Pins: map[string]TenantPin{"stage": writer}, Collection: &fence}},
		{"future collector", tenantProtectionState{Revision: 2, Collection: &futureFence}},
		{"duplicate roots", tenantProtectionState{Revision: 2, Collection: &duplicateRoots}},
		{"missing registered root", tenantProtectionState{Revision: 2, Pins: map[string]TenantPin{"backup": backup}, Collection: &fence}},
		{"pin at collection generation", tenantProtectionState{Revision: 2, Pins: map[string]TenantPin{"backup": futurePin}, Collection: &frozenRoot}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			// given
			db := newProtectionTestBackend()
			payload, err := json.Marshal(scenario.state)
			if err != nil {
				t.Fatal(err)
			}
			db.states[tenant] = payload

			// when
			result, err := (&TenantStore{db: db}).BeginTenantCollection(t.Context(), tenant, "sweep", cutoff)

			// then
			if !errors.Is(err, ErrNodeIntegrity) || result.Generation != 0 || string(db.states[tenant]) != string(payload) {
				t.Fatalf("corrupt protection was used or rewritten: %+v %v", result, err)
			}
		})
	}
}

func TestTenantPinReplayCannotRetireANewerGeneration(t *testing.T) {
	// given
	ctx := t.Context()
	store := &TenantStore{db: newProtectionTestBackend()}
	blank, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	older, err := blank.Apply(ctx, []Mutation{{Key: "task", Value: []byte("older")}})
	if err != nil {
		t.Fatal(err)
	}
	newer, err := older.Apply(ctx, []Mutation{{Key: "task", Value: []byte("newer")}})
	if err != nil {
		t.Fatal(err)
	}
	pin, err := older.PinTenantSnapshot(ctx, "backup", TenantPinBackup)
	if err != nil {
		t.Fatal(err)
	}

	// when and then
	if _, err := newer.PinTenantSnapshot(ctx, "backup", TenantPinBackup); !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("same identifier changed the stored root: %v", err)
	}
	for range 2 {
		if err := store.ReleaseTenantPin(ctx, pin); err != nil {
			t.Fatal(err)
		}
	}
	replacement, err := newer.PinTenantSnapshot(ctx, "backup", TenantPinBackup)
	if err != nil || replacement.Generation <= pin.Generation {
		t.Fatalf("new generation: %+v %v", replacement, err)
	}
	if err := store.ReleaseTenantPin(ctx, pin); !errors.Is(err, ErrTenantPinChanged) {
		t.Fatalf("stale reference released a newer pin: %v", err)
	}
	cutoff := time.Now().UTC().Add(-time.Minute)
	fence, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff.Add(-time.Second)); !errors.Is(err, ErrCollectionActive) {
		t.Fatalf("replayed collection changed its cutoff: %v", err)
	}
	for range 2 {
		if err := store.EndTenantCollection(ctx, fence); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.PlanProtectedTenantCollection(ctx, fence); !errors.Is(err, ErrCollectionFenceLost) {
		t.Fatalf("retired protection still allowed scanning: %v", err)
	}
}

func TestTenantCollectionDoesNotProceedOnUnconfirmedProtectionCAS(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	store := &TenantStore{db: db}
	cutoff := time.Now().Add(-time.Minute)
	db.failCAS = true

	// when and then
	if fence, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff); !errors.Is(err, ErrCommitUnknown) || fence.Generation != 0 {
		t.Fatalf("unverified CAS supplied an active fence: %+v %v", fence, err)
	}
	db.rejectCAS = runtimeCASAttempts
	if fence, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff); !errors.Is(err, ErrHeadChanged) || fence.Generation != 0 {
		t.Fatalf("unapplied CAS supplied an active fence: %+v %v", fence, err)
	}
	if fence, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff); err != nil || fence.Generation != 1 {
		t.Fatalf("no-op attempts changed the protection state: %+v %v", fence, err)
	}
}

func TestTenantCollectionRejectsUnsafeWatermarksAndMissingFence(t *testing.T) {
	// given
	ctx := t.Context()
	store := &TenantStore{db: newProtectionTestBackend()}
	for _, cutoff := range []time.Time{time.Time{}, time.Now().Add(time.Hour)} {
		// when
		fence, err := store.BeginTenantCollection(ctx, "team", "sweep", cutoff)
		// then
		if err == nil || fence.Generation != 0 {
			t.Fatalf("unsafe watermark supplied a fence: %+v %v", fence, err)
		}
	}
	if err := store.EndTenantCollection(ctx, TenantCollectionFence{}); !errors.Is(err, ErrCollectionFenceLost) {
		t.Fatalf("absent fence released collection: %v", err)
	}
	plan, err := store.PlanProtectedTenantCollection(ctx, TenantCollectionFence{})
	if !errors.Is(err, ErrCollectionFenceLost) || len(plan.Candidates) != 0 {
		t.Fatalf("absent fence supplied a plan: %+v %v", plan, err)
	}
}

func TestTenantWritePreservesProtectionWhenReleaseCannotBeConfirmed(t *testing.T) {
	// given
	ctx := t.Context()
	db := newProtectionTestBackend()
	writer := &TenantStore{db: db}
	base, err := writer.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	db.beforeCAS = func() {
		db.beforeCAS = nil
		db.failCAS = true
	}

	// when
	_, err = base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("committed")}})

	// then
	if !errors.Is(err, ErrCommitUnknown) {
		t.Fatalf("release failure was lost: %v", err)
	}
	collector := &TenantStore{db: db}
	current, err := collector.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	assertNode(t, current, "task", "committed", true)
	if _, err := collector.BeginTenantCollection(ctx, "team", "sweep", time.Now().Add(-time.Minute)); !errors.Is(err, ErrTenantWritesInFlight) {
		t.Fatalf("unconfirmed release did not protect the write: %v", err)
	}
}
