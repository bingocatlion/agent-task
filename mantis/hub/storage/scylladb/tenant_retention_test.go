// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type inventoryTestBackend struct {
	*memoryTenantBackend
	created map[string]time.Time
	onVisit func()
}

func (db *inventoryTestBackend) visitTenantNodes(_ context.Context, tenant string, visit func(string, time.Time) error) error {
	if db.onVisit != nil {
		db.onVisit()
	}
	for key := range db.nodes {
		if key.tenant == tenant {
			if err := visit(key.ref, db.created[key.ref]); err != nil {
				return err
			}
		}
	}
	return nil
}

func TestTenantNodeRetentionProtectsPinnedAndStagedRoots(t *testing.T) {
	// given
	ctx := t.Context()
	db := &inventoryTestBackend{memoryTenantBackend: newMemoryTenantBackend(), created: map[string]time.Time{}}
	store := &TenantStore{db: db}
	base, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	old, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("old")}})
	if err != nil {
		t.Fatal(err)
	}
	current, err := old.Apply(ctx, []Mutation{{Key: "task", Value: []byte("current")}, {Key: "notes", Value: []byte("published")}})
	if err != nil {
		t.Fatal(err)
	}
	stage := func(value string) string {
		t.Helper()
		tree := nodeTree{snapshot: current, staged: make(map[string][]byte)}
		root, err := tree.change(ctx, "", Mutation{Key: "task", Value: []byte(value)})
		if err != nil {
			t.Fatal(err)
		}
		if err := tree.persist(ctx, root); err != nil {
			t.Fatal(err)
		}
		return root
	}
	expired, pending, recent := stage("abandoned"), stage("in-flight"), stage("recent")
	before := time.Now().UTC().Add(-time.Minute)
	for key := range db.nodes {
		db.created[key.ref] = before.Add(-time.Second)
	}
	db.created[recent] = before

	// when
	plan, err := store.PlanTenantNodeCollection(ctx, "team", []string{old.head.root, pending}, before)

	// then
	if err != nil || !slices.Equal(plan.Candidates, []string{expired}) || plan.Reachable != 5 || plan.RetainedRecent != 1 {
		t.Fatalf("unexpected candidate plan: %+v %v", plan, err)
	}
	caseCount := len(db.nodes)
	db.onVisit = func() {
		if _, err := current.Apply(ctx, []Mutation{{Key: "task", Value: []byte("newer head")}}); err != nil {
			t.Fatal(err)
		}
		for key := range db.nodes {
			if db.created[key.ref].IsZero() {
				db.created[key.ref] = before.Add(time.Second)
			}
		}
		db.onVisit = nil
	}
	_, err = store.PlanTenantNodeCollection(ctx, "team", []string{old.head.root, pending}, before)
	if !errors.Is(err, ErrHeadChanged) || len(db.nodes) <= caseCount {
		t.Fatalf("changed root did not invalidate the plan: %v", err)
	}
}

func TestTenantNodeRetentionFailsClosedWhenProtectedRootIsMissing(t *testing.T) {
	// given
	db := &inventoryTestBackend{memoryTenantBackend: newMemoryTenantBackend(), created: map[string]time.Time{}}
	store := &TenantStore{db: db}
	unreadablePin := contentRef([]byte("missing protected root"))

	// when
	plan, err := store.PlanTenantNodeCollection(t.Context(), "team", []string{unreadablePin}, time.Now().Add(-time.Minute))

	// then
	if !errors.Is(err, ErrNodeIntegrity) || len(plan.Candidates) != 0 {
		t.Fatalf("missing protected root produced a collection plan: %+v %v", plan, err)
	}
}

func TestTenantNodeRetentionRejectsUnsafeInventoryConditions(t *testing.T) {
	// given
	ctx := t.Context()
	db := &inventoryTestBackend{memoryTenantBackend: newMemoryTenantBackend(), created: map[string]time.Time{}}
	store := &TenantStore{db: db}
	base, err := store.Read(ctx, "team")
	if err != nil {
		t.Fatal(err)
	}
	retired, err := base.Apply(ctx, []Mutation{{Key: "task", Value: []byte("old")}})
	if err != nil {
		t.Fatal(err)
	}
	current, err := retired.Apply(ctx, []Mutation{{Key: "task", Value: []byte("new")}})
	if err != nil {
		t.Fatal(err)
	}
	db.created[current.head.root] = time.Now().UTC()

	watermark := time.Now().Add(-time.Minute)
	t.Run("absent creation time", func(t *testing.T) {
		// when
		plan, err := store.PlanTenantNodeCollection(t.Context(), "team", nil, watermark)
		// then
		if !errors.Is(err, ErrNodeIntegrity) || len(plan.Candidates) != 0 {
			t.Fatalf("unknown history produced a collection plan: %+v %v", plan, err)
		}
	})
	t.Run("verified clock regressed", func(t *testing.T) {
		// given
		db.leaseNow = current.head.committedAt.Add(-2 * leaseClockSkew)
		defer func() { db.leaseNow = time.Time{} }()
		// when
		plan, err := store.PlanTenantNodeCollection(t.Context(), "team", nil, watermark)
		// then
		assertRuntimeFault(t, err, "CLOCK_UNSAFE")
		if len(plan.Candidates) != 0 {
			t.Fatalf("unsafe clock produced candidates: %+v", plan)
		}
	})
	t.Run("caller canceled the scan", func(t *testing.T) {
		// given
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		// when
		plan, err := store.PlanTenantNodeCollection(ctx, "team", nil, watermark)
		// then
		if !errors.Is(err, context.Canceled) || len(plan.Candidates) != 0 {
			t.Fatalf("canceled scan returned candidates: %+v %v", plan, err)
		}
	})
}
