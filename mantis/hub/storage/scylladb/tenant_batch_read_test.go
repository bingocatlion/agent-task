// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"testing"
)

type taskPathHintFixture struct {
	*memoryTenantBackend
	rounds  [][]string
	missing string
}

func (db *taskPathHintFixture) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	db.rounds = append(db.rounds, slices.Clone(refs))
	out := make(map[string][]byte, len(refs))
	for _, ref := range refs {
		if ref == db.missing {
			continue
		}
		body, err := db.readNode(ctx, tenant, ref)
		if err != nil {
			return nil, err
		}
		out[ref] = body
	}
	return out, nil
}

func TestScyllaTaskPathHintsGroupReadsWithoutTrustingCachedNodes(t *testing.T) {
	ctx := t.Context()
	db := &taskPathHintFixture{memoryTenantBackend: newMemoryTenantBackend()}
	store := &TenantStore{db: db}
	const tenant = "task-paths"
	start, err := store.Read(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	keys := []string{"alpha", "beta", "gamma", "delta", "epsilon"}
	edits := make([]Mutation, len(keys))
	for i, key := range keys {
		edits[i] = Mutation{Key: key, Value: []byte(key)}
	}
	head, err := start.Apply(ctx, edits)
	if err != nil {
		t.Fatal(err)
	}
	prefetch := func() (Snapshot, error) {
		db.rounds = nil
		view := head
		view.useTaskPaths = true
		view.verifiedNodes = make(map[string]treeNode)
		view.verifiedLeaves = make(map[string][]byte)
		return view, view.prefetchKeys(ctx, keys)
	}
	if _, err := prefetch(); err != nil || len(db.rounds) < 2 {
		t.Fatalf("cold prefetch must read multiple levels: %v (%d rounds)", err, len(db.rounds))
	}
	cold := slices.Concat(db.rounds...)
	slices.Sort(cold)
	view, err := prefetch()
	warm := slices.Concat(db.rounds...)
	slices.Sort(warm)
	if err != nil || len(db.rounds) != 1 || !slices.Equal(cold, warm) {
		t.Fatalf("hints changed the nodes read or did not combine them: %v (%d rounds)", err, len(db.rounds))
	}
	for _, key := range keys {
		if string(view.verifiedLeaves[key]) != key {
			t.Fatalf("wrong verified leaf for %s", key)
		}
	}
	if _, found := store.taskPaths.get("other-tenant", head.head.root); found {
		t.Fatal("a cached branch crossed a tenant boundary")
	}
	db.missing = head.head.root
	view, err = prefetch()
	if !errors.Is(err, ErrNodeIntegrity) || len(view.verifiedNodes) != 0 || len(view.verifiedLeaves) != 0 {
		t.Fatalf("a hint substituted for missing quorum data: %v", err)
	}
}

func TestPrefetchedNodeRound_OnlyCachesVerifiedBatch(t *testing.T) {
	const size = 1024
	refs := make([]string, 0, size)
	bodies := make(map[string][]byte, size)
	for i := range size {
		body, err := json.Marshal(treeNode{Key: fmt.Sprintf("batch-task-%d", i), Value: []byte(`{"status":"todo"}`)})
		if err != nil {
			t.Fatal(err)
		}
		ref := contentRef(body)
		refs = append(refs, ref)
		bodies[ref] = body
	}
	last := refs[len(refs)-1]
	original := bodies[last]
	bodies[last] = []byte(`{"key":"wrong-content-address"}`)
	cache := make(map[string]treeNode)
	if err := verifyPrefetchedNodes(t.Context(), refs, bodies, cache); !errors.Is(err, ErrNodeIntegrity) || len(cache) != 0 {
		t.Fatalf("corrupt batch updated %d nodes, error = %v", len(cache), err)
	}
	bodies[last] = original
	if err := verifyPrefetchedNodes(t.Context(), refs, bodies, cache); err != nil || len(cache) != size {
		t.Fatalf("valid batch updated %d nodes, error = %v", len(cache), err)
	}
	for i, ref := range refs {
		if node := cache[ref]; node.Key != fmt.Sprintf("batch-task-%d", i) || string(node.Value) != `{"status":"todo"}` {
			t.Fatalf("verified cache did not retain the exact leaf at position %d", i)
		}
	}
}
