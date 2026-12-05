// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
)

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
