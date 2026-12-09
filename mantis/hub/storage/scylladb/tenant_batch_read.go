// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"runtime"
	"slices"
	"sync"
)

type batchNodeReader interface {
	readNodes(context.Context, string, []string) (map[string][]byte, error)
}

type treeReadKey struct {
	key  string
	hash [sha256.Size]byte
}

type pendingTreeRead struct {
	ref  string
	bit  int
	keys []treeReadKey
}

// startTreeRead owns the requested keys so branch partitioning can work in place.
func startTreeRead(ref string, keys []string) pendingTreeRead {
	requests := make([]treeReadKey, len(keys))
	for index, key := range keys {
		requests[index] = treeReadKey{key: key, hash: keyDigest(key)}
	}
	return pendingTreeRead{ref: ref, bit: -1, keys: requests}
}

// splitTreeReadKeys groups the requested keys by the current branch bit.
// A compressed branch can skip bits, so the keys need not already be ordered by this bit.
func splitTreeReadKeys(keys []treeReadKey, bit int) int {
	left, right := 0, len(keys)
	for left < right {
		if digestBit(keys[left].hash, bit) == 0 {
			left++
			continue
		}
		right--
		keys[left], keys[right] = keys[right], keys[left]
	}
	return left
}

// prefetchKeys loads the shared paths into one pinned snapshot's verified cache.
// Only leaves matching the exact requested key can be reused without walking the path again.
func (s Snapshot) prefetchKeys(ctx context.Context, keys []string) error {
	return s.prefetchKeyPaths(ctx, keys, nil)
}

// prefetchKeyPaths lets an exact, verified leaf advertise more keys from this same root.
func (s Snapshot) prefetchKeyPaths(ctx context.Context, keys []string, expand func(string, []byte) ([]string, error)) error {
	leave, err := s.enterSnapshotUse()
	if err != nil {
		return err
	}
	defer leave()
	return s.prefetchPinnedKeys(ctx, keys, expand)
}

// prefetchPinnedKeys assumes the caller already holds the snapshot's read scope.
func (s Snapshot) prefetchPinnedKeys(ctx context.Context, keys []string, expand func(string, []byte) ([]string, error)) error {
	reader, ok := s.store.db.(batchNodeReader)
	if !ok || len(keys) == 0 || s.head.root == "" || s.verifiedNodes == nil {
		return nil
	}
	pending := []pendingTreeRead{startTreeRead(s.head.root, keys)}
	var waiting []pendingTreeRead
	for len(pending) > 0 {
		missing := make(map[string]struct{})
		for len(pending) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			last := len(pending) - 1
			path := pending[last]
			pending = pending[:last]
			node, loaded := s.verifiedNodes[path.ref]
			if !loaded {
				missing[path.ref] = struct{}{}
				// A hint can advance traversal within this round. It cannot
				// supply a node to the caller before the quorum read succeeds.
				if s.useTaskPaths {
					node.Branch, loaded = s.store.taskPaths.get(s.tenant, path.ref)
				}
				if !loaded {
					waiting = append(waiting, path)
					continue
				}
			}
			if node.Branch == nil {
				if (s.verifiedLeaves == nil && expand == nil) ||
					!slices.ContainsFunc(path.keys, func(key treeReadKey) bool { return node.Key == key.key }) {
					continue
				}
				if s.verifiedLeaves != nil {
					s.verifiedLeaves[node.Key] = node.Value
				}
				if expand != nil {
					next, err := expand(node.Key, node.Value)
					if err != nil {
						return err
					}
					if len(next) > 0 {
						pending = append(pending, startTreeRead(s.head.root, next))
					}
				}
				continue
			}
			branch := node.Branch
			if branch.Bit <= path.bit {
				return ErrNodeIntegrity
			}
			split := splitTreeReadKeys(path.keys, branch.Bit)
			if split > 0 {
				pending = append(pending, pendingTreeRead{ref: branch.Children[0], bit: branch.Bit, keys: path.keys[:split]})
			}
			if split < len(path.keys) {
				pending = append(pending, pendingTreeRead{ref: branch.Children[1], bit: branch.Bit, keys: path.keys[split:]})
			}
		}
		pending, waiting = waiting, pending[:0]
		if len(missing) == 0 {
			break
		}
		refs := slices.Collect(maps.Keys(missing))
		bodies, err := reader.readNodes(ctx, s.tenant, refs)
		if err != nil {
			return err
		}
		if err := verifyPrefetchedNodes(ctx, refs, bodies, s.verifiedNodes); err != nil {
			return err
		}
		if s.useTaskPaths {
			s.store.taskPaths.remember(s.tenant, refs, s.verifiedNodes)
		}
	}
	return nil
}

// Each parallel chunk validates enough nodes to amortize goroutine scheduling.
const prefetchedNodeDecodeChunk = 256

// Cap per-snapshot decoding concurrency while leaving capacity for transport and writes.
const maxPrefetchedNodeDecoders = 4

// verifyPrefetchedNodes checks the exact response before extending the pinned cache.
func verifyPrefetchedNodes(ctx context.Context, refs []string, bodies map[string][]byte, verified map[string]treeNode) error {
	if len(bodies) != len(refs) {
		return ErrNodeIntegrity
	}
	decoded := make([]treeNode, len(refs))
	decode := func(start, stop int) error {
		for i := start; i < stop; i++ {
			if err := ctx.Err(); err != nil {
				return err
			}
			ref := refs[i]
			node, err := decodeTreeNode(ref, bodies[ref])
			if err != nil {
				return err
			}
			decoded[i] = node
		}
		return nil
	}
	workers := min(maxPrefetchedNodeDecoders, runtime.GOMAXPROCS(0), len(refs)/prefetchedNodeDecodeChunk)
	if workers <= 1 {
		if err := decode(0, len(refs)); err != nil {
			return err
		}
	} else {
		var group sync.WaitGroup
		failures := make([]error, workers)
		for worker := range workers {
			group.Go(func() {
				start := worker * len(refs) / workers
				stop := (worker + 1) * len(refs) / workers
				failures[worker] = decode(start, stop)
			})
		}
		group.Wait()
		if err := errors.Join(failures...); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for index, ref := range refs {
		verified[ref] = decoded[index]
	}
	return nil
}
