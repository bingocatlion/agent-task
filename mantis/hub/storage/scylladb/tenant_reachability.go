// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"context"
	"crypto/sha256"
)

func (s Snapshot) readNodeBody(ctx context.Context, ref string) ([]byte, error) {
	return s.store.db.readNode(ctx, s.tenant, ref)
}

// walkReachable validates the compressed trie before visiting each node, children first.
// The representative digest of each subtree proves the compressed prefix at its parent.
func walkReachable(ctx context.Context, root string, read func(context.Context, string) ([]byte, error), visit func(string, []byte)) error {
	return walkReachableNodes(ctx, root, read, func(ref string, _ treeNode, body []byte) error {
		visit(ref, body)
		return nil
	})
}

func walkReachableNodes(ctx context.Context, root string, read func(context.Context, string) ([]byte, error),
	visit func(string, treeNode, []byte) error) error {
	if root == "" {
		return nil
	}
	seen := make(map[string]bool)
	var walk func(string, int) ([sha256.Size]byte, error)
	walk = func(ref string, previousBit int) ([sha256.Size]byte, error) {
		var empty [sha256.Size]byte
		if err := ctx.Err(); err != nil {
			return empty, err
		}
		if !validNodeRef(ref) || seen[ref] {
			return empty, ErrNodeIntegrity
		}
		seen[ref] = true
		body, err := read(ctx, ref)
		if err != nil {
			return empty, err
		}
		node, err := decodeTreeNode(ref, body)
		if err != nil {
			return empty, err
		}
		if node.Branch == nil {
			return keyDigest(node.Key), visit(ref, node, body)
		}
		branch := node.Branch
		if branch.Bit <= previousBit {
			return empty, ErrNodeIntegrity
		}
		left, err := walk(branch.Children[0], branch.Bit)
		if err != nil {
			return empty, err
		}
		right, err := walk(branch.Children[1], branch.Bit)
		if err != nil {
			return empty, err
		}
		if differingBit(left, right) != branch.Bit || digestBit(left, branch.Bit) != 0 {
			return empty, ErrNodeIntegrity
		}
		return left, visit(ref, node, body)
	}
	_, err := walk(root, -1)
	return err
}
