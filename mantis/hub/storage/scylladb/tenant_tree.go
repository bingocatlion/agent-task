// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/bits"
	"slices"
	"sync"
	"unicode/utf8"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

type treeNode struct {
	Key    string      `json:"key,omitempty"`
	Value  []byte      `json:"value,omitempty"`
	Branch *treeBranch `json:"branch,omitempty"`
}

type treeBranch struct {
	Bit      int       `json:"bit"`
	Children [2]string `json:"children"`
}

type treeStep struct {
	ref    string
	branch treeBranch
	edge   int
}

// nodeTree overlays a compressed binary trie with nodes prepared by one command.
type nodeTree struct {
	snapshot Snapshot
	staged   map[string][]byte
}

// Bound the number of staged references in flight for one publication.
const quorumNodeWriteWindow = 64

func keyDigest(key string) [sha256.Size]byte { return sha256.Sum256([]byte(key)) }

func contentRef(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

func validNodeRef(ref string) bool {
	if len(ref) != 2*sha256.Size {
		return false
	}
	for _, c := range ref {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func digestBit(digest [sha256.Size]byte, position int) int {
	return int(digest[position/8]>>(7-position%8)) & 1
}

func differingBit(a, b [sha256.Size]byte) int {
	for i := range a {
		if different := a[i] ^ b[i]; different != 0 {
			return i*8 + bits.LeadingZeros8(different)
		}
	}
	return -1
}

func (t nodeTree) walk(ctx context.Context, root string, hash [sha256.Size]byte) ([]treeStep, string, treeNode, error) {
	var path []treeStep
	previousBit := -1
	for ref := root; ref != ""; {
		node, err := t.load(ctx, ref)
		if err != nil {
			return nil, "", treeNode{}, err
		}
		if node.Branch == nil {
			leafHash := keyDigest(node.Key)
			for _, step := range path {
				if digestBit(leafHash, step.branch.Bit) != step.edge {
					return nil, "", treeNode{}, ErrNodeIntegrity
				}
			}
			return path, ref, node, nil
		}
		branch := *node.Branch
		if branch.Bit <= previousBit {
			return nil, "", treeNode{}, ErrNodeIntegrity
		}
		previousBit = branch.Bit
		edge := digestBit(hash, branch.Bit)
		path = append(path, treeStep{ref: ref, branch: branch, edge: edge})
		ref = branch.Children[edge]
	}
	return nil, "", treeNode{}, nil
}

func (t nodeTree) load(ctx context.Context, ref string) (treeNode, error) {
	if body, staged := t.staged[ref]; staged {
		return decodeTreeNode(ref, body)
	}
	if node, found := t.snapshot.verifiedNodes[ref]; found {
		return node, ctx.Err()
	}
	body, err := t.snapshot.store.db.readNode(ctx, t.snapshot.tenant, ref)
	if err != nil {
		return treeNode{}, err
	}
	node, err := decodeTreeNode(ref, body)
	if err == nil && t.snapshot.verifiedNodes != nil {
		t.snapshot.verifiedNodes[ref] = node
	}
	return node, err
}

func decodeTreeNode(ref string, body []byte) (treeNode, error) {
	if contentRef(body) != ref {
		return treeNode{}, ErrNodeIntegrity
	}
	var node treeNode
	if err := json.Unmarshal(body, &node); err != nil {
		return treeNode{}, ErrNodeIntegrity
	}
	if node.Branch == nil {
		if node.Key == "" || !utf8.ValidString(node.Key) {
			return treeNode{}, ErrNodeIntegrity
		}
	} else {
		branch := node.Branch
		if node.Key != "" || len(node.Value) != 0 || branch.Bit < 0 || branch.Bit >= sha256.Size*8 ||
			!validNodeRef(branch.Children[0]) || !validNodeRef(branch.Children[1]) || branch.Children[0] == branch.Children[1] {
			return treeNode{}, ErrNodeIntegrity
		}
	}
	return node, nil
}

func (t nodeTree) stage(node treeNode) (string, error) {
	body, err := json.Marshal(node)
	if err != nil {
		return "", err
	}
	ref := contentRef(body)
	t.staged[ref] = body
	return ref, nil
}

func (t nodeTree) change(ctx context.Context, root string, edit Mutation) (string, error) {
	hash := keyDigest(edit.Key)
	path, leafRef, leaf, err := t.walk(ctx, root, hash)
	if err != nil {
		return "", err
	}
	if edit.Delete {
		if leaf.Key != edit.Key {
			return root, nil
		}
		if len(path) == 0 {
			return "", nil
		}
		parent := path[len(path)-1]
		return t.copyPath(path[:len(path)-1], parent.branch.Children[1-parent.edge])
	}
	if leaf.Key == edit.Key && bytes.Equal(leaf.Value, edit.Value) {
		return root, nil
	}
	newLeaf, err := t.stage(treeNode{Key: edit.Key, Value: edit.Value})
	if err != nil {
		return "", err
	}
	if leafRef == "" || leaf.Key == edit.Key {
		return t.copyPath(path, newLeaf)
	}
	position := differingBit(hash, keyDigest(leaf.Key))
	if position < 0 {
		return "", errors.New("ScyllaDB tenant key hash collision")
	}
	cut := 0
	for cut < len(path) && path[cut].branch.Bit < position {
		cut++
	}
	subtree := leafRef
	if cut < len(path) {
		subtree = path[cut].ref
	}
	branch := treeBranch{Bit: position}
	edge := digestBit(hash, position)
	branch.Children[edge], branch.Children[1-edge] = newLeaf, subtree
	newParent, err := t.stage(treeNode{Branch: &branch})
	if err != nil {
		return "", err
	}
	return t.copyPath(path[:cut], newParent)
}

func (t nodeTree) copyPath(path []treeStep, ref string) (string, error) {
	for i := len(path) - 1; i >= 0; i-- {
		step := path[i]
		step.branch.Children[step.edge] = ref
		var err error
		ref, err = t.stage(treeNode{Branch: &step.branch})
		if err != nil {
			return "", err
		}
	}
	return ref, nil
}

// persist verifies every new node reachable from the final root before publishing it.
func (t nodeTree) persist(ctx context.Context, ref string) error {
	refs, err := t.reachableStagedRefs(ctx, ref)
	if err != nil {
		return err
	}
	db := t.snapshot.store.db
	reader, batchReads := db.(batchNodeReader)
	_, native := db.(nativeTenantProtection)
	switch {
	case native && batchReads:
		if err := t.persistQuorumTree(ctx, refs, reader); err != nil {
			return err
		}
		if t.snapshot.verifiedStage != nil {
			for _, ref := range refs {
				t.snapshot.verifiedStage[ref] = struct{}{}
			}
		}
	case native:
		for batch := range slices.Chunk(refs, 4) {
			if err := t.persistBatch(ctx, batch); err != nil {
				return err
			}
		}
	default:
		for _, ref := range refs {
			if err := t.persistNode(ctx, ref, t.staged[ref]); err != nil {
				return err
			}
		}
	}
	for _, ref := range refs {
		delete(t.staged, ref)
	}
	return ctx.Err()
}

func (t nodeTree) reachableStagedRefs(ctx context.Context, root string) ([]string, error) {
	var refs []string
	seen := make(map[string]bool)
	var visit func(string) error
	visit = func(ref string) error {
		body, staged := t.staged[ref]
		if !staged || seen[ref] {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		node, err := decodeTreeNode(ref, body)
		if err != nil {
			return err
		}
		seen[ref] = true
		if node.Branch != nil {
			for _, child := range node.Branch.Children {
				if err := visit(child); err != nil {
					return err
				}
			}
		}
		refs = append(refs, ref)
		return nil
	}
	if err := visit(root); err != nil {
		return nil, err
	}
	return refs, nil
}

func (t nodeTree) persistBatch(ctx context.Context, refs []string) error {
	failures := make([]error, len(refs))
	var writes sync.WaitGroup
	for i, ref := range refs {
		writes.Go(func() { failures[i] = t.persistNode(ctx, ref, t.staged[ref]) })
	}
	writes.Wait()
	return errors.Join(failures...)
}

type conditionalNodeBatchWriter interface {
	insertNodeGroup(context.Context, string, []string, map[string][]byte) (bool, error)
}

const (
	maxConditionalNodeGroupRefs  = 4
	maxConditionalNodeGroupBytes = 32 << 10
)

type availableNodeReader interface {
	readAvailableNodes(context.Context, string, []string) (map[string][]byte, error)
}

// Large stages let each partition verify its writes before consuming the next
// part of its queue. A slow bucket does not block other buckets at a window
// boundary. Every group still verifies its bytes before the root can publish.
func (t nodeTree) persistQuorumTree(ctx context.Context, refs []string, reader batchNodeReader) error {
	if len(refs) <= quorumNodeWriteWindow {
		if len(refs) == 0 {
			return ctx.Err()
		}
		return t.persistQuorumBatch(ctx, refs, reader)
	}
	var buckets [256][]string
	for _, ref := range refs {
		bucket, err := bucketFor(ref)
		if err != nil {
			return err
		}
		buckets[bucket] = append(buckets[bucket], ref)
	}
	pending := semaphore.NewWeighted(quorumNodeWriteWindow)
	group, stage := errgroup.WithContext(ctx)
	for _, bucket := range buckets {
		if len(bucket) == 0 {
			continue
		}
		group.Go(func() error {
			for refs := range slices.Chunk(bucket, maxConditionalNodeGroupRefs) {
				weight := int64(len(refs))
				if err := pending.Acquire(stage, weight); err != nil {
					return err
				}
				err := t.persistQuorumBatch(stage, refs, reader)
				pending.Release(weight)
				if err != nil {
					return err
				}
			}
			return nil
		})
	}
	return group.Wait()
}

// persistQuorumBatch checks previously staged addresses at quorum in parallel
// with new writes. An unresolved check falls back to conditional staging.
func (t nodeTree) persistQuorumBatch(ctx context.Context, refs []string, reader batchNodeReader) error {
	if len(t.snapshot.verifiedStage) == 0 {
		return t.writeQuorumBatch(ctx, refs, reader)
	}
	var reused, fresh []string
	for _, ref := range refs {
		if _, known := t.snapshot.verifiedStage[ref]; known {
			reused = append(reused, ref)
		} else {
			fresh = append(fresh, ref)
		}
	}
	if len(reused) == 0 {
		return t.writeQuorumBatch(ctx, fresh, reader)
	}
	read := reader.readNodes
	available, canReadMissing := reader.(availableNodeReader)
	if canReadMissing {
		read = available.readAvailableNodes
	}
	var checked sync.WaitGroup
	var rows map[string][]byte
	var readErr error
	checked.Go(func() {
		rows, readErr = read(ctx, t.snapshot.tenant, reused)
	})
	var writeErr error
	if len(fresh) > 0 {
		writeErr = t.writeQuorumBatch(ctx, fresh, reader)
	}
	checked.Wait()
	if writeErr != nil {
		return writeErr
	}
	if readErr != nil {
		if canReadMissing && errors.Is(readErr, ErrNodeIntegrity) {
			return readErr
		}
		return t.writeQuorumBatch(ctx, reused, reader)
	}
	var missing []string
	for _, ref := range reused {
		body, found := rows[ref]
		if canReadMissing && !found {
			missing = append(missing, ref)
			continue
		}
		if !bytes.Equal(body, t.staged[ref]) {
			return ErrNodeIntegrity
		}
	}
	if len(missing) != 0 {
		// Wait for fresh writes before restaging a missing row in any of
		// their partitions, then require complete verification of that subset.
		return t.writeQuorumBatch(ctx, missing, reader)
	}
	return nil
}

// writeQuorumBatch stages immutable objects and confirms their exact bytes.
func (t nodeTree) writeQuorumBatch(ctx context.Context, refs []string, reader batchNodeReader) error {
	db, tenant := t.snapshot.store.db, t.snapshot.tenant
	batchWriter, _ := db.(conditionalNodeBatchWriter)
	groupReader, _ := db.(availableNodeReader)
	partitions := make(map[int][]int, len(refs))
	for i, ref := range refs {
		bucket, err := bucketFor(ref)
		if err != nil {
			return err
		}
		partitions[bucket] = append(partitions[bucket], i)
	}
	failures := make([]error, len(refs))
	groupFaults := make([]error, len(refs))
	var writes sync.WaitGroup
	// Conditional writes for one CQL partition contend on the same Paxos
	// state even when their clustering keys differ.
	for _, indices := range partitions {
		writes.Go(func() {
			for group := range slices.Chunk(indices, maxConditionalNodeGroupRefs) {
				var existing map[string][]byte
				if batchWriter != nil && len(group) > 1 {
					groupedRefs := make([]string, 0, len(group))
					var size int
					for _, i := range group {
						groupedRefs = append(groupedRefs, refs[i])
						size += len(t.staged[refs[i]])
					}
					applied, err := batchWriter.insertNodeGroup(ctx, tenant, groupedRefs, t.staged)
					if err == nil && applied {
						continue
					}
					if err == nil && groupReader != nil && size <= maxConditionalNodeGroupBytes {
						// A known rejection can mean some rows already exist. A
						// quorum read avoids another CAS on exact existing rows.
						existing, err = groupReader.readAvailableNodes(ctx, tenant, groupedRefs)
						if errors.Is(err, ErrNodeIntegrity) {
							groupFaults[group[0]] = err
							return
						}
						if err != nil {
							existing = nil
						}
					}
					for ref, body := range existing {
						if !bytes.Equal(body, t.staged[ref]) {
							groupFaults[group[0]] = ErrNodeIntegrity
							return
						}
					}
				}
				for _, i := range group {
					ref := refs[i]
					if _, confirmed := existing[ref]; confirmed {
						continue
					}
					failures[i] = db.insertNode(ctx, tenant, ref, t.staged[ref])
				}
			}
		})
	}
	writes.Wait()
	if err := errors.Join(groupFaults...); err != nil {
		return err
	}
	rows, err := reader.readNodes(ctx, tenant, refs)
	if err != nil {
		if errors.Is(err, ctx.Err()) {
			return ctx.Err()
		}
		retried := false
		for i, writeErr := range failures {
			if writeErr == nil {
				continue
			}
			// An uncertain insert may be absent. Reconcile that address using
			// the same single-node policy before rechecking the complete batch.
			if err := t.persistNode(ctx, refs[i], t.staged[refs[i]]); err != nil {
				return err
			}
			retried = true
		}
		if !retried {
			return errors.Join(ErrNodeIntegrity, err)
		}
		rows, err = reader.readNodes(ctx, tenant, refs)
		if err != nil {
			return errors.Join(ErrNodeIntegrity, err)
		}
	}
	for i, ref := range refs {
		if !bytes.Equal(rows[ref], t.staged[ref]) {
			return errors.Join(ErrNodeIntegrity, failures[i])
		}
	}
	return nil
}

func (t nodeTree) persistNode(ctx context.Context, ref string, body []byte) error {
	db, tenant := t.snapshot.store.db, t.snapshot.tenant
	var writeErr, readErr error
	for range 2 {
		if err := ctx.Err(); err != nil {
			return err
		}
		writeErr = db.insertNode(ctx, tenant, ref, body)
		observed, err := db.readNode(ctx, tenant, ref)
		readErr = err
		if readErr == nil && bytes.Equal(observed, body) {
			return nil
		}
		// Retry the same conditional insert only when the write was
		// unconfirmed and quorum readback found no row at that address.
		if writeErr == nil || readErr != nil || observed != nil {
			break
		}
	}
	return errors.Join(ErrNodeIntegrity, writeErr, readErr)
}
