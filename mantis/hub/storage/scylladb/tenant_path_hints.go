// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import "sync"

const taskBranchHintLimit = 2048

type taskBranchAddress struct {
	tenant string
	ref    string
}

// taskBranchHints predicts paths for task reads. Every hinted node still goes
// into the quorum read for the current snapshot. Leaf values are never shared.
type taskBranchHints struct {
	mu       sync.Mutex
	branches map[taskBranchAddress]treeBranch
	fifo     []taskBranchAddress
	next     int
}

func (h *taskBranchHints) get(tenant, ref string) (*treeBranch, bool) {
	h.mu.Lock()
	branch, found := h.branches[taskBranchAddress{tenant: tenant, ref: ref}]
	h.mu.Unlock()
	if !found {
		return nil, false
	}
	return &branch, found
}

func (h *taskBranchHints) remember(tenant string, refs []string, verified map[string]treeNode) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ref := range refs {
		branch := verified[ref].Branch
		if branch == nil {
			continue
		}
		address := taskBranchAddress{tenant: tenant, ref: ref}
		if _, known := h.branches[address]; known {
			continue
		}
		if h.branches == nil {
			h.branches = make(map[taskBranchAddress]treeBranch)
		}
		if len(h.fifo) == taskBranchHintLimit {
			delete(h.branches, h.fifo[h.next])
			h.fifo[h.next] = address
			h.next = (h.next + 1) % taskBranchHintLimit
		} else {
			h.fifo = append(h.fifo, address)
		}
		h.branches[address] = *branch
	}
}
