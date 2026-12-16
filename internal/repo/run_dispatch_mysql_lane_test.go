// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"slices"
	"strconv"
	"testing"

	"agentflow/internal/domain"
)

func TestMySQLDispatchLaneTakesBoundedFIFOPrefix(t *testing.T) {
	for _, test := range []struct {
		name          string
		snapshotBytes int
		nodes         int
		events        int
		want          int
	}{
		{name: "compact", snapshotBytes: 1 << 10, nodes: 1, events: 1, want: 32},
		{name: "snapshot bytes", snapshotBytes: 32 << 10, want: 16},
		{name: "node rows", snapshotBytes: 1 << 10, nodes: 64, want: 16},
		{name: "event rows", snapshotBytes: 1 << 10, events: 16, want: 16},
	} {
		t.Run(test.name, func(t *testing.T) {
			run := domain.Run{Nodes: make(map[string]*domain.NodeRun, test.nodes), Events: make([]domain.RunEvent, test.events)}
			for i := 0; i < test.nodes; i++ {
				run.Nodes[strconv.Itoa(i)] = &domain.NodeRun{}
			}
			requests := make([]*mysqlDispatchRequest, 40)
			for i := range requests {
				requests[i] = &mysqlDispatchRequest{run: run, snapshotBytes: test.snapshotBytes}
			}
			lane := mysqlDispatchLane{waiters: slices.Clone(requests)}
			if got := lane.takeBatch(); !slices.Equal(got, requests[:test.want]) {
				t.Fatalf("selected %d FIFO requests, want %d", len(got), test.want)
			}
			if !slices.Equal(lane.waiters, requests[test.want:]) {
				t.Fatal("batch changed the remaining FIFO order")
			}
		})
	}
}

func TestMySQLDispatchLaneKeepsByteLimitedHeadAheadOfSmallerRequest(t *testing.T) {
	requests := make([]*mysqlDispatchRequest, 18)
	for i := range requests {
		requests[i] = &mysqlDispatchRequest{snapshotBytes: 32 << 10}
	}
	requests[15].snapshotBytes--
	requests[17].snapshotBytes = 1
	lane := mysqlDispatchLane{waiters: slices.Clone(requests)}
	if got := lane.takeBatch(); !slices.Equal(got, requests[:16]) {
		t.Fatalf("selected %d FIFO requests, want 16", len(got))
	}
	if got := lane.takeBatch(); !slices.Equal(got, requests[16:]) {
		t.Fatal("the next batch skipped the byte-limited head")
	}
}
