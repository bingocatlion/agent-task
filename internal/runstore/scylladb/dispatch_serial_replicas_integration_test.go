// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

type dispatchSerialReadObserver struct {
	mu       sync.Mutex
	projects map[string]int
	runners  map[string]int
}

func (o *dispatchSerialReadObserver) ObserveQuery(ctx context.Context, query gocql.ObservedQuery) {
	if query.Attempt != 0 || query.Err != nil || query.Host == nil ||
		ctx.Value(dispatchSerialReplicaKey{}) != true {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	switch {
	case strings.HasSuffix(query.Statement, " WHERE project_id = ?"):
		o.projects[query.Host.HostID()]++
	case strings.HasSuffix(query.Statement, " WHERE runner_id = ?"):
		o.runners[query.Host.HostID()]++
	}
}

func testFixedDispatchSerialReadReplicas(t *testing.T) {
	f := testFixedAdmissionCoordinatorWithReplication(t, 3)
	cluster, err := testScyllaConnection(t, f.keyspace).cluster()
	if err != nil {
		t.Fatal(err)
	}
	observer := &dispatchSerialReadObserver{projects: map[string]int{}, runners: map[string]int{}}
	cluster.QueryObserver = observer
	session, err := cluster.CreateSession()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(session.Close)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), 30*time.Second)
	defer cancel()
	registry := openTestRunners(t, ctx, session, f.keyspace)
	runs, err := OpenRunsRepo(ctx, session, f.keyspace)
	if err != nil {
		t.Fatal(err)
	}
	coordinator, err := OpenFixedAdmissionCoordinator(ctx, session, f.keyspace, runs, registry)
	if err != nil {
		t.Fatal(err)
	}

	const reads = 54
	for range reads {
		project, err := registry.projects.ReadDispatchProject(ctx, coordinatorProject)
		if err != nil || project == nil || project.Membership().OwnerID != f.owner {
			t.Fatalf("fixed dispatch lost the current project authority: %v", err)
		}
		runner, err := coordinator.readMeasuredTargetRunner(ctx, coordinatorRunner)
		if err != nil || runner.row.id != coordinatorRunner || runner.row.ownerID != f.owner || runner.row.hash != f.hash {
			t.Fatalf("fixed dispatch lost the current Runner authority: %v", err)
		}
	}
	observer.mu.Lock()
	defer observer.mu.Unlock()
	for name, counts := range map[string]map[string]int{"Project": observer.projects, "Runner": observer.runners} {
		total := 0
		for hostID, count := range counts {
			if hostID == "" {
				t.Fatalf("%s serial read did not identify its coordinator", name)
			}
			total += count
		}
		if len(counts) != 3 || total != reads {
			t.Fatalf("%s serial reads reached %d distinct coordinators on %d first attempts, want 3 on %d attempts",
				name, len(counts), total, reads)
		}
	}
}
