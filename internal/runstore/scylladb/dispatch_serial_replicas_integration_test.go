// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"os"
	"strings"
	"sync"
	"sync/atomic"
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

type serialReplicaIterationObserver struct {
	gocql.HostSelectionPolicy
	picks, candidates atomic.Int32
	candidateIDs      sync.Map
}

func (o *serialReplicaIterationObserver) Pick(query gocql.ExecutableQuery) gocql.NextHost {
	next := o.HostSelectionPolicy.Pick(query)
	if query == nil || query.Context().Value(dispatchSerialReplicaKey{}) != true {
		return next
	}
	o.picks.Add(1)
	return func() gocql.SelectedHost {
		host := next()
		if host != nil && host.Token() != nil {
			o.candidates.Add(1)
			o.candidateIDs.Store(host.Info().HostID(), struct{}{})
		}
		return host
	}
}

type dispatchSerialFirstHostObserver struct {
	gocql.HostSelectionPolicy
	mu          sync.Mutex
	members     map[string]map[string]int
	unavailable map[string]int
}

func (o *dispatchSerialFirstHostObserver) Pick(query gocql.ExecutableQuery) gocql.NextHost {
	next := o.HostSelectionPolicy.Pick(query)
	if query == nil || query.Context().Value(dispatchSerialReplicaKey{}) != true {
		return next
	}
	table := "Unknown"
	switch query.Table() {
	case projectTable:
		table = "Project"
	case runnerRegistryTable:
		table = "Runner"
	}
	first := true
	return func() gocql.SelectedHost {
		host := next()
		if !first || host == nil {
			return host
		}
		first = false
		id := host.Info().HostID()
		pool := query.GetSession().GetHostPoolByID(id)
		o.mu.Lock()
		defer o.mu.Unlock()
		o.members[table][id]++
		if pool == nil || pool.GetConnectionCount() == 0 {
			o.unavailable[table]++
		}
		return host
	}
}

func TestScyllaExecutionFixedDispatchSerialReadReplicasRF3(t *testing.T) {
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_ALL_COORDINATORS") != "1" {
		t.Skip("requires all three ScyllaDB fixture endpoints")
	}
	f := testFixedAdmissionCoordinatorWithReplication(t, 3)
	connection := testScyllaConnection(t, f.keyspace)
	connection.Hosts = []string{"127.0.0.1", "127.0.0.2", "127.0.0.3"}
	cluster, err := connection.cluster()
	if err != nil {
		t.Fatal(err)
	}
	observer := &dispatchSerialReadObserver{projects: map[string]int{}, runners: map[string]int{}}
	cluster.QueryObserver = observer
	policy := cluster.PoolConfig.HostSelectionPolicy.(dispatchSerialReplicaPolicy)
	iteration := &serialReplicaIterationObserver{HostSelectionPolicy: policy.HostSelectionPolicy}
	policy.HostSelectionPolicy = iteration
	plan := &dispatchSerialFirstHostObserver{
		HostSelectionPolicy: policy,
		members:             map[string]map[string]int{"Project": {}, "Runner": {}, "Unknown": {}},
		unavailable:         make(map[string]int),
	}
	cluster.PoolConfig.HostSelectionPolicy = plan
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
	pools, readyPools, matchedMembers := 0, 0, 0
	for _, host := range session.GetHosts() {
		pool := session.GetHostPoolByID(host.HostID())
		if pool == nil {
			continue
		}
		pools++
		if pool.GetConnectionCount() == 0 {
			continue
		}
		readyPools++
		var member gocql.UUID
		err := session.QueryWithContext(ctx, "SELECT host_id FROM system.local WHERE key = 'local'").
			SetHostID(host.HostID()).Consistency(gocql.One).Scan(&member)
		if err == nil && member.String() == host.HostID() {
			matchedMembers++
		}
	}
	t.Logf("serial_replica_pools discovered=%d pools=%d ready=%d pinned=%d",
		len(session.GetHosts()), pools, readyPools, matchedMembers)
	if matchedMembers != 3 {
		t.Errorf("the RF3 fixture reached %d of 3 members by identity", matchedMembers)
	}

	candidateMembers := 0
	iteration.candidateIDs.Range(func(_, _ any) bool {
		candidateMembers++
		return true
	})
	observer.mu.Lock()
	defer observer.mu.Unlock()
	t.Logf("serial_replica_iteration picks=%d candidates=%d distinct=%d",
		iteration.picks.Load(), iteration.candidates.Load(), candidateMembers)
	plan.mu.Lock()
	for _, table := range []string{"Project", "Runner", "Unknown"} {
		picks := 0
		for _, count := range plan.members[table] {
			picks += count
		}
		t.Logf("serial_replica_first table=%s members=%d picks=%d unavailable=%d",
			table, len(plan.members[table]), picks, plan.unavailable[table])
	}
	plan.mu.Unlock()
	for name, counts := range map[string]map[string]int{"Project": observer.projects, "Runner": observer.runners} {
		total := 0
		for hostID, count := range counts {
			if hostID == "" {
				t.Fatalf("%s serial read did not identify its coordinator", name)
			}
			total += count
		}
		t.Logf("serial_replica_reads table=%s members=%d first_attempts=%d", name, len(counts), total)
		if len(counts) != 3 || total != reads {
			t.Errorf("%s serial reads reached %d distinct coordinators on %d first attempts, want 3 on %d attempts",
				name, len(counts), total, reads)
		}
	}
}
