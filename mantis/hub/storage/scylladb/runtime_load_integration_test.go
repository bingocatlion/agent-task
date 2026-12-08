//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package scylladb

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func TestLiveScyllaBoardTenThousandTasks(t *testing.T) {
	_, writer, reader := liveRuntimeStores(t)
	key, _ := setupRuntimeFixture(t, writer)
	ctx := t.Context()
	before := liveProjectCursor(t, reader, key)
	const changes, entriesPerChange = 5, 2000
	for change := range changes {
		var checklist strings.Builder
		for n := 1; n <= entriesPerChange; n++ {
			fmt.Fprintf(&checklist, "- [ ] %d.1 Verify application change %d\n", n, n)
		}
		in := checklistImport(t, key, fmt.Sprintf("capacity-%d", change), checklist.String(), true)
		rows, err := writer.ImportRuntimePlan(ctx, in)
		if err != nil || len(rows) != entriesPerChange {
			t.Fatalf("seeded %d tasks in %s, want %d: %v", len(rows), in.Change, entriesPerChange, err)
		}
		t.Logf("imported %d of %d tasks through the normal plan API", (change+1)*entriesPerChange, changes*entriesPerChange)
	}
	counters := &hotTenantCounters{}
	reader.db = &observedLoadCatalog{cqlCatalog: reader.db.(*cqlCatalog), counters: counters}
	started := time.Now()
	board, err := reader.SnapshotRuntimeProject(ctx, key, testAgentBearer)
	elapsed := time.Since(started)
	if err != nil || len(board.Tasks) != changes*entriesPerChange || board.Cursor != before+changes {
		t.Fatalf("snapshot returned %d tasks and cursor %d: %v", len(board.Tasks), board.Cursor, err)
	}
	var dependencies int
	for _, row := range board.Tasks {
		dependencies += len(row.Dependencies)
	}
	if dependencies != changes*(entriesPerChange-1) {
		t.Fatalf("snapshot returned %d dependencies, want %d", dependencies, changes*(entriesPerChange-1))
	}
	t.Logf("tasks=%d dependencies=%d cursor=%d storage_snapshot=%s direct_node_reads=%d batched_node_rounds=%d batched_nodes=%d",
		len(board.Tasks), dependencies, board.Cursor, elapsed, counters.nodeReads.Load(), counters.nodeBatches.Load(), counters.batchedNodes.Load())
}

func TestLiveScyllaQuietTenantWriteSample(t *testing.T) {
	backend, writer, peer := liveRuntimeStores(t)
	key, _ := setupRuntimeFixture(t, writer)
	const writes = 40
	ctx := t.Context()
	before := liveProjectCursor(t, peer, key)
	counters := &hotTenantCounters{}
	writer.db = &observedLoadCatalog{cqlCatalog: backend.cqlCatalog, counters: counters}
	latencies := make([]time.Duration, 0, writes)
	for i := range writes {
		input := taskBatch(key, testAgentBearer, fmt.Sprintf("quiet-%02d", i))
		started := time.Now()
		rows, err := writer.CreateRuntimeTasks(ctx, input)
		latencies = append(latencies, time.Since(started))
		if err != nil || len(rows) != 1 {
			t.Fatalf("uncontended write %d did not publish one task: %v", i, err)
		}
	}
	if after := liveProjectCursor(t, peer, key); after-before != writes {
		t.Fatalf("uncontended writes published %d events, want %d", after-before, writes)
	}
	slices.Sort(latencies)
	t.Logf("agents=1 attempts=%d acknowledged=%d p95=%s node_insert_attempts=%d native_node_reads=%d batched_node_rounds=%d batched_nodes=%d head_cas=%d protection_cas=%d",
		writes, len(latencies), latencies[(len(latencies)*95+99)/100-1], counters.nodes.Load(), counters.nodeReads.Load(), counters.nodeBatches.Load(), counters.batchedNodes.Load(), counters.heads.Load(), counters.protection.Load())
}

func TestLiveScyllaHotTenantWriteSample(t *testing.T) {
	backend, writer, peer := liveRuntimeStores(t)
	sampleHotTenantWrites(t, backend, writer, peer, "shared")
}

func TestLiveScyllaIndependentAdmissionTenantWriteSample(t *testing.T) {
	backend, writer, peer := liveRuntimeRaceStores(t)
	sampleHotTenantWrites(t, backend, writer, peer, "independent")
}

func sampleHotTenantWrites(t *testing.T, backend *stagedHeadBackend, writer, peer *TenantStore, admission string) {
	t.Helper()
	key, _ := setupRuntimeFixture(t, writer)
	const agents, writes = 20, 4
	ctx := t.Context()
	for i := range agents {
		id := fmt.Sprintf("load-agent-%02d", i)
		if _, _, err := writer.CreateRuntimeAgent(ctx, storage.RuntimeAgentDraft{ProjectKey: key, OwnerCredential: testOwnerBearer,
			ID: id, Name: id, Scope: "write", Credential: id + "-isolated-fixture"}); err != nil {
			t.Fatal(err)
		}
	}
	before := liveProjectCursor(t, peer, key)
	counters := &hotTenantCounters{}
	sessions := []*TenantStore{
		{db: &observedLoadCatalog{cqlCatalog: backend.cqlCatalog, counters: counters}},
		{db: &observedLoadCatalog{cqlCatalog: peer.db.(*cqlCatalog), counters: counters}},
	}
	type outcome struct {
		input   storage.RuntimeTaskBatch
		agent   string
		rows    []storage.RuntimeTask
		latency time.Duration
		err     error
	}
	results := make(chan outcome, agents*writes)
	profiles := make(chan taskCreationProfile, agents*writes)
	writeCtx := context.WithValue(ctx, taskCreationProfileKey{}, func(profile taskCreationProfile) { profiles <- profile })
	start := make(chan struct{})
	for i := range agents {
		go func() {
			<-start
			agent := fmt.Sprintf("load-agent-%02d", i)
			for j := range writes {
				in := taskBatch(key, agent+"-isolated-fixture", fmt.Sprintf("load-%02d-%02d", i, j))
				started := time.Now()
				rows, err := sessions[i%len(sessions)].CreateRuntimeTasks(writeCtx, in)
				results <- outcome{input: in, agent: agent, rows: rows, latency: time.Since(started), err: err}
			}
		}()
	}
	close(start)
	successful := make([]time.Duration, 0, agents*writes)
	outcomes := make([]outcome, 0, agents*writes)
	failed := make(map[string]int)
	for range agents * writes {
		result := <-results
		outcomes = append(outcomes, result)
		if result.err != nil {
			category := "unclassified"
			var fault *storage.TaskClaimError
			if errors.As(result.err, &fault) {
				category = fault.Code
			}
			failed[category]++
			continue
		}
		successful = append(successful, result.latency)
	}
	close(profiles)
	if len(profiles) != agents*writes {
		t.Fatalf("got %d write profiles, want %d", len(profiles), agents*writes)
	}
	var timings []taskCreationProfile
	for profile := range profiles {
		timings = append(timings, profile)
	}
	logTaskCreationProfile(t, admission, timings)
	slices.Sort(successful)
	if len(successful) == 0 {
		t.Fatalf("fixture produced no successful writes: %v", failed)
	}
	p95 := successful[(len(successful)*95+99)/100-1]
	page, err := peer.ReadRuntimeProjectEvents(ctx, key, testOwnerBearer, before, true)
	if err != nil {
		t.Fatal(err)
	}
	events := make(map[string]int, len(page.Items))
	for _, event := range page.Items {
		events[event.TaskID]++
	}
	root, err := peer.OpenSnapshot(ctx, key.Tenant)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := root.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	var committed, reconciled int
	for _, result := range outcomes {
		fingerprint, _, err := result.input.CreationReceiptFingerprint()
		if err != nil {
			t.Fatal(err)
		}
		digest, err := result.input.CreationInputDigest()
		if err != nil {
			t.Fatal(err)
		}
		receiptKey := "receipt/create-task/" + key.Project + "/" + result.agent + "/" + result.input.RequestID
		rows, found, err := readTaskReceipt(ctx, root, receiptKey, taskReceipt{Fingerprint: fingerprint, ContentDigest: digest, Count: 1})
		if err != nil {
			t.Fatalf("could not read the request receipt: %v", err)
		}
		if !found {
			if result.err == nil {
				t.Fatal("acknowledged write has no durable receipt")
			}
			continue
		}
		if result.err == nil {
			if len(result.rows) != 1 || result.rows[0].ID != rows[0].ID {
				t.Fatal("acknowledged write disagrees with its receipt")
			}
		} else {
			assertRuntimeFault(t, result.err, "COMMIT_UNKNOWN")
			reconciled++
		}
		if events[rows[0].ID] != 1 {
			t.Fatal("durable receipt lost its event or a task was published twice")
		}
		delete(events, rows[0].ID)
		committed++
	}
	if len(events) != 0 || page.Next-before != int64(committed) {
		t.Fatalf("committed commands (%d) and published events (%d) diverged: %v", committed, len(page.Items), failed)
	}
	cutoff, err := backend.leaseTime(ctx)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := peer.PlanTenantNodeCollection(ctx, key.Tenant, nil, cutoff)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("admission=%s agents=%d attempts=%d acknowledged=%d committed=%d reconciled=%d p95=%s head_cas=%d conflicts=%d node_insert_attempts=%d reached_nodes=%d eligible_nodes=%d cutoff=%s",
		admission, agents, agents*writes, len(successful), committed, reconciled, p95, counters.heads.Load(), counters.conflicts.Load(),
		counters.nodes.Load(), plan.Reachable, len(plan.Candidates), cutoff.Format(time.RFC3339Nano))
	t.Logf("protection_cas=%d protection_conflicts=%d native_node_reads=%d batched_node_rounds=%d batched_nodes=%d", counters.protection.Load(), counters.protectionConflicts.Load(), counters.nodeReads.Load(), counters.nodeBatches.Load(), counters.batchedNodes.Load())
	t.Logf("conditional_node_batches=%d applied_node_batches=%d rejected_node_batches=%d uncertain_node_batches=%d",
		counters.nodeWritesBatched.Load(), counters.nodeBatchApplied.Load(), counters.nodeBatchRejected.Load(), counters.nodeBatchUncertain.Load())
	t.Logf("same_bucket_insert_overlaps=%d", counters.bucketOverlaps.Load())
	if len(failed) > 0 {
		t.Logf("storage errors by category: %v", failed)
	}
}

// Report p95 independently per phase and the mean phase durations among
// the same slowest requests. Only the latter can be added across phases.
func logTaskCreationProfile(t *testing.T, admission string, samples []taskCreationProfile) {
	t.Helper()
	type phaseStats struct {
		P95MS      float64 `json:"p95_ms"`
		TailMeanMS float64 `json:"tail_mean_ms"`
	}
	phases := []struct {
		name string
		read func(taskCreationProfile) time.Duration
	}{
		{"queue", func(p taskCreationProfile) time.Duration { return p.queue }},
		{"admission", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationAdmission] }},
		{"pin", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationPin] }},
		{"planning", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationPlan] }},
		{"staging", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationStage] }},
		{"witness", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationWitness] }},
		{"head", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationHead] }},
		{"cleanup", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationCleanup] }},
		{"other", func(p taskCreationProfile) time.Duration { return p.stages[taskCreationOther] }},
		{"total", func(p taskCreationProfile) time.Duration { return p.total }},
	}
	var retries int
	for _, sample := range samples {
		var elapsed time.Duration
		for _, phase := range phases[:len(phases)-1] {
			elapsed += phase.read(sample)
		}
		if elapsed != sample.total || sample.queue < 0 || sample.attempts < 1 {
			t.Fatalf("incomplete or overlapping timing: %+v", sample)
		}
		if sample.attempts > 1 {
			retries++
		}
	}
	slices.SortFunc(samples, func(a, b taskCreationProfile) int { return cmp.Compare(a.total, b.total) })
	tail := samples[len(samples)-(len(samples)+9)/10:]
	stats := make(map[string]phaseStats)
	for _, phase := range phases {
		values := make([]time.Duration, len(samples))
		for i, sample := range samples {
			values[i] = phase.read(sample)
		}
		slices.Sort(values)
		var tailTotal time.Duration
		for _, sample := range tail {
			tailTotal += phase.read(sample)
		}
		stats[phase.name] = phaseStats{P95MS: float64(values[(len(values)*95+99)/100-1]) / float64(time.Millisecond),
			TailMeanMS: float64(tailTotal) / float64(len(tail)) / float64(time.Millisecond)}
	}
	data, err := json.Marshal(struct {
		Admission string                `json:"admission"`
		Samples   int                   `json:"samples"`
		Tail      int                   `json:"tail_samples"`
		Retried   int                   `json:"requests_in_retried_batches"`
		Phases    map[string]phaseStats `json:"phases"`
	}{admission, len(samples), len(tail), retries, stats})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("phase_profile=%s", data)
}

type hotTenantCounters struct {
	heads, conflicts, nodes                    atomic.Int64
	protection, protectionConflicts, nodeReads atomic.Int64
	nodeBatches, batchedNodes                  atomic.Int64
	nodeWritesBatched, nodeBatchApplied        atomic.Int64
	nodeBatchRejected, nodeBatchUncertain      atomic.Int64
	// The load fixture instruments creation in a single tenant.
	bucketInFlight [256]atomic.Int64
	bucketOverlaps atomic.Int64
}

type observedLoadCatalog struct {
	*cqlCatalog
	counters *hotTenantCounters
}

func (db *observedLoadCatalog) compareHead(ctx context.Context, tenant string, previous, next tenantHead) (bool, error) {
	db.counters.heads.Add(1)
	applied, err := db.cqlCatalog.compareHead(ctx, tenant, previous, next)
	if err == nil && !applied {
		db.counters.conflicts.Add(1)
	}
	return applied, err
}

func (db *observedLoadCatalog) insertNode(ctx context.Context, tenant, ref string, body []byte) error {
	bucket, err := bucketFor(ref)
	if err != nil {
		return err
	}
	inFlight := &db.counters.bucketInFlight[bucket]
	if inFlight.Add(1) > 1 {
		db.counters.bucketOverlaps.Add(1)
	}
	defer inFlight.Add(-1)
	db.counters.nodes.Add(1)
	return db.cqlCatalog.insertNode(ctx, tenant, ref, body)
}

func (db *observedLoadCatalog) insertNodeGroup(ctx context.Context, tenant string, refs []string, bodies map[string][]byte) (bool, error) {
	// The native adapter declines oversized groups before issuing CQL.
	var total int
	for _, ref := range refs {
		total += len(bodies[ref])
	}
	if len(refs) < 2 || total > maxConditionalNodeGroupBytes {
		return db.cqlCatalog.insertNodeGroup(ctx, tenant, refs, bodies)
	}
	bucket, err := bucketFor(refs[0])
	if err != nil {
		return false, err
	}
	inFlight := &db.counters.bucketInFlight[bucket]
	if inFlight.Add(1) > 1 {
		db.counters.bucketOverlaps.Add(1)
	}
	defer inFlight.Add(-1)
	db.counters.nodeWritesBatched.Add(1)
	db.counters.nodes.Add(int64(len(refs)))
	applied, err := db.cqlCatalog.insertNodeGroup(ctx, tenant, refs, bodies)
	switch {
	case err != nil:
		db.counters.nodeBatchUncertain.Add(1)
	case applied:
		db.counters.nodeBatchApplied.Add(1)
	default:
		db.counters.nodeBatchRejected.Add(1)
	}
	return applied, err
}

func (db *observedLoadCatalog) compareProtection(ctx context.Context, tenant string, previous int64, next tenantProtectionState) (bool, error) {
	db.counters.protection.Add(1)
	applied, err := db.cqlCatalog.compareProtection(ctx, tenant, previous, next)
	if err == nil && !applied {
		db.counters.protectionConflicts.Add(1)
	}
	return applied, err
}

func (db *observedLoadCatalog) readNode(ctx context.Context, tenant, ref string) ([]byte, error) {
	db.counters.nodeReads.Add(1)
	return db.cqlCatalog.readNode(ctx, tenant, ref)
}

func (db *observedLoadCatalog) readNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	db.counters.nodeBatches.Add(1)
	db.counters.batchedNodes.Add(int64(len(refs)))
	return db.cqlCatalog.readNodes(ctx, tenant, refs)
}

func (db *observedLoadCatalog) readAvailableNodes(ctx context.Context, tenant string, refs []string) (map[string][]byte, error) {
	db.counters.nodeBatches.Add(1)
	db.counters.batchedNodes.Add(int64(len(refs)))
	return db.cqlCatalog.readAvailableNodes(ctx, tenant, refs)
}
