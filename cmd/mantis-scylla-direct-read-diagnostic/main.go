// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"agentflow/internal/runstore/scylladb"
	"github.com/gocql/gocql"
)

const (
	fixtureRoot = "/fixture"
	dataCenter  = "mantis_dc"
	keyspace    = "mantis_test_execution_rf3"
	readCount   = 100
	parallelism = 20
)

// These are the statements scanned by the product's Runner and Workflow reads.
const registryStatement = `SELECT runner_id, owner_user_id, runner_state, runner_status, row_version, operation_id, session_hash, session_generation,
		session_expires_ms, last_seen_ms, created_ms, updated_ms, cleanup_pending, toUnixTimestamp(now()), profile, shares FROM "` + keyspace + `".mantis_execution_runners WHERE runner_id = ?`

const workflowColumns = `row_version,generation,revision,project_id,deleted,operation_id,updated_ns,payload`
const workflowTable = `"` + keyspace + `".mantis_execution_workflows`
const workflowHeadsStatement = `SELECT generic,` + workflowColumns + ` FROM ` + workflowTable +
	` WHERE workflow_id=? AND (generic,revision_key) IN ((true,0),(false,0))`
const workflowRegularStatement = `SELECT ` + workflowColumns + ` FROM ` + workflowTable +
	` WHERE workflow_id=? AND generic=? AND revision_key=?`

type fixtureKeys struct {
	Runner   string `json:"runner_id"`
	Workflow string `json:"workflow_id"`
}

var fixtureKeyPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`)

type workflowRow struct {
	generic, deleted               bool
	version, generation, updatedNS int64
	revision                       int
	project                        string
	operation                      gocql.UUID
	payload                        []byte
}

type probe struct {
	name string
	read func() sample
}

type sample struct {
	elapsed time.Duration
	err     error
}

type summary struct {
	Query       string  `json:"query"`
	Phase       string  `json:"phase"`
	Round       int     `json:"round,omitempty"`
	Concurrency int     `json:"concurrency"`
	Attempts    int     `json:"attempts"`
	Successes   int     `json:"successes"`
	NoRows      int     `json:"no_rows"`
	Errors      int     `json:"errors"`
	WallMS      float64 `json:"wall_ms"`
	P50MS       float64 `json:"p50_ms,omitempty"`
	P95MS       float64 `json:"p95_ms,omitempty"`
	P99MS       float64 `json:"p99_ms,omitempty"`
	MaxMS       float64 `json:"max_ms,omitempty"`
}

func main() {
	os.Exit(run())
}

func run() int {
	fixtureOwner := os.Getenv("MANTIS_SCYLLA_DIAGNOSTIC_OWNER")
	if !regexp.MustCompile(`^mantis-rf3-[0-9a-f]{8}-[0-9]+-scylla$`).MatchString(fixtureOwner) {
		return fail("fixture_owner")
	}
	owner, err := os.ReadFile(filepath.Join(fixtureRoot, "fixture-owner"))
	if err != nil || strings.TrimSpace(string(owner)) != fixtureOwner {
		return fail("fixture_owner")
	}
	var keys fixtureKeys
	if !readJSON("/probe-coordinates.json", &keys) || !fixtureKeyPattern.MatchString(keys.Runner) ||
		!fixtureKeyPattern.MatchString(keys.Workflow) {
		return fail("fixture_keys")
	}
	var credentials struct {
		App string `json:"app"`
	}
	if !readJSON(filepath.Join(fixtureRoot, "credentials.json"), &credentials) || credentials.App == "" {
		return fail("fixture_credentials")
	}
	hosts := strings.Split(os.Getenv("MANTIS_EXECUTION_SCYLLADB_HOSTS"), ",")
	if len(hosts) != 3 || hosts[0] == hosts[1] || hosts[0] == hosts[2] || hosts[1] == hosts[2] {
		return fail("fixture_contact_points")
	}
	config := scylladb.ConnectionConfig{
		Hosts: hosts, Port: 9042, DataCenter: dataCenter, Keyspace: keyspace,
		Username: "fixture_runtime", Password: credentials.App,
		ServerName: "mantis-scylla-fixture", CAFile: filepath.Join(fixtureRoot, "ca.crt"),
	}
	ctx := context.Background()
	session, err := scylladb.OpenConnection(ctx, config)
	if err != nil {
		return fail("open_tls_session")
	}
	defer session.Close()

	var durable bool
	var replication map[string]string
	err = session.Query(`SELECT durable_writes, replication FROM system_schema.keyspaces WHERE keyspace_name = ?`, keyspace).
		Consistency(gocql.One).Scan(&durable, &replication)
	strategy := replication["class"]
	if err != nil || !durable || len(replication) != 2 || replication[dataCenter] != "3" ||
		(strategy != "NetworkTopologyStrategy" && strategy != "org.apache.cassandra.locator.NetworkTopologyStrategy") {
		return fail("fixture_rf3")
	}

	probes := []probe{
		{"runner_registry_full", func() sample { return readRunner(session, keys.Runner) }},
		{"workflow_catalog_two_heads", func() sample { return readWorkflowHeads(session, keys.Workflow) }},
		{"workflow_catalog_regular_head", func() sample { return readRegularWorkflow(session, keys.Workflow) }},
	}
	output := json.NewEncoder(os.Stdout)
	for _, concurrency := range []int{1, parallelism} {
		for _, p := range probes {
			result := measure(p, "warmup", 0, concurrency, concurrency)
			if output.Encode(result) != nil {
				return fail("output")
			}
			if result.Successes != result.Attempts {
				return fail("warmup")
			}
		}
	}

	failed := false
	for round, concurrency := range []int{1, parallelism, parallelism, 1} {
		if round == 2 {
			slices.Reverse(probes)
		}
		for _, p := range probes {
			result := measure(p, "measured", round+1, concurrency, readCount)
			if output.Encode(result) != nil {
				return fail("output")
			}
			failed = failed || result.Successes != result.Attempts
		}
	}
	if failed {
		return fail("measured_reads")
	}
	return 0
}

func readJSON(path string, dest any) bool {
	data, err := os.ReadFile(path)
	return err == nil && json.Unmarshal(data, dest) == nil
}

func fail(stage string) int {
	// Never print DB errors, paths, connection settings, or row values.
	fmt.Fprintf(os.Stderr, "{\"failed_stage\":%q}\n", stage)
	return 1
}

func readRunner(session *gocql.Session, id string) sample {
	var runnerID, state, status, sessionHash string
	var owner, version, generation, expires, seen, created, updated, serverMS int64
	var operation gocql.UUID
	var cleanupPending bool
	var profile, shares []byte
	query := session.Query(registryStatement, id).Consistency(gocql.LocalSerial)
	start := time.Now()
	err := query.Scan(&runnerID, &owner, &state, &status, &version, &operation, &sessionHash,
		&generation, &expires, &seen, &created, &updated, &cleanupPending, &serverMS, &profile, &shares)
	elapsed := time.Since(start)
	if err == nil && runnerID != id {
		err = errors.New("unexpected Runner row")
	}
	return sample{elapsed, err}
}

func readWorkflowHeads(session *gocql.Session, id string) sample {
	query := session.Query(workflowHeadsStatement, id).Consistency(gocql.LocalSerial).Idempotent(true)
	start := time.Now()
	iter := query.Iter()
	regularFound := false
	for {
		var row workflowRow
		if !iter.Scan(&row.generic, &row.version, &row.generation, &row.revision, &row.project,
			&row.deleted, &row.operation, &row.updatedNS, &row.payload) {
			break
		}
		regularFound = regularFound || !row.generic
	}
	err := iter.Close()
	elapsed := time.Since(start)
	if err == nil && !regularFound {
		err = gocql.ErrNotFound
	}
	return sample{elapsed, err}
}

func readRegularWorkflow(session *gocql.Session, id string) sample {
	var row workflowRow
	query := session.Query(workflowRegularStatement, id, false, 0).Consistency(gocql.LocalSerial).Idempotent(true)
	start := time.Now()
	err := query.Scan(&row.version, &row.generation, &row.revision, &row.project,
		&row.deleted, &row.operation, &row.updatedNS, &row.payload)
	return sample{time.Since(start), err}
}

func measure(p probe, phase string, round, concurrency, attempts int) summary {
	result := summary{Query: p.name, Phase: phase, Round: round, Concurrency: concurrency, Attempts: attempts}
	latencies := make([]time.Duration, 0, attempts)
	results := make([]sample, concurrency)
	blockStart := time.Now()
	for offset := 0; offset < attempts; offset += concurrency {
		if concurrency == 1 {
			results[0] = p.read()
		} else {
			start := make(chan struct{})
			var ready, done sync.WaitGroup
			ready.Add(concurrency)
			done.Add(concurrency)
			for index := range results {
				go func() {
					defer done.Done()
					ready.Done()
					<-start
					results[index] = p.read()
				}()
			}
			ready.Wait()
			close(start)
			done.Wait()
		}
		for _, resultSample := range results {
			switch {
			case resultSample.err == nil:
				latencies = append(latencies, resultSample.elapsed)
			case errors.Is(resultSample.err, gocql.ErrNotFound):
				result.NoRows++
			default:
				result.Errors++
			}
		}
	}
	result.WallMS = milliseconds(time.Since(blockStart))
	result.Successes = len(latencies)
	if result.Successes != 0 {
		slices.Sort(latencies)
		result.P50MS = nearestRank(latencies, 50)
		result.P95MS = nearestRank(latencies, 95)
		result.P99MS = nearestRank(latencies, 99)
		result.MaxMS = nearestRank(latencies, 100)
	}
	return result
}

func nearestRank(sorted []time.Duration, percent int) float64 {
	index := (len(sorted)*percent+99)/100 - 1
	return milliseconds(sorted[index])
}

func milliseconds(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}
