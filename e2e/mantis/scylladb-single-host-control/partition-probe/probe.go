// SPDX-License-Identifier: GPL-3.0-only

// This probe compares authenticated CQL operations in an isolated fixture.
// Its elapsed times do not include the Mantis HTTP or Runner paths.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

const (
	keyspace  = "mantis_test_execution_rf3"
	table     = "mantis_partition_probe"
	insert    = "INSERT INTO " + table + " (scenario, bucket, item, value) VALUES (?, ?, ?, ?)"
	selectRow = "SELECT value FROM " + table + " WHERE scenario = ? AND bucket = ? AND item = ?"
	warmups   = 20
	samples   = 100
)

type result struct {
	Operation        string  `json:"operation"`
	BucketLimit      int     `json:"bucket_limit"`
	ActivePartitions int     `json:"active_partitions"`
	Concurrency      int     `json:"concurrency"`
	Verified         int     `json:"verified"`
	P50Millis        float64 `json:"p50_ms"`
	P95Millis        float64 `json:"p95_ms"`
	P99Millis        float64 `json:"p99_ms"`
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 9*time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, args []string) error {
	var ownerPattern = regexp.MustCompile(`^mantis-rf3-[a-f0-9]{8}-[0-9]+-scylla$`)
	if len(args) != 4 || !ownerPattern.MatchString(args[0]) ||
		args[1] == args[2] || args[1] == args[3] || args[2] == args[3] {
		return errors.New("probe requires the isolated cluster and three distinct members")
	}
	secret, err := os.ReadFile("/mantis-seeds/users.json")
	if err != nil {
		return err
	}
	var users struct {
		Migration string `json:"migration"`
		App       string `json:"app"`
	}
	if err := json.Unmarshal(secret, &users); err != nil || users.Migration == "" || users.App == "" {
		return errors.New("fixture credential material is invalid")
	}
	config := scylladb.ConnectionConfig{
		Hosts: args[1:], Port: 9042, DataCenter: "mantis_dc", Keyspace: keyspace,
		Username: "fixture_migrate", Password: users.Migration,
		ServerName: "mantis-scylla-fixture", CAFile: "/mantis-seeds/ca.crt",
	}
	setup, err := scylladb.OpenConnection(ctx, config)
	if err != nil {
		return err
	}
	defer setup.Close()
	var cluster string
	if err := setup.QueryWithContext(ctx, "SELECT cluster_name FROM system.local WHERE key='local'").Scan(&cluster); err != nil || cluster != args[0] {
		return errors.New("fixture cluster identity could not be confirmed")
	}
	if err := setup.QueryWithContext(ctx, "CREATE TABLE "+table+
		" (scenario text, bucket int, item int, value text, PRIMARY KEY ((scenario, bucket), item))").Exec(); err != nil {
		return fmt.Errorf("create probe table: %w", err)
	}
	config.Username, config.Password = "fixture_runtime", users.App
	session, err := scylladb.OpenConnection(ctx, config)
	if err != nil {
		return err
	}
	defer session.Close()

	var results []result
	for _, concurrency := range []int{1, 20} {
		for _, buckets := range []int{1, 8, 64, 256} {
			// Keep prepared-statement shape and payload identical in every case.
			for _, operation := range []string{"quorum_read", "serial_read", "conditional_insert"} {
				row, err := measure(ctx, session, operation, buckets, concurrency)
				if err != nil {
					return fmt.Errorf("%s with bucket limit %d and concurrency %d: %w", operation, buckets, concurrency, err)
				}
				results = append(results, row)
			}
		}
	}
	return json.NewEncoder(os.Stdout).Encode(results)
}

func measure(ctx context.Context, session *gocql.Session, operation string, buckets, concurrency int) (result, error) {
	scenario := fmt.Sprintf("%s-%d-%d", operation, buckets, concurrency)
	values := make([]string, warmups+samples)
	padding := strings.Repeat("x", 1024)
	for key := range values {
		values[key] = fmt.Sprintf("%04d%s", key, padding)
	}
	readAt := func(consistency gocql.Consistency, key int) error {
		var got string
		query := session.QueryWithContext(ctx, selectRow, scenario, key%buckets, key)
		if err := query.Consistency(consistency).Scan(&got); err != nil {
			return err
		}
		if got != values[key] {
			return errors.New("read-back value differs")
		}
		return nil
	}
	do := func(key int) error {
		switch operation {
		case "quorum_read":
			return readAt(gocql.LocalQuorum, key)
		case "serial_read":
			return readAt(gocql.LocalSerial, key)
		case "conditional_insert":
			applied, err := session.QueryWithContext(ctx, insert+" IF NOT EXISTS", scenario, key%buckets, key, values[key]).
				Consistency(gocql.LocalQuorum).SerialConsistency(gocql.LocalSerial).DefaultTimestamp(false).
				Idempotent(false).MapScanCAS(make(map[string]any))
			if err != nil {
				return err
			}
			if !applied {
				return errors.New("conditional insert did not apply")
			}
			return nil
		default:
			return errors.New("unknown operation")
		}
	}
	if operation != "conditional_insert" {
		for key := range values {
			if err := session.QueryWithContext(ctx, insert, scenario, key%buckets, key, values[key]).
				Consistency(gocql.LocalQuorum).Exec(); err != nil {
				return result{}, err
			}
		}
	}
	if _, err := runBatch(0, warmups, concurrency, do); err != nil {
		return result{}, err
	}
	timings, err := runBatch(warmups, samples, concurrency, do)
	if err != nil {
		return result{}, err
	}
	if operation == "conditional_insert" {
		for key := range values {
			if err := readAt(gocql.LocalQuorum, key); err != nil {
				return result{}, err
			}
		}
	}
	partitions := make(map[int]struct{}, buckets)
	for key := warmups; key < warmups+samples; key++ {
		partitions[key%buckets] = struct{}{}
	}
	sort.Slice(timings, func(i, j int) bool { return timings[i] < timings[j] })
	milliseconds := func(p int) float64 { return float64(timings[p-1]) / float64(time.Millisecond) }
	return result{
		Operation: operation, BucketLimit: buckets, ActivePartitions: len(partitions),
		Concurrency: concurrency, Verified: len(timings),
		P50Millis: milliseconds(50), P95Millis: milliseconds(95), P99Millis: milliseconds(99),
	}, nil
}

func runBatch(first, count, concurrency int, do func(int) error) ([]time.Duration, error) {
	start := make(chan struct{})
	var workers sync.WaitGroup
	timings, failures := make([]time.Duration, count), make([]error, count)
	for worker := range concurrency {
		workers.Go(func() {
			<-start
			for index := worker; index < count; index += concurrency {
				begin := time.Now()
				failures[index] = do(first + index)
				timings[index] = time.Since(begin)
			}
		})
	}
	close(start)
	workers.Wait()
	for _, err := range failures {
		if err != nil {
			return nil, err
		}
	}
	return timings, nil
}
