//go:build scylladb_integration

// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
	"mantis.local/mantis/hub/storage/scylladb"
)

// Move the selected lease's existing deadline into the past in the disposable fixture.
// The running service still performs the ordinary expiry, event and reclaim operations.
func TestScyllaServiceFixtureExpiresLease(t *testing.T) {
	tenant := os.Getenv("MANTIS_SCYLLADB_FIXTURE_TENANT")
	if tenant == "" {
		t.Skip("only run inside the ScyllaDB service fixture")
	}
	project, id := os.Getenv("MANTIS_SCYLLADB_FIXTURE_PROJECT"), os.Getenv("MANTIS_SCYLLADB_FIXTURE_TASK")
	config, err := loadScyllaConfig()
	if err != nil || !config.Development || !slices.Equal(config.Hosts, []string{"127.0.0.1"}) ||
		!strings.HasPrefix(config.Keyspace, "mantis_test_service_") || !strings.HasPrefix(tenant, "fixture-") ||
		!storage.ValidRuntimeIdentifier(tenant) || !storage.ValidRuntimeIdentifier(project) || !storage.ValidRuntimeIdentifier(id) {
		t.Fatal("the lease fixture requires a managed loopback test keyspace and task")
	}
	ctx := t.Context()
	store, err := scylladb.OpenTenants(ctx, config)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	view, err := store.Read(ctx, tenant)
	if err != nil {
		t.Fatal(err)
	}
	read := func(key string, into any) {
		t.Helper()
		body, found, err := view.Get(ctx, key)
		if err != nil || !found || json.Unmarshal(body, into) != nil {
			t.Fatalf("missing or invalid test lease record %q: %v", key, err)
		}
	}
	encode := func(value any) []byte {
		t.Helper()
		body, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	taskKey := "task/" + project + "/" + id
	var row storage.RuntimeTask
	read(taskKey, &row)
	if row.ID != id || row.Project != project || row.Status != "doing" || row.LeaseUntil == nil {
		t.Fatal("the selected fixture has no active task lease")
	}
	bucketDirectory := "lease-bucket/" + project
	before := row.LeaseUntil.Unix() / 60
	expired := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Millisecond)
	after := expired.Unix() / 60
	var minutes []int64
	read(bucketDirectory, &minutes)
	if !slices.Contains(minutes, before) || slices.Contains(minutes, after) {
		t.Fatal("expected an isolated active lease bucket")
	}
	oldBucketKey := bucketDirectory + "/" + strconv.FormatInt(before, 10)
	var oldBucket map[string]struct {
		Generation int64
		Deadline   time.Time
	}
	read(oldBucketKey, &oldBucket)
	if len(oldBucket) != 1 || oldBucket[id].Generation != row.Generation || !oldBucket[id].Deadline.Equal(*row.LeaseUntil) {
		t.Fatal("expected exactly one original lease in the test bucket")
	}
	row.LeaseUntil = &expired
	candidate := oldBucket[id]
	candidate.Deadline = expired
	oldBucket[id] = candidate
	minutes = slices.DeleteFunc(minutes, func(minute int64) bool { return minute == before })
	minutes = append(minutes, after)
	slices.Sort(minutes)
	if _, err := view.Apply(ctx, []scylladb.Mutation{
		{Key: taskKey, Value: encode(row)}, {Key: bucketDirectory, Value: encode(minutes)},
		{Key: oldBucketKey, Delete: true}, {Key: bucketDirectory + "/" + strconv.FormatInt(after, 10), Value: encode(oldBucket)},
	}); err != nil {
		t.Fatal(err)
	}
}
