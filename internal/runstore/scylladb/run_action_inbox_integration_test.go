// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/gocql/gocql"
)

func TestScyllaActionInboxBoundedSeekAcrossShardsAndMonths(t *testing.T) {
	ctx, writer, reader := testScyllaRunIndex(t)
	const project = "inbox-index-project"
	stamp := time.Date(2026, 11, 10, 0, 0, 0, 0, time.UTC)
	current := seedDatedIndexFixture(t, ctx, writer, project, "current-index", stamp)
	addr, _ := commandAddress(current.ID)
	shard, _ := runIndexShard(addr, runIndexProjectShards)
	// Stale newer keys must use the first scan budget without giving the
	// caller a false terminal page or repeating those keys on resume.
	for offset := int64(1); offset <= runActionInboxScanSize+2; offset++ {
		err := writer.query(ctx, "INSERT INTO "+writer.index+" (scope,shard,month,created_at_ns,command_id) VALUES (?,?,?,?,?)",
			runIndexProjectPrefix+project, shard, runIndexMonth(stamp.UnixNano()), stamp.UnixNano()+offset, addr).
			Consistency(gocql.LocalQuorum).Exec()
		if err != nil {
			t.Fatal(err)
		}
	}
	markFailed := func(key, scope string, at time.Time) string {
		t.Helper()
		run := seedDatedIndexFixture(t, ctx, writer, scope, key, at)
		node := run.Nodes["gate"]
		node.Status, node.Attempt, node.ReworkCount = "failed", 2, 1
		node.Error, node.FinishedAt = "private failure input", at
		run.Status = "failed"
		if err := writer.PutRunAtRevision(run, run.Revision); err != nil {
			t.Fatal(err)
		}
		return run.ID
	}
	var sameTime []string
	shards := make(map[int]bool)
	for n := 0; len(shards) < 2 || len(sameTime) < 3; n++ {
		if n == 16 {
			t.Fatal("failed to seed tied keys in multiple partitions")
		}
		id := markFailed(fmt.Sprintf("current-failure-%d", n), project, stamp.Add(-time.Hour))
		address, _ := commandAddress(id)
		shard, _ := runIndexShard(address, runIndexProjectShards)
		shards[shard] = true
		sameTime = append(sameTime, id)
	}
	slices.Sort(sameTime)
	old := markFailed("older-failure", project, stamp.AddDate(0, -2, 0))
	markFailed("foreign-failure", "another-inbox-project", stamp.Add(time.Hour))
	want := append(sameTime, old)

	cursor := RunActionInboxSeek{}
	var ids []string
	for request := 0; ; request++ {
		if request == 16 {
			t.Fatal("seek failed to finish")
		}
		page, err := reader.ReadRunActionInboxPage(ctx, project, RunActionInboxFailure, cursor, 1, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		if request == 0 && (len(page.Items) != 0 || page.Next == nil || !page.Next.AtKey) {
			t.Fatalf("candidate scan was unbounded or lost its continuation: %+v", page)
		}
		for _, item := range page.Items {
			if item.ProjectID != project || item.NodeID != "gate" || item.Expected == nil ||
				item.Expected.Attempt != 2 || item.Expected.ReworkCount != 1 || item.RunRevision != 2 ||
				!slices.Equal(item.AllowedActions, []string{"open"}) || item.Summary == "private failure input" {
				t.Fatalf("failed attempt or permissions lost: %+v", item)
			}
			ids = append(ids, item.RunID)
		}
		if page.Next == nil {
			break
		}
		if *page.Next == cursor {
			t.Fatal("continuation did not advance")
		}
		cursor = *page.Next
	}
	if !slices.Equal(ids, want) {
		t.Fatalf("paginated failed Runs = %v, want %v", ids, want)
	}
}
