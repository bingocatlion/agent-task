// SPDX-License-Identifier: GPL-3.0-only
package hub

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage/sqlite"
)

func TestSQLiteKnowledgeRetention_OnlyContinuesCommittedWorkAfterReplyLoss(t *testing.T) {
	for _, scenario := range []struct {
		name            string
		graph           bool
		skip            int
		commit          bool
		preparedBefore  bool
		graphGoneBefore bool
	}{
		{name: "complete file-only batch", commit: true},
		{name: "confirm graph journal before cleanup", graph: true, commit: true},
		{name: "confirm completed graph receipt", graph: true, skip: 1, commit: true},
		{name: "rolled-back preparation keeps all data", graph: true},
		{name: "rolled-back settlement retains the original journal", graph: true, skip: 1, preparedBefore: true, graphGoneBefore: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := t.Context()
			check := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			writer, peer, _, owner := openProjectEnrollmentReceiptFixture(t)
			now := time.Now().UTC().Add(-72 * time.Hour)
			writer.now, peer.now = func() time.Time { return now }, func() time.Time { return now }
			const project = "retention"
			_, err := writer.CreateProject(ctx, owner, Project{ID: project})
			check(err)
			file := MemoryFileRef{Project: project, Machine: "shared", LogicalPath: "AGENTS.md"}
			for _, content := range []string{"expired", "current"} {
				_, err := writer.PutMemoryFile(ctx, owner, MemoryFileInput{MemoryFileRef: file, Content: content})
				check(err)
			}

			var originalGraph, laterGraph string
			var putGraph func(string) string
			if scenario.graph {
				repo, err := writer.LinkRepository(ctx, owner, RepositoryInput{Project: project, Remote: "https://fixture.invalid/demo/retention.git"})
				check(err)
				var database string
				check(writer.db.QueryRowContext(ctx, "SELECT file FROM pragma_database_list WHERE name='main'").Scan(&database))
				old := now
				putGraph = func(digest string) string {
					t.Helper()
					check(writer.graphBlobs.Put(ctx, repo.ID, digest, []byte(digest)))
					path := filepath.Join(database+".graphs", repo.ID, digest+".json")
					check(os.Chtimes(path, old, old))
					return path
				}
				originalGraph = putGraph(strings.Repeat("a", 64))
			}
			now = now.Add(72 * time.Hour)
			in := KnowledgeRetentionInput{Project: project, RequestID: "original-batch", Apply: true, Limit: 2,
				FileKeepVersions: 1, FileMaxAgeHours: 24, BlobMinAgeHours: 24}
			lost := withSQLiteCommitFault(t, writer, scenario.skip, scenario.commit, func() {
				if scenario.graph && (scenario.commit || scenario.preparedBefore) {
					laterGraph = putGraph(strings.Repeat("b", 64))
				}
			})
			expectedGraphs := 0
			if scenario.graph {
				expectedGraphs = 1
			}
			expired := file
			expired.Version = 1
			result, err := lost.RetainKnowledge(ctx, owner, in)
			if scenario.commit {
				if err != nil || !result.Applied || result.FileVersions != 1 || result.GraphObjects != expectedGraphs {
					t.Errorf("matching commit must recover the original batch: result=%+v, err=%v", result, err)
				}
			} else {
				if PublicFault(err).Code != "COMMIT_UNKNOWN" {
					t.Errorf("missing commit must remain uncertain: %v", err)
				}
				pending, err := sqlite.HasPendingKnowledgeRetention(ctx, peer.db)
				if err != nil || pending != scenario.preparedBefore {
					t.Fatalf("wrong journal state after rollback: pending=%v, err=%v", pending, err)
				}
				_, err = os.Stat(originalGraph)
				if (scenario.graphGoneBefore && !errors.Is(err, os.ErrNotExist)) || (!scenario.graphGoneBefore && err != nil) {
					t.Fatalf("unexpected graph state immediately after rollback: %v", err)
				}
				_, err = peer.GetMemoryFile(ctx, owner, expired)
				if (!scenario.preparedBefore && err != nil) || (scenario.preparedBefore && PublicFault(err).Code != "NOT_FOUND") {
					t.Fatalf("file revision did not match the preparation outcome: %v", err)
				}
				countOwnerProvisioningEvents(t, peer, "knowledge_retention_applied", 0)
			}
			replay, err := peer.RetainKnowledge(ctx, owner, in)
			if err != nil || !replay.Applied || replay.FileVersions != 1 || replay.GraphObjects != expectedGraphs {
				t.Fatalf("explicit replay must settle exactly the original batch: result=%+v, err=%v", replay, err)
			}
			if scenario.commit && result.Applied && replay != result {
				t.Fatalf("first response and replay differ: first=%+v, replay=%+v", result, replay)
			}
			if scenario.graph {
				if _, err := os.Stat(originalGraph); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("original graph was not retired: %v", err)
				}
				if laterGraph != "" {
					_, err := os.Stat(laterGraph)
					check(err)
				}
				countOwnerProvisioningEvents(t, peer, "knowledge_retention_prepared", 1)
			}
			pending, err := sqlite.HasPendingKnowledgeRetention(ctx, peer.db)
			if err != nil || pending {
				t.Fatalf("settled batch must leave no pending journal: pending=%v, err=%v", pending, err)
			}
			if _, err := peer.GetMemoryFile(ctx, owner, expired); PublicFault(err).Code != "NOT_FOUND" {
				t.Fatalf("expired file revision survived settlement: %v", err)
			}
			_, err = peer.GetMemoryFile(ctx, owner, file)
			check(err)
			countOwnerProvisioningEvents(t, peer, "knowledge_retention_applied", 1)
			in.Limit = 1
			if _, err := peer.RetainKnowledge(ctx, owner, in); PublicFault(err).Code != "CONFLICT" {
				t.Fatalf("changed policy must reject the original key: %v", err)
			}
		})
	}
}
