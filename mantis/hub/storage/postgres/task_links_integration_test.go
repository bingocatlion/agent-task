//go:build postgres_integration

// SPDX-License-Identifier: GPL-3.0-only
package postgres

import (
	"encoding/json"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresTaskLinkCatalogPairFenceAndPlans(t *testing.T) {
	dsn := os.Getenv("MANTIS_POSTGRES_TASK_LINK_STORAGE_TEST_DSN")
	if dsn == "" {
		t.Skip("set MANTIS_POSTGRES_TASK_LINK_STORAGE_TEST_DSN for the native storage test")
	}
	endpoint, err := url.Parse(dsn)
	if err != nil || endpoint.Hostname() != "127.0.0.1" || endpoint.Path != "/mantis_test_task_link_storage" ||
		endpoint.Query().Get("sslmode") != "verify-full" {
		t.Fatal("a dedicated local PostgreSQL task link storage fixture with verify-full is required")
	}
	s, _ := openPostgresCutoverReceiptFixtureAt(t, dsn, "mantis_test_task_link_storage")
	ctx := t.Context()
	const tenant, owner = "link-test-tenant", "task-link-storage-fixture-owner-token"
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.BootstrapRuntimeOwner(ctx, tenant, owner))
	key := func(project string) storage.ProjectKey { return storage.ProjectKey{Tenant: tenant, Project: project} }
	for _, project := range []string{"alpha", "bravo", "charlie"} {
		_, err := s.CreateRuntimeProject(ctx, key(project), owner, "done")
		must(err)
	}
	actor, err := s.AuthenticateRuntime(ctx, tenant, owner)
	must(err)
	exec := func(query string, args ...any) {
		t.Helper()
		_, err := s.pool.Exec(ctx, query, args...)
		must(err)
	}
	exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
		SELECT $1,id,'shared','plan','shared','shared','fingerprint','manual',1,'todo'
		FROM mantis.projects WHERE tenant_id=$1`, tenant)

	cmd := func(source, target, request string) storage.RuntimeTaskLinkWrite {
		return storage.RuntimeTaskLinkWrite{
			TaskAccess: storage.TaskAccess{ProjectKey: key(source), TaskID: "shared", Credential: owner},
			Target:     storage.TaskLinkRef{Project: target, TaskID: "shared"},
			LinkID:     "link-" + request, RequestID: request, InputSHA256: credentialDigest(request),
		}
	}
	type outcome struct {
		link storage.TaskLinkReceipt
		err  error
	}
	start := make(chan struct{})
	results := make(chan outcome, 2)
	for _, in := range []storage.RuntimeTaskLinkWrite{cmd("alpha", "bravo", "ab"), cmd("bravo", "alpha", "ba")} {
		go func() {
			<-start
			link, err := s.CreateRuntimeTaskLink(ctx, in)
			results <- outcome{link, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	must(first.err)
	must(second.err)
	if first.link != second.link || first.link.Revision != 1 {
		t.Fatalf("a concurrent reverse creation produced distinct relation rows: %+v %+v", first, second)
	}
	other, err := s.CreateRuntimeTaskLink(ctx, cmd("alpha", "charlie", "ac"))
	must(err)
	if other.LinkID == first.link.LinkID {
		t.Fatalf("the same task IDs in a different project pair collided: %+v", other)
	}
	t.Run("cutover guard sees rows and surviving receipts", func(t *testing.T) {
		tx, err := s.pool.Begin(ctx)
		must(err)
		defer tx.Rollback(ctx)
		requireBlocked := func() {
			t.Helper()
			err := requireTaskLinkReturnSupport(ctx, tx, taskLinksSchemaVersion)
			if err == nil || !strings.Contains(err.Error(), "cross-project task links") {
				t.Fatalf("cross-engine return accepted native link data: %v", err)
			}
		}
		requireBlocked()
		_, err = tx.Exec(ctx, "DELETE FROM mantis.task_links WHERE tenant_id=$1", tenant)
		must(err)
		requireBlocked()
		_, err = tx.Exec(ctx, "DELETE FROM mantis.command_receipts WHERE tenant_id=$1 AND kind=$2", tenant, storage.CreateTaskLinkCommand)
		must(err)
		must(requireTaskLinkReturnSupport(ctx, tx, taskLinksSchemaVersion))
	})
	t.Run("list and activity seek indexes", func(t *testing.T) {
		exec(`INSERT INTO mantis.tasks(tenant_id,project_id,id,change_key,spec_key,title,fingerprint,source,position,status)
			SELECT $1,p.id,'seed-'||n,'plan','seed-'||n,'seed','fingerprint','manual',n+1,'todo'
			FROM generate_series(1,2048) n CROSS JOIN (VALUES ('alpha'),('bravo'),('charlie')) p(id)`, tenant)
		exec(`INSERT INTO mantis.task_links
			(tenant_id,id,source_project_id,source_task_id,target_project_id,target_task_id,relation,created_by,created_at)
			SELECT $1,'seed-'||n,CASE WHEN n%2=0 THEN 'alpha' ELSE 'bravo' END,
				CASE WHEN n%16=0 THEN 'shared' ELSE 'seed-'||n END,
				CASE WHEN n%2=0 THEN 'bravo' ELSE 'alpha' END,
				CASE WHEN n%16=1 THEN 'shared' ELSE 'seed-'||n END,
				'related',$2,TIMESTAMPTZ '2025-01-01 00:00:00+00'+n*INTERVAL '1 millisecond'
			FROM generate_series(1,2048) n`, tenant, actor.ID)
		// Dense lanes encounter an unrelated peer. Sparse lanes encounter the
		// exact allowed task in an unrelated anchor project.
		exec(`INSERT INTO mantis.task_links
			(tenant_id,id,source_project_id,source_task_id,target_project_id,target_task_id,relation,created_by,created_at)
			SELECT $1,id,source_project,source_task,target_project,target_task,'related',$2,
				TIMESTAMPTZ '2025-01-01 00:00:00+00'+tick*INTERVAL '1 millisecond' FROM (VALUES
				('wrong-anchor-source','charlie','shared','bravo','seed-1024',1799),
				('wrong-anchor-target','bravo','seed-1009','charlie','shared',1798),
				('wrong-peer-source','alpha','shared','charlie','seed-1700',1799),
				('wrong-peer-target','charlie','seed-1701','alpha','shared',1798)
			) AS intakes(id,source_project,source_task,target_project,target_task,tick)`, tenant, actor.ID)
		exec("ANALYZE mantis.task_links")
		sparse := []string{"seed-1009", "seed-1024"}
		for _, test := range []struct {
			name, anchorTask, denseIndex string
			peerTasks, want              []string
		}{
			{"dense activity", "", "_activity", nil, []string{"seed-1799", "seed-1798", "seed-1797", "seed-1796", "seed-1795", "seed-1794", "seed-1793"}},
			{"dense task", "shared", "_task", nil, []string{"seed-1793", "seed-1792", "seed-1777", "seed-1776", "seed-1761", "seed-1760", "seed-1745"}},
			{"sparse activity", "", "", sparse, []string{"seed-1024", "seed-1009"}},
			{"sparse task", "shared", "", sparse, []string{"seed-1024", "seed-1009"}},
		} {
			t.Run(test.name, func(t *testing.T) {
				const lookahead = 7
				cursor := time.Date(2025, 1, 1, 0, 0, 1, 800000000, time.UTC)
				query := storage.TaskLinkQuery{Anchor: storage.TaskLinkRef{Project: "alpha", TaskID: test.anchorTask},
					BeforeID: "seed-1800", BeforeAt: cursor.UnixMilli(), Limit: lookahead}
				sql := runtimeTaskLinkListQuery(query, false, test.peerTasks != nil)
				args := pgx.NamedArgs{
					"tenant": tenant, "project": query.Anchor.Project, "task": test.anchorTask, "before_id": query.BeforeID,
					"before": cursor, "limit": lookahead, "peer_project": "bravo", "peer_tasks": test.peerTasks,
				}
				var raw []byte
				if err := s.pool.QueryRow(ctx, "EXPLAIN (ANALYZE, FORMAT JSON, TIMING OFF) "+sql, args).Scan(&raw); err != nil {
					t.Fatal(err)
				}
				var plans []struct{ Plan taskLinkExplainNode }
				if err := json.Unmarshal(raw, &plans); err != nil {
					t.Fatal(err)
				}
				if len(plans) != 1 || plans[0].Plan.Rows != len(test.want) {
					t.Fatalf("unexpected plan cardinality: %s", raw)
				}
				requireTaskLinkPlanWork(t, raw, plans[0].Plan, test.denseIndex, lookahead)

				rows, err := s.pool.Query(ctx, sql, args)
				if err != nil {
					t.Fatal(err)
				}
				ids, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (string, error) {
					var id string
					err := row.Scan(&id, nil, nil, nil, nil, nil, nil, nil, nil)
					return id, err
				})
				if err != nil {
					t.Fatal(err)
				}
				if !slices.Equal(ids, test.want) {
					t.Fatalf("visibility or lookahead changed: got %v, want %v", ids, test.want)
				}
			})
		}
	})
	t.Run("new relation is fenced by the current cutover machinery", func(t *testing.T) {
		tx, err := s.pool.Begin(ctx)
		must(err)
		defer tx.Rollback(ctx)
		must(installCutoverTargetFences(ctx, tx))
		must(checkTaskLinkCatalog(ctx, tx))
		_, err = tx.Exec(ctx, "DELETE FROM mantis.task_links WHERE tenant_id=$1", tenant)
		if err == nil || !strings.Contains(err.Error(), stagedTargetFrozenMessage) {
			t.Fatalf("task_links remained writable after the native cutover fence was installed: %v", err)
		}
	})
}

type taskLinkExplainNode struct {
	Type      string `json:"Node Type"`
	Index     string `json:"Index Name"`
	Condition string `json:"Index Cond"`
	Filter    string `json:"Filter"`
	Rows      int    `json:"Actual Rows"`
	Loops     int    `json:"Actual Loops"`
	Filtered  int    `json:"Rows Removed by Filter"`
	Rechecked int    `json:"Rows Removed by Index Recheck"`
	Plans     []taskLinkExplainNode
}

func (node taskLinkExplainNode) below(kind string) []taskLinkExplainNode {
	var matches []taskLinkExplainNode
	if node.Type == kind {
		matches = append(matches, node)
	}
	for _, child := range node.Plans {
		matches = append(matches, child.below(kind)...)
	}
	return matches
}

func requireTaskLinkPlanWork(t *testing.T, raw []byte, root taskLinkExplainNode, denseIndex string, lookahead int) {
	t.Helper()
	lanes := root.below("Limit")
	if len(lanes) != 3 || len(root.below("Seq Scan")) != 0 {
		t.Fatalf("expected two bounded lanes below the page limit: %s", raw)
	}
	var forward, reverse bool
	var qualifying int
	suffix := denseIndex
	if suffix == "" {
		suffix = "_task"
	}
	for _, lane := range lanes[1:] {
		scans := lane.below("Index Scan")
		if len(scans) != 1 || scans[0].Loops != 1 {
			t.Fatalf("lane did not make one indexed seek: %s", raw)
		}
		scan := scans[0]
		if !strings.Contains(scan.Condition, "tenant_id") || !strings.Contains(scan.Condition, "project_id") ||
			!strings.Contains(scan.Condition, "ROW(") ||
			scan.Index != "task_links_source"+suffix && scan.Index != "task_links_target"+suffix {
			t.Fatalf("lane did not apply tenant, project and cursor as index bounds: %s", raw)
		}
		// PostgreSQL can seek on either endpoint and filter the other one.
		// Verify both logical directions and the work each direction did.
		predicates := scan.Condition + " " + scan.Filter
		forward = forward || (strings.Contains(predicates, "source_project_id = 'alpha'") &&
			strings.Contains(predicates, "target_project_id = 'bravo'"))
		reverse = reverse || (strings.Contains(predicates, "source_project_id = 'bravo'") &&
			strings.Contains(predicates, "target_project_id = 'alpha'"))
		qualifying += scan.Rows
		t.Logf("%s returned %d rows, filtered %d, index rechecks %d, inner sorts %d",
			scan.Index, scan.Rows, scan.Filtered, scan.Rechecked, len(lane.below("Sort")))
		if denseIndex != "" {
			if scan.Rows == 0 || scan.Rows > lookahead || scan.Filtered != 1 || scan.Rechecked != 0 ||
				len(lane.below("Sort")) != 0 || len(lane.below("Incremental Sort")) != 0 {
				t.Fatalf("dense lane did not perform an ordered, bounded seek: %s", raw)
			}
		} else {
			if scan.Rows != 1 || scan.Filtered != 1 || scan.Rechecked != 0 ||
				!strings.Contains(scan.Condition, "= ANY") {
				t.Fatalf("sparse lane did more work than the two exact task candidates: %s", raw)
			}
		}
		for _, sort := range lane.below("Sort") {
			if sort.Rows > scan.Rows {
				t.Fatalf("inner sort exceeded qualifying candidates: %s", raw)
			}
		}
	}
	if !forward || !reverse {
		t.Fatalf("expected both directed project predicates: %s", raw)
	}
	// The ordered merge needs at most one qualifying row beyond the
	// lookahead limit across both dense scans.
	if denseIndex != "" && (qualifying < lookahead || qualifying > lookahead+1) {
		t.Fatalf("dense seeks read %d qualifying rows for a limit of %d: %s", qualifying, lookahead, raw)
	}
}
