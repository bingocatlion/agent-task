// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/projectstore"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionBusinessReportRunCatalogProvesNativeMembership(t *testing.T) {
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	for _, lineage := range []struct {
		name    string
		imports bool
		version int
	}{{"ordinary", false, 37}, {"issue-import", true, 38}} {
		t.Run(lineage.name, func(t *testing.T) {
			f := testScyllaIssueDispatchesWithReplication(t, lineage.imports, replication)
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Second)
			defer cancel()
			f.ctx = ctx
			session, peer := f.first.runs.session, f.peer.runs.session
			keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
			for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
				ApplyBusinessDomainCatalog, ApplyBusinessDomainAssignmentCatalog, ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
				ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog, ApplyInsightProjectHistoryCatalog,
				ApplyInsightManagementCatalog, ApplyNativeMRObservationsCatalog, ApplyNativeMRDiscoveryCatalog,
			} {
				if _, err := apply(ctx, session, keyspace); err != nil {
					t.Fatal(err)
				}
			}
			base, err := AuditCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, base, lineage.version-1, err)
			if _, err := OpenBusinessReportRunCatalogRepo(ctx, peer, keyspace); !errors.Is(err, errBusinessReportRunCatalog) {
				t.Fatalf("older release advertised a Run census: %v", err)
			}
			stageClaim := qualifiedTable(keyspace, mySQLStageClaimTable)
			digest := strings.Repeat("a", 64)
			importIntent := MySQLScyllaProjectMigration{BatchID: "run-census-historical", ProjectID: f.project.ID,
				SourceIdentitySHA256: digest, SourceSHA256: digest, TargetIdentitySHA256: digest}
			stager := &mySQLScyllaTarget{candidate: MySQLScyllaCandidate{Administrator: ConnectionConfig{Keyspace: keyspace}},
				runs: f.first.runs, write: true}
			if err := stager.prepareClaim(ctx, importIntent); err != nil {
				t.Fatal(err)
			}
			if blocked, err := ApplyBusinessReportRunCatalog(ctx, session, keyspace); !errors.Is(err, errBusinessReportRunCatalog) ||
				blocked.Version != base.Version || len(blocked.Attempts) != 0 {
				t.Fatalf("Run catalog upgrade disturbed the claimed historical keyspace: %v", err)
			}
			applyInsightRosterFixtureCAS(t, ctx, session, "DELETE FROM "+stageClaim+" WHERE scope=? IF EXISTS", mySQLStageScope)

			old := f.first.runs
			create := func(runs *RunsRepo, key string) domain.Run {
				t.Helper()
				draft, command := coordinatorRun(key, f.owner)
				run, created, err := runs.CreateDispatchedRunContext(ctx, draft, command)
				if err != nil || !created {
					t.Fatalf("standalone Run was not created: %v", err)
				}
				return run
			}
			kept := create(old, "existing-standalone")
			deleted := create(old, "original-deleted-standalone")
			if cancelled, err := old.CancelQueuedRun(deleted.ID); err != nil || !cancelled {
				t.Fatalf("could not cancel the original standalone Run: %v", err)
			}
			if err := old.DeleteRun(deleted.ID); err != nil {
				t.Fatal(err)
			}
			const sealKey = "original-seal"
			if _, err := old.SealRunDispatch(f.project.ID, sealKey); !errors.Is(err, runstore.ErrRunDispatchSealed) {
				t.Fatalf("original command seal failed: %v", err)
			}
			sealID, err := RunIDForDispatch(f.project.ID, sealKey)
			if err != nil {
				t.Fatal(err)
			}
			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendBusinessReportRunCatalogPlan(plan)
			if err != nil {
				t.Fatal(err)
			}
			step := plan[len(plan)-1]
			prepared, err := db.prepare(ctx, step)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ensureMigrationSchema(ctx, plan, step); err != nil {
				t.Fatal(err)
			}
			index := newBusinessReportRunIndex(session, keyspace)
			if err := index.initializeProject(ctx, f.project.ID); err != nil {
				t.Fatal(err)
			}
			if err := index.prepareCandidate(ctx, f.project.ID, strings.TrimPrefix(kept.ID, runIDPrefix)); err != nil {
				t.Fatal(err)
			}
			installed, err := ApplyBusinessReportRunCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, lineage.version, err)
			if !slices.Equal(installed.History[:base.Version], base.History) || installed.History[base.Version].BatchID != prepared.batch {
				t.Fatal("Run census migration replaced a predecessor or its partial installation")
			}
			if audit, err := ApplyNativeMRDiscoveryCatalog(ctx, session, keyspace); err != nil || audit.Version != installed.Version {
				t.Fatalf("Run census changed the existing MR discovery capability: %v", err)
			}
			if err := stager.auditCatalog(ctx, session); err != nil {
				t.Fatalf("new catalog removed the existing staging capability: %v", err)
			}

			t.Run("count-hint", func(t *testing.T) {
				checkBusinessReportRunCountHint(t, ctx, index, newBusinessReportRunIndex(peer, keyspace))
			})
			reader, err := OpenBusinessReportRunCatalogRepo(ctx, peer, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			current, err := OpenRunsRepo(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			actor := projectstore.BusinessReportActor{UserID: f.owner, LoginName: "fixed-admission-owner"}
			read := func(project string) (BusinessReportRunCatalogSnapshot, error) {
				return reader.ReadBusinessReportRunCatalog(ctx, "unclassified", actor, project)
			}
			expectUnavailable := func(project string, reason error) {
				t.Helper()
				if result, err := read(project); !errors.Is(err, reason) || result.ProjectID != "" || result.Runs != nil {
					t.Fatalf("unproved Run census was released: %v", err)
				}
			}
			first, err := read(f.project.ID)
			if err != nil || len(first.Runs) != 3 || !matchesRunCatalogEntry(first, kept.ID, commandActive, "") ||
				!matchesRunCatalogEntry(first, deleted.ID, commandDeleted, "") || !matchesRunCatalogEntry(first, sealID, commandSealed, "") {
				t.Fatalf("census lost inherited active, deleted or sealed commands: %v", err)
			}
			fresh := create(current, "new-standalone")
			coordinator, err := OpenFixedAdmissionCoordinator(ctx, session, keyspace, current, f.first.runners)
			if err != nil {
				t.Fatal(err)
			}
			proposal, autoDispatch := projectAutoProposal("new-project-auto", f.actor, true)
			auto, created, err := coordinator.Submit(ctx, proposal, autoDispatch)
			if err != nil || !created {
				t.Fatalf("project-auto admission omitted its Run census registration: %v", err)
			}
			issues := openBusinessReportIssueFixture(t, ctx, session, keyspace)
			f.left, err = NewIssueDispatches(issues, coordinator, f.left.tasks, nil)
			if err != nil {
				t.Fatal(err)
			}
			const issueID = "run-census-linked-issue"
			f.seedIssue(t, issueID)
			issueDispatch, draft := f.prepareFixtureDispatch(t, issueID, "new-linked-issue", "primary", f.actor)
			linked, err := f.left.CreateIssueDispatchedRun(ctx, issueDispatch, draft)
			if err != nil {
				t.Fatal(err)
			}
			updated, err := read(f.project.ID)
			if err != nil || len(updated.Runs) != 6 || !matchesRunCatalogEntry(updated, fresh.ID, commandActive, "") ||
				!matchesRunCatalogEntry(updated, auto.ID, commandActive, "") || !matchesRunCatalogEntry(updated, linked.Run.ID, commandActive, issueID) {
				t.Fatalf("new standalone, project-auto or Issue-linked commands escaped the census: %v", err)
			}

			const emptyProject = "run-census-empty"
			if err := issues.projects.PutProject(domain.Project{ID: emptyProject, Name: emptyProject, OwnerID: f.owner}); err != nil {
				t.Fatal(err)
			}
			if result, err := read(emptyProject); err != nil || result.Runs == nil || len(result.Runs) != 0 {
				t.Fatalf("new project has no authenticated empty Run census: %v", err)
			}
			emptyLedger := index.bucket(emptyProject, 0)
			applyInsightRosterFixtureCAS(t, ctx, session, "DELETE FROM "+index.table+" WHERE scope=? AND entry_kind=? AND command_id=? IF EXISTS",
				emptyLedger.key, businessReportProjectLedger, businessReportProjectCountKey)
			expectUnavailable(emptyProject, errBusinessReportRunCatalog)
			if _, err := reader.ReadBusinessReportRunCatalog(ctx, "unclassified", projectstore.BusinessReportActor{UserID: f.actor,
				LoginName: "fixed-admission-actor"}, f.project.ID); !errors.Is(err, errBusinessReportDenied) {
				t.Fatalf("ordinary project membership granted report census access: %v", err)
			}

			freshAddress := strings.TrimPrefix(fresh.ID, runIDPrefix)
			ledger := index.bucket(f.project.ID, businessReportRunBucket(freshAddress))
			applyInsightRosterFixtureCAS(t, ctx, session, "DELETE FROM "+index.table+" WHERE scope=? AND entry_kind=? AND command_id=? IF EXISTS",
				ledger.key, businessReportProjectCandidate, freshAddress)
			expectUnavailable(f.project.ID, errBusinessReportRunCatalog)
			applyInsightRosterFixtureCAS(t, ctx, session, "INSERT INTO "+index.table+" (scope,entry_kind,command_id) VALUES (?,?,?) IF NOT EXISTS",
				ledger.key, businessReportProjectCandidate, freshAddress)
			const interrupted = "census-before-publication"
			orphan, err := RunIDForDispatch(f.project.ID, interrupted)
			if err != nil {
				t.Fatal(err)
			}
			if err := index.prepareCandidate(ctx, f.project.ID, strings.TrimPrefix(orphan, runIDPrefix)); err != nil {
				t.Fatal(err)
			}
			expectUnavailable(f.project.ID, errBusinessReportRunCatalog)
			create(current, interrupted)
			before, err := reader.readProject(ctx, f.project.ID)
			if err != nil {
				t.Fatal(err)
			}
			if cancelled, err := current.CancelQueuedRun(fresh.ID); err != nil || !cancelled {
				t.Fatalf("could not change the queued Run authority before revalidation: %v", err)
			}
			if err := reader.revalidateProject(ctx, f.project.ID, before); !errors.Is(err, errBusinessReportRunCatalog) {
				t.Fatalf("a changed Run authority passed the census bracket: %v", err)
			}
			before, err = reader.readProject(ctx, f.project.ID)
			if err != nil {
				t.Fatal(err)
			}
			claim, err := json.Marshal(importIntent)
			if err != nil {
				t.Fatal(err)
			}
			applyInsightRosterFixtureCAS(t, ctx, session, "INSERT INTO "+stageClaim+" (scope,intent) VALUES (?,?) IF NOT EXISTS", mySQLStageScope, claim)
			if err := reader.revalidateProject(ctx, f.project.ID, before); !errors.Is(err, errBusinessReportRunCatalog) {
				t.Fatalf("an arriving historical claim passed the census bracket: %v", err)
			}
			expectUnavailable(f.project.ID, errBusinessReportRunCatalog)
		})
	}
}

func checkBusinessReportRunCountHint(t *testing.T, ctx context.Context, writer, peer *businessReportRunIndex) {
	t.Helper()
	const project = "count-hint-fixture"
	var candidates []string
	for i := 0; len(candidates) < 5; i++ {
		id, err := RunIDForDispatch(project, fmt.Sprintf("count-hint-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		address := strings.TrimPrefix(id, runIDPrefix)
		if businessReportRunBucket(address) == 0 {
			candidates = append(candidates, address)
		}
	}
	bucket, peerBucket := writer.bucket(project, 0), peer.bucket(project, 0)
	if err := bucket.initialize(ctx); err != nil {
		t.Fatal(err)
	}
	appendCandidate := func(address string, wantRead bool) {
		t.Helper()
		var bucketRead time.Duration
		timed := WithFixedAdmissionSubmitTiming(ctx, func(stage string, duration time.Duration) {
			if stage == "command_report_bucket_read" {
				bucketRead = duration
			}
		})
		if err := writer.prepareCandidate(timed, project, address); err != nil {
			t.Fatal(err)
		}
		if (bucketRead > 0) != wantRead {
			t.Fatalf("candidate %q read time %v, expected serial read %t", address, bucketRead, wantRead)
		}
	}
	appendCandidate(candidates[0], true)
	appendCandidate(candidates[1], false)
	if err := peerBucket.prepareCandidate(ctx, candidates[2]); err != nil {
		t.Fatal(err)
	}
	appendCandidate(candidates[3], true) // Peer invalidated the lane's count.
	appendCandidate(candidates[3], true) // An existing candidate rejects the absence condition.
	if count, err := bucket.prepareCandidates(ctx, []string{candidates[4], candidates[4]}, 4); err != nil || count != 5 {
		t.Fatalf("duplicate members in the hinted batch changed the count: %d, %v", count, err)
	}
	var actual []string
	if err := peerBucket.walk(ctx, func(id string) { actual = append(actual, id) }); err != nil {
		t.Fatal(err)
	}
	slices.Sort(candidates)
	if !slices.Equal(candidates, actual) {
		t.Fatalf("peer saw different membership: got %v, want %v", actual, candidates)
	}
}

func matchesRunCatalogEntry(catalog BusinessReportRunCatalogSnapshot, id, state, issue string) bool {
	return slices.ContainsFunc(catalog.Runs, func(row BusinessReportRunRevision) bool {
		return row.RunID == id && row.State == state && row.IssueID == issue && row.Version > 0
	})
}
