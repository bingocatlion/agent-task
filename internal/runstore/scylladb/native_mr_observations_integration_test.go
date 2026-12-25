// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/deliverystore"
	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/issuestore"
	"agentflow/internal/projectstore"
	"agentflow/internal/repositorystore"

	"github.com/gocql/gocql"
)

func TestScyllaExecutionNativeMRObservationKeepsExactSettledAuthority(t *testing.T) {
	testScyllaNativeMRObservation(t, false)
}

func TestScyllaExecutionNativeMRDiscoveryRecoversAuthorizedPolls(t *testing.T) {
	testScyllaNativeMRObservation(t, true)
}

func testScyllaNativeMRObservation(t *testing.T, withDiscovery bool) {
	t.Helper()
	replication := 1
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_REPORT_RF3") == "1" {
		replication = 3
	}
	for _, lineage := range []struct {
		name    string
		imports bool
		version int
	}{{"ordinary", false, 35}, {"issue-import", true, 36}} {
		t.Run(lineage.name, func(t *testing.T) {
			f := testScyllaIssueDispatchesWithReplication(t, lineage.imports, replication)
			ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
			defer cancel()
			f.ctx = ctx
			session, peer := f.first.runs.session, f.peer.runs.session
			keyspace := strings.Trim(strings.TrimSuffix(f.first.runs.table, "."+runCommandTable), `"`)
			base, err := AuditCatalog(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			for _, apply := range []func(context.Context, *gocql.Session, string) (executionstorage.Audit, error){
				ApplyBusinessDomainCatalog, ApplyBusinessDomainAssignmentCatalog, ApplyBusinessReportProjectCatalog, ApplyBusinessReportIssueCatalog,
				ApplyInsightSourcesCatalog, ApplyInsightExecutionWriteCatalog, ApplyInsightSourceHistoryCatalog,
				ApplyInsightProjectHistoryCatalog, ApplyInsightManagementCatalog,
			} {
				next, err := apply(ctx, session, keyspace)
				assertScyllaCatalogInstalled(t, next, base.Version+1, err)
				base = next
			}
			db, plan, _, err := catalogConfiguration(ctx, session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			plan, err = extendNativeMRObservationsCatalogPlan(plan)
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
			installed, err := ApplyNativeMRObservationsCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, installed, lineage.version, err)
			if !slices.Equal(installed.History[:base.Version], base.History) || installed.History[base.Version].BatchID != prepared.batch {
				t.Fatal("native MR catalog changed its predecessor or discarded the prepared receipt")
			}
			audit, err := ApplyInsightManagementCatalog(ctx, session, keyspace)
			assertScyllaCatalogInstalled(t, audit, installed.Version, err)

			f.left.issues = openBusinessReportIssueFixture(t, ctx, session, keyspace)
			f.right.issues = openBusinessReportIssueFixture(t, ctx, peer, keyspace)
			left, right, repos, leftBlobs, rightBlobs := nativeMRFixtureRepos(t, f, keyspace)
			writer := repositorystore.Actor{UserID: f.owner}
			def := domain.Repository{ID: "mr-repository", ProjectID: f.project.ID, Provider: domain.RepositoryProviderHTTPS,
				Name: "MR repository", CloneURL: "https://github.com/native-mr/disposable.git", DefaultBranch: "main"}
			repository, err := repos.SaveRepository(ctx, def, domain.Repository{}, writer)
			if err != nil {
				t.Fatal(err)
			}
			const reviewURL = "https://github.com/native-mr/disposable/pull/12"
			input := settleNativeMRFixtureRun(t, f, repository, leftBlobs, rightBlobs, reviewURL)
			if withDiscovery {
				db, discoveryPlan, _, err := catalogConfiguration(ctx, session, keyspace)
				if err != nil {
					t.Fatal(err)
				}
				discoveryPlan, err = extendNativeMRDiscoveryCatalogPlan(discoveryPlan)
				if err != nil {
					t.Fatal(err)
				}
				discoveryStep := discoveryPlan[len(discoveryPlan)-1]
				discoveryPrepared, err := db.prepare(ctx, discoveryStep)
				if err != nil {
					t.Fatal(err)
				}
				if err := db.ensureMigrationSchema(ctx, discoveryPlan, discoveryStep); err != nil {
					t.Fatal(err)
				}
				discovery, err := ApplyNativeMRDiscoveryCatalog(ctx, session, keyspace)
				assertScyllaCatalogInstalled(t, discovery, installed.Version+1, err)
				if discovery.History[installed.Version].BatchID != discoveryPrepared.batch ||
					!slices.Equal(discovery.History[:installed.Version], installed.History) {
					t.Fatal("native MR discovery discarded its prepared migration or rewrote the earlier releases")
				}
				f.left.issues = openBusinessReportIssueFixture(t, ctx, session, keyspace)
				f.right.issues = openBusinessReportIssueFixture(t, ctx, peer, keyspace)
				left, right, repos, _, _ = nativeMRFixtureRepos(t, f, keyspace)
				if err := f.right.issues.nativeMRCandidates.require(ctx, input); err != nil {
					t.Fatalf("migration did not backfill the exact settled dispatch candidate: %v", err)
				}
				directive, draft := prepareNativeMRFixtureDispatch(t, f, repository, "subsequent-mr-issue", "future-native-mr")
				newRun, err := f.left.CreateIssueDispatchedRun(ctx, directive, draft)
				if err != nil {
					t.Fatal(err)
				}
				candidate := NativeMRRun{ProjectID: directive.ProjectID, IssueID: directive.IssueID, RunID: newRun.Run.ID, DispatchKey: directive.Key}
				if err := f.right.issues.nativeMRCandidates.require(ctx, candidate); err != nil {
					t.Fatalf("normal Issue publication omitted its discovery registration: %v", err)
				}
			}
			reportActor := projectstore.BusinessReportActor{UserID: f.owner, LoginName: "fixed-admission-owner"}
			read := func() (domain.MRDeliveryState, error) {
				return right.ReadNativeMRObservation(ctx, "unclassified", reportActor, input)
			}
			result, err := read()
			var missing nativeMRProofError
			if result != (domain.MRDeliveryState{}) || !errors.As(err, &missing) || missing.stage != "receipt_missing" {
				logNativeMRFailureStage(t, err)
				t.Fatalf("expected a proved binding with no trusted observation: %v", err)
			}
			first, err := left.PrepareNativeMRPoll(ctx, input)
			if err != nil || first.Claim().Row.MRURL != reviewURL {
				logNativeMRFailureStage(t, err)
				t.Fatalf("frozen native MR claim unavailable: %v", err)
			}
			if withDiscovery {
				cursor := NativeMRDiscoveryCursor{bucket: nativeMRCandidateBucket(input.RunID)}
				polls, err := left.NextNativeMRPolls(ctx, &cursor, time.Now().UTC())
				if err != nil || len(polls) != 1 || polls[0].Claim() != first.Claim() || polls[0].Remote() != first.Remote() {
					logNativeMRFailureStage(t, err)
					t.Fatalf("a restarted discovery cursor did not recover the original native claim: %d polls, err=%v", len(polls), err)
				}
				first = polls[0]
			}
			now := time.Now().UTC()
			opened := deliverystore.MRObservation{State: "opened", Target: "main", CheckedAt: now}
			if err := left.RecordNativeMRObservation(ctx, first, first.Remote(), first.Claim().WorkBranch, opened); err != nil {
				t.Fatal(err)
			}
			if err := right.RecordNativeMRObservation(ctx, first, first.Remote(), first.Claim().WorkBranch, opened); err != nil {
				t.Fatalf("exact provider replay changed the observation: %v", err)
			}
			current, err := right.PrepareNativeMRPoll(ctx, input)
			if err != nil {
				t.Fatal(err)
			}
			merged := deliverystore.MRObservation{State: "merged", Target: "main", CheckedAt: now.Add(time.Second), MergedAt: now}
			if err := right.RecordNativeMRObservation(ctx, current, current.Remote(), "foreign-work", merged); !errors.Is(err, errNativeMRUnavailable) {
				t.Fatalf("provider response for another source branch was accepted: %v", err)
			}
			wrong := merged
			wrong.Target = "integration"
			if err := right.RecordNativeMRObservation(ctx, current, current.Remote(), current.Claim().WorkBranch, wrong); !errors.Is(err, errNativeMRUnavailable) {
				t.Fatalf("provider response for another target was accepted: %v", err)
			}
			if err := right.RecordNativeMRObservation(ctx, current, current.Remote(), current.Claim().WorkBranch, merged); err != nil {
				t.Fatal(err)
			}
			opened.CheckedAt = now.Add(2 * time.Second)
			if err := left.RecordNativeMRObservation(ctx, first, first.Remote(), first.Claim().WorkBranch, opened); !errors.Is(err, errNativeMRChanged) {
				t.Fatalf("delayed provider response replaced a newer terminal observation: %v", err)
			}
			if withDiscovery {
				cursor := NativeMRDiscoveryCursor{bucket: nativeMRCandidateBucket(input.RunID)}
				if polls, err := right.NextNativeMRPolls(ctx, &cursor, now.Add(time.Minute)); err != nil || len(polls) != 0 {
					logNativeMRFailureStage(t, err)
					t.Fatalf("a restart repolled an unchanged terminal receipt: %d polls, err=%v", len(polls), err)
				}
			}
			state, err := read()
			if err != nil || state.State != "merged" || state.IssueID != input.IssueID || state.MRURL != reviewURL || !state.MergedAt.Equal(now) {
				t.Fatalf("wrong authoritative direct-merge observation: %v", err)
			}
			bad := reportActor
			bad.UserID = f.actor
			if state, err := right.ReadNativeMRObservation(ctx, "unclassified", bad, input); err == nil || state != (domain.MRDeliveryState{}) {
				t.Fatal("mismatched actor read the observation")
			}
			// Only the receipt contains the observed clock; replacement storage
			// alone cannot bring an altered clock into the report projection.
			update := "UPDATE " + left.table + " SET receipt_sha256=? WHERE provider_project=? AND review_iid=? IF EXISTS"
			row, err := left.readReceipt(ctx, current.binding.Origin)
			if err != nil {
				t.Fatal(err)
			}
			applyInsightRosterFixtureCAS(t, ctx, session, update, strings.Repeat("a", 64), state.MRProject, int64(state.MRIID))
			if state, err := read(); !errors.Is(err, errNativeMRUnavailable) || state != (domain.MRDeliveryState{}) {
				t.Fatalf("tampered receipt escaped verification: %v", err)
			}
			applyInsightRosterFixtureCAS(t, ctx, session, update, row.digest, row.receipt.Binding.Origin.ProviderProject, int64(row.receipt.Binding.Origin.IID))
			changedRepo := repository
			changedRepo.CloneURL = "https://github.com/native-mr/remapped.git"
			if _, err := repos.SaveRepository(ctx, changedRepo, repository, writer); err != nil {
				t.Fatal(err)
			}
			if err := right.RecordNativeMRObservation(ctx, current, current.Remote(), current.Claim().WorkBranch, merged); !errors.Is(err, errNativeMRChanged) {
				t.Fatalf("delayed response survived repository remapping: %v", err)
			}
			if state, err := read(); !errors.Is(err, errNativeMRUnavailable) || state != (domain.MRDeliveryState{}) {
				t.Fatalf("remapped repository inherited a historical observation: %v", err)
			}
		})
	}
}

func logNativeMRFailureStage(t *testing.T, err error) {
	t.Helper()
	var failure nativeMRProofError
	if errors.As(err, &failure) {
		t.Logf("ScyllaDB native MR proof failed stage=%s", failure.stage)
	}
}

func nativeMRFixtureRepos(t *testing.T, f scyllaIssueDispatchFixture, keyspace string) (*NativeMRObservationsRepo,
	*NativeMRObservationsRepo, *RepositoriesRepo, *ArtifactsRepo, *ArtifactsRepo,
) {
	t.Helper()
	open := func(dispatch *IssueDispatches, coordinator *FixedAdmissionCoordinator) (*NativeMRObservationsRepo, *RepositoriesRepo, *ArtifactsRepo) {
		t.Helper()
		session := coordinator.runs.session
		scopes, err := OpenBusinessReportScopesRepo(f.ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		repositories, err := OpenRepositoriesRepo(f.ctx, session, keyspace, dispatch.issues.projects)
		if err != nil {
			t.Fatal(err)
		}
		artifacts, err := OpenArtifactsRepo(f.ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		native, err := NewBusinessNativeIssueEvidenceRepo(scopes, dispatch.issues, coordinator.runs, dispatch.tasks, coordinator.queue)
		if err != nil {
			t.Fatal(err)
		}
		reader, err := OpenNativeMRObservationsRepo(f.ctx, session, keyspace, native, repositories, artifacts)
		if err != nil {
			t.Fatal(err)
		}
		return reader, repositories, artifacts
	}
	left, repositories, leftBlobs := open(f.left, f.first)
	right, _, rightBlobs := open(f.right, f.peer)
	return left, right, repositories, leftBlobs, rightBlobs
}

const nativeMRFixtureArtifactPath = "mr-body.md"
const nativeMRFixtureApproval = "mr-approval"

func prepareNativeMRFixtureDispatch(t *testing.T, f scyllaIssueDispatchFixture, repository domain.Repository,
	issueID, dispatch string,
) (issuestore.DispatchCommand, domain.Run) {
	t.Helper()
	f.seedIssue(t, issueID)
	input, draft := f.prepareFixtureDispatch(t, issueID, dispatch, "primary", f.actor)
	draft.Events = []domain.RunEvent{{ID: "native-mr-queued", Type: "run.queued", Timestamp: time.Now().UTC()}}
	checkout := domain.RepositoryContext{RepositoryID: repository.ID, Name: repository.Name, Provider: repository.Provider, CloneURL: repository.CloneURL,
		DefaultBranch: "main", BaseBranch: "main", WorkBranch: "mr-authority-fixture", WorkspaceDir: "review"}
	draft.Repository, draft.Repositories = checkout, []domain.RepositoryContext{checkout}
	draft.WorkflowSnapshot.Nodes = []domain.WorkflowNode{
		{ID: "mr", Type: "script", Name: "MR", ScriptLanguage: "shell", Script: "true",
			ArtifactOutputs: []domain.ArtifactContract{{Name: "mr-body", Path: nativeMRFixtureArtifactPath, Required: true}}},
		{ID: nativeMRFixtureApproval, Type: "approval", Name: "Review"},
	}
	draft.WorkflowSnapshot.Edges = []domain.WorkflowEdge{{ID: "approve-review", Source: "mr", Target: nativeMRFixtureApproval, When: "success"}}
	draft.Nodes = map[string]*domain.NodeRun{"mr": {NodeID: "mr", Status: "pending"}, nativeMRFixtureApproval: {NodeID: nativeMRFixtureApproval, Status: "pending"}}
	return input, draft
}

func settleNativeMRFixtureRun(t *testing.T, f scyllaIssueDispatchFixture, repository domain.Repository,
	leftBlobs, rightBlobs *ArtifactsRepo, reviewURL string,
) NativeMRRun {
	t.Helper()
	const issueID, dispatch = "native-mr-issue", "mr-authority-attempt"
	input, draft := prepareNativeMRFixtureDispatch(t, f, repository, issueID, dispatch)
	return settleNativeMRFixtureDraft(t, f, input, draft, leftBlobs, rightBlobs, reviewURL)
}

func settleNativeMRFixtureDraft(t *testing.T, f scyllaIssueDispatchFixture, input issuestore.DispatchCommand, draft domain.Run,
	leftBlobs, rightBlobs *ArtifactsRepo, reviewURL string,
) NativeMRRun {
	t.Helper()
	created, err := f.left.CreateIssueDispatchedRun(f.ctx, input, draft)
	if err != nil {
		t.Fatal(err)
	}
	run := created.Run
	held := workerHeldTicket(t, f.coordinatorFixture, run)
	claims, err := OpenFixedWorkerClaims(f.first)
	if err != nil {
		t.Fatal(err)
	}
	guard := testWorkerClaimGuard(t, run.ID, 1)
	grant, err := claims.Claim(f.ctx, held, "native-mr-fixture-worker", guard, 25*time.Second, time.Minute)
	if err != nil || !grant.Live {
		t.Fatalf("claim native MR fixture: %v", err)
	}
	fence := FixedWorkerLeaseFence{FirstClaim: guard, WorkerID: grant.WorkerID, Generation: grant.Generation}
	task, err := BuildFixedNativeScriptTask(run)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := f.first.runs.PrepareFixedNativeScript(f.ctx, fence, task)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.left.tasks.PutRunnerTask(intent.Task); err != nil {
		t.Fatal(err)
	}
	claimed, found, err := f.right.tasks.ClaimRunnerTask(coordinatorRunner, []string{"terminal"}, time.Now(), time.Minute, true)
	if err != nil || !found || claimed.ID != task.ID {
		t.Fatalf("claim original MR task: %v", err)
	}
	if err := f.right.tasks.StartRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, time.Now()); err != nil {
		t.Fatal(err)
	}
	blob, err := rightBlobs.SaveArtifactBlob(f.ctx, run.ID, domain.RunnerOutputBlobID(claimed.ID, nativeMRFixtureArtifactPath, claimed.Attempt), strings.NewReader(reviewURL))
	if err != nil {
		t.Fatal(err)
	}
	exit, identity := 0, strings.Repeat("b", 64)
	if err := f.right.tasks.CompleteRunnerTask(claimed.ID, claimed.RunnerID, claimed.Attempt, domain.RunnerTaskSuccess, &exit, "",
		"", nil, &domain.RunnerTaskOutputs{WorkspaceIdentity: identity, FileBlobs: map[string]domain.ArtifactBlob{nativeMRFixtureArtifactPath: blob}}, time.Now()); err != nil {
		t.Fatal(err)
	}
	waiting, err := f.first.runs.CompleteFixedNativeScript(f.ctx, fence, f.left.tasks, leftBlobs)
	if err != nil || waiting.Status != "waiting" {
		t.Fatalf("persist original MR artifact and approval: %v", err)
	}
	decision := domain.HumanDecision{NodeID: nativeMRFixtureApproval, Expected: &domain.NodeDecisionExpectation{Status: "waiting_approval", Attempt: 1}}
	if _, err := f.peer.runs.ApproveFixedNativeRun(f.ctx, run.ID, f.project.ID, decision,
		FixedNativeApprovalActor{UserID: f.owner, Login: "fixed-admission-owner"}, rightBlobs); err != nil {
		t.Fatal(err)
	}
	cleanupCheckpointFixture(t, fixedNativeScriptFixture{coordinatorFixture: f.coordinatorFixture, firstTasks: f.left.tasks,
		peerTasks: f.right.tasks, firstBlobs: leftBlobs, peerBlobs: rightBlobs, task: task, fence: fence}, run.ID, identity)
	f.reconcileFixtureIssue(t, input.IssueID)
	return NativeMRRun{ProjectID: f.project.ID, IssueID: input.IssueID, RunID: run.ID, DispatchKey: input.Key}
}
