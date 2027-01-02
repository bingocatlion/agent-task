// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"
	"agentflow/internal/workflowstore"

	"github.com/gocql/gocql"
)

type fixedDispatchSettlementObserverKey struct{}

type fixedDispatchSettlementObserver struct{}

func (fixedDispatchSettlementObserver) ObserveBatch(ctx context.Context, batch gocql.ObservedBatch) {
	pause, ok := ctx.Value(fixedDispatchSettlementObserverKey{}).(func())
	if !ok {
		return
	}
	for _, statement := range batch.Statements {
		if strings.Contains(statement, " SET settled=true WHERE workflow_id=") {
			pause()
			return
		}
	}
}

type fixedDispatchIndexObserverKey struct{}
type fixedDispatchIndexRowObserverKey struct{}
type fixedDispatchAbsenceObserverKey struct{}
type fixedDispatchReplayObserverKey struct{}
type fixedDispatchWorkflowShardObserverKey struct{}

type fixedDispatchIndexObserver struct {
	*fixedAttachQueryObserver
	indexRows      string
	indexBuckets   string
	workflowShards string
}

func (o fixedDispatchIndexObserver) ObserveQuery(ctx context.Context, query gocql.ObservedQuery) {
	o.fixedAttachQueryObserver.ObserveQuery(ctx, query)
	if observe, ok := ctx.Value(fixedDispatchIndexRowObserverKey{}).(func(error)); ok &&
		strings.HasPrefix(query.Statement, "INSERT INTO "+o.indexRows+" ") {
		observe(query.Err)
	}
	if observed, ok := ctx.Value(fixedDispatchReplayObserverKey{}).(func(gocql.ObservedQuery)); ok &&
		strings.Contains(query.Statement, "run_payload") &&
		strings.HasSuffix(query.Statement, " FROM "+o.table+" WHERE command_id = ?") {
		observed(query)
	}
	if observed, ok := ctx.Value(fixedDispatchAbsenceObserverKey{}).(func()); ok &&
		query.Statement == "SELECT command_id FROM "+o.table+" WHERE command_id = ?" {
		observed()
	}
	if observed, ok := ctx.Value(fixedDispatchWorkflowShardObserverKey{}).(func()); ok &&
		strings.HasPrefix(query.Statement, "SELECT epoch,closed,operation_id FROM "+o.workflowShards+" ") {
		observed()
	}
	if pause, ok := ctx.Value(fixedDispatchIndexObserverKey{}).(func()); ok &&
		strings.HasPrefix(query.Statement, "INSERT INTO "+o.indexBuckets+" ") {
		pause()
	}
}

func waitForFixedTargetCohort[K comparable, V any](t *testing.T, ctx context.Context, cohort *closedReadCohort[K, V], key K, want int) *closedReadBatch[V] {
	t.Helper()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		cohort.mu.Lock()
		batch := cohort.pending[key]
		ready := batch != nil && batch.waiting == want
		cohort.mu.Unlock()
		if ready {
			return batch
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("target read cohort did not collect %d submitters: %v", want, ctx.Err())
		}
	}
}

func targetFenceCoordinatorFixture(t *testing.T) coordinatorFixture {
	t.Helper()
	if os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_TARGET_FENCE_RF3") == "1" {
		return testFixedAdmissionCoordinatorWithReplication(t, 3)
	}
	return testFixedAdmissionCoordinator(t)
}

func TestScyllaExecutionFixedAdmissionSharesFreshDispatchProjectRead(t *testing.T) {
	f := targetFenceCoordinatorFixture(t)
	projects := f.first.runners.projects
	// Leave time for both paths to reach the read before the test releases it.
	// ReadDispatchProject keeps its regular 12-second request deadline.
	projects.dispatchReads.window = 8 * time.Second
	ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), 20*time.Second)
	defer cancel()
	type snapshotResult struct {
		snapshot *DispatchProjectSnapshot
		err      error
	}
	readSnapshot := func() <-chan snapshotResult {
		result := make(chan snapshotResult, 1)
		go func() {
			snapshot, err := projects.ReadDispatchProject(ctx, coordinatorProject)
			result <- snapshotResult{snapshot, err}
		}()
		return result
	}
	authorize := readSnapshot()
	first := waitForFixedTargetCohort(t, ctx, &projects.dispatchReads, coordinatorProject, 1)
	first.ready <- struct{}{}
	original := waitForClosedReadSignal(t, authorize)
	if original.err != nil || original.snapshot == nil || !original.snapshot.Membership().HasWritableMember(f.actor) {
		t.Fatalf("initial snapshot did not authorize the fixture actor: %v", original.err)
	}
	proposed, dispatch := coordinatorRun("target-shared-project-revision", f.actor)
	submitted := make(chan error, 1)
	go func() {
		_, _, err := f.first.SubmitWithProjectSnapshot(ctx, proposed, dispatch, original.snapshot)
		submitted <- err
	}()
	recheck := waitForFixedTargetCohort(t, ctx, &projects.dispatchReads, coordinatorProject, 1)
	if first == recheck {
		t.Fatal("admission reused its original project snapshot read")
	}
	later := readSnapshot()
	if batch := waitForFixedTargetCohort(t, ctx, &projects.dispatchReads, coordinatorProject, 2); batch != recheck {
		t.Fatal("admission did not share its pending project read with another writer snapshot")
	}
	peer := f.peer.runners.projects
	revoked, found, err := peer.ReadProject(ctx, coordinatorProject)
	if err != nil || !found {
		t.Fatalf("could not read project roster before revocation: found=%t err=%v", found, err)
	}
	revoked.Members = []domain.ProjectMember{}
	if err := peer.PutProject(revoked); err != nil {
		t.Fatal(err)
	}
	recheck.ready <- struct{}{}
	current := waitForClosedReadSignal(t, later)
	if current.err != nil || current.snapshot == nil || current.snapshot.Membership().HasWritableMember(f.actor) {
		t.Fatalf("later snapshot retained a revoked membership: %v", current.err)
	}
	if err := waitForClosedReadSignal(t, submitted); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("admission accepted a revoked membership: %v", err)
	}
	if _, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("revoked dispatch left a replayable run: %v", err)
	}
}

func TestScyllaExecutionFixedAdmissionSubmitClosingFence(t *testing.T) {
	f := targetFenceCoordinatorFixture(t)
	cohort := &f.first.submitTargetReads
	cohort.window = time.Hour // The test releases each physical read in order.
	ctx, cancel := context.WithCancel(context.WithoutCancel(f.ctx))
	defer cancel()
	leaderCtx, cancelLeader := context.WithCancel(ctx)
	defer cancelLeader()

	type submitResult struct {
		dispatch runstore.Dispatch
		created  bool
		err      error
	}
	submit := func(request context.Context, key string) <-chan submitResult {
		run, dispatch := coordinatorRun(key, f.actor)
		result := make(chan submitResult, 1)
		go func() {
			_, created, err := f.first.Submit(request, run, dispatch)
			result <- submitResult{dispatch: dispatch, created: created, err: err}
		}()
		return result
	}
	leaderStages, followerStages := map[string]time.Duration{}, map[string]time.Duration{}
	leaderCtx = WithFixedAdmissionSubmitTiming(leaderCtx, func(stage string, elapsed time.Duration) {
		leaderStages[stage] = elapsed
	})
	followerCtx := WithFixedAdmissionSubmitTiming(ctx, func(stage string, elapsed time.Duration) {
		followerStages[stage] = elapsed
	})
	leader := submit(WithFixedAdmissionSubmitDetails(leaderCtx), "target-fence-cancelled")
	follower := submit(WithFixedAdmissionSubmitDetails(followerCtx), "target-fence-stale-opening")
	opening := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 2)
	opening.ready <- struct{}{}
	waitForClosedReadSignal(t, opening.done)
	first := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 2)
	if first == opening {
		t.Fatal("the closing fence reused the opening read")
	}
	cancelLeader()
	cancelled := waitForClosedReadSignal(t, leader)
	if !errors.Is(cancelled.err, context.Canceled) || cancelled.created {
		t.Fatalf("a cancelled fence participant submitted a run: %+v", cancelled)
	}
	if remaining := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1); remaining != first || remaining.ctx.Err() != nil {
		t.Fatal("cancelling one submitter stopped the remaining closing fence")
	}

	// Both callers passed their own opening checks before the original grant
	// changed. The closing read must see the new Runner version and force a
	// retry of the independent project and owner checks.
	if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, nil); err != nil {
		t.Fatal(err)
	}
	first.ready <- struct{}{}
	denied := waitForClosedReadSignal(t, follower)
	if !errors.Is(denied.err, runstore.ErrRunTargetDenied) || denied.created {
		t.Fatalf("the submitter used an obsolete Runner project grant: %+v", denied)
	}
	for _, phase := range []string{"target_closing_wait", "target_closing_cql", "target_closing_overhead"} {
		if _, emitted := leaderStages[phase]; emitted || followerStages[phase] <= 0 {
			t.Fatalf("shared closing timing %s attributed to wrong caller: cancelled=%v follower=%v", phase, leaderStages, followerStages)
		}
	}
	for _, result := range []submitResult{cancelled, denied} {
		if _, err := f.peer.ReplayFixedDispatch(f.ctx, result.dispatch); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
			t.Fatalf("an unapproved submit published a run: %v", err)
		}
	}

	if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, []string{coordinatorProject}); err != nil {
		t.Fatal(err)
	}
	later := submit(ctx, "target-fence-restored-grant")
	laterOpening := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
	laterOpening.ready <- struct{}{}
	waitForClosedReadSignal(t, laterOpening.done)
	second := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
	if second == first || second == laterOpening {
		t.Fatal("the later submitter did not close on a fresh read")
	}
	second.ready <- struct{}{}
	if result := waitForClosedReadSignal(t, later); result.err != nil || !result.created {
		t.Fatalf("the restored Runner grant did not authorize a fresh submit: %+v", result)
	}
}

func TestScyllaExecutionFixedAdmissionSubmitOpeningCohort(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	project, found, err := f.peer.runners.projects.ReadProject(f.ctx, coordinatorProject)
	if err != nil || !found {
		t.Fatalf("could not read the fixture project: found=%t err=%v", found, err)
	}
	project.Members = []domain.ProjectMember{{UserID: f.actor, Role: domain.ProjectRoleViewer}}
	if err := f.peer.runners.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	cohort := &f.first.submitTargetReads
	cohort.window = time.Hour
	ctx, cancel := context.WithCancel(context.WithoutCancel(f.ctx))
	defer cancel()
	ownerStages := make(map[string]int)
	ownerDurations := make(map[string]time.Duration)
	ownerCtx := WithFixedAdmissionSubmitTiming(ctx, func(stage string, elapsed time.Duration) {
		if elapsed > 0 {
			ownerStages[stage]++
			ownerDurations[stage] += elapsed
		}
	})
	submit := func(ctx context.Context, key string, actor int64) <-chan error {
		proposed, dispatch := coordinatorRun(key, actor)
		done := make(chan error, 1)
		go func() {
			_, _, err := f.first.Submit(ctx, proposed, dispatch)
			done <- err
		}()
		return done
	}
	owner := submit(WithFixedAdmissionSubmitDetails(ownerCtx), "target-opening-owner", f.owner)
	viewer := submit(ctx, "target-opening-viewer", f.actor)
	first := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 2)
	first.ready <- struct{}{}
	if err := waitForClosedReadSignal(t, viewer); !errors.Is(err, runstore.ErrRunDispatchForbidden) {
		t.Fatalf("viewer inherited the owner's authorization: %v", err)
	}
	firstClose := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
	later := submit(ctx, "target-opening-after-grant-change", f.owner)
	if mixed := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 2); mixed != firstClose || mixed == first {
		t.Fatal("one closing caller and a different opening caller must share the fresh read")
	}
	if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, nil); err != nil {
		t.Fatal(err)
	}
	firstClose.ready <- struct{}{}
	// The changed close is a new opening witness, and the next project
	// check must reject the revoked share without awaiting another Runner read.
	if err := waitForClosedReadSignal(t, owner); !errors.Is(err, runstore.ErrRunTargetDenied) {
		t.Fatalf("owner retained the revoked Runner grant across a retry: %v", err)
	}
	if err := waitForClosedReadSignal(t, later); !errors.Is(err, runstore.ErrRunTargetDenied) {
		t.Fatalf("a new submitter used a stale grant from the earlier opening: %v", err)
	}
	wantStages := []string{"target", "target_opening", "target_project_accounts", "target_closing", "target_retry",
		"target_opening_wait", "target_opening_cql", "target_opening_overhead",
		"target_closing_wait", "target_closing_cql", "target_closing_overhead"}
	if len(ownerStages) != len(wantStages) {
		t.Fatalf("target retry emitted unexpected stages: %v", ownerStages)
	}
	for _, stage := range wantStages {
		if ownerStages[stage] != 1 {
			t.Fatalf("target retry did not aggregate %s exactly once: %v", stage, ownerStages)
		}
	}
	for _, phase := range []string{"target_opening", "target_closing"} {
		if details := ownerDurations[phase+"_wait"] + ownerDurations[phase+"_cql"] + ownerDurations[phase+"_overhead"]; details > ownerDurations[phase] {
			t.Fatalf("%s decomposition %v exceeded the phase total %v", phase, details, ownerDurations[phase])
		}
	}
	if retry, total := ownerDurations["target_retry"], ownerDurations["target"]; retry <= 0 || retry >= total {
		t.Fatalf("discarded bracket time %v was not a subset of total target time %v", retry, total)
	}
}

func TestScyllaExecutionFixedAdmissionSubmitClosesAgainAfterRunnerChange(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	cohort := &f.first.submitTargetReads
	cohort.window = time.Hour
	ctx, cancel := context.WithCancel(context.WithoutCancel(f.ctx))
	defer cancel()
	proposed, dispatch := coordinatorRun("target-new-opening-rechecked", f.owner)
	done := make(chan error, 1)
	go func() {
		_, _, err := f.first.Submit(ctx, proposed, dispatch)
		done <- err
	}()
	initial := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
	initial.ready <- struct{}{}
	waitForClosedReadSignal(t, initial.done)
	firstClose := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
	if err := f.peer.runners.SetOwnedRunnerRunLimit(f.ctx, coordinatorRunner, f.owner, 2); err != nil {
		t.Fatal(err)
	}
	membership := &f.first.runners.projects.membershipReads
	membership.window = time.Hour
	firstClose.ready <- struct{}{}
	waitForClosedReadSignal(t, firstClose.done)
	// The changed close opens the next bracket, so its membership read must
	// arrive before we release any further Runner read.
	nextMembership := waitForFixedTargetCohort(t, f.ctx, membership, coordinatorProject, 1)
	nextMembership.ready <- struct{}{}
	nextClose := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
	if nextClose == firstClose {
		t.Fatal("the new bracket did not begin a fresh closing read")
	}
	if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, nil); err != nil {
		t.Fatal(err)
	}
	nextClose.ready <- struct{}{}
	lastMembership := waitForFixedTargetCohort(t, f.ctx, membership, coordinatorProject, 1)
	if lastMembership == nextMembership {
		t.Fatal("the new Runner revision reused a completed project membership read")
	}
	lastMembership.ready <- struct{}{}
	if err := waitForClosedReadSignal(t, done); !errors.Is(err, runstore.ErrRunTargetDenied) {
		t.Fatalf("share revoked after the first retry still authorized dispatch: %v", err)
	}
	if _, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
		t.Fatalf("a changed closing fence left a run command behind: %v", err)
	}
}

func TestScyllaExecutionFixedAdmissionSubmitMiddleCohorts(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	projects, accounts := f.first.runners.projects, f.first.runners.accounts
	inactiveActor := runnerAccount(t, f.first.runners, "fixed-admission-inactive-actor")
	readProject := func() domain.Project {
		t.Helper()
		project, found, err := f.peer.runners.projects.ReadProject(f.ctx, coordinatorProject)
		if err != nil || !found {
			t.Fatalf("could not read fixture project: found=%t err=%v", found, err)
		}
		return project
	}
	project := readProject()
	project.Members = append(project.Members, domain.ProjectMember{UserID: inactiveActor, Role: domain.ProjectRoleMember})
	if err := f.peer.runners.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	projects.membershipReads.window, accounts.identityReads.window = time.Hour, time.Hour
	ctx, cancel := context.WithCancel(context.WithoutCancel(f.ctx))
	defer cancel()

	type submission struct {
		dispatch runstore.Dispatch
		created  bool
		err      error
	}
	submit := func(key string, actor int64) <-chan submission {
		proposed, dispatch := coordinatorRun(key, actor)
		done := make(chan submission, 1)
		go func() {
			_, created, err := f.first.Submit(ctx, proposed, dispatch)
			done <- submission{dispatch: dispatch, created: created, err: err}
		}()
		return done
	}
	var previousMembership *closedReadBatch[projectRecordRead]
	var previousAccount *closedReadBatch[accountIdentitySnapshot]
	for _, round := range []string{"initial", "revoked"} {
		owner := submit("target-middle-owner-"+round, f.owner)
		member := submit("target-middle-member-"+round, f.actor)
		inactive := submit("target-middle-inactive-"+round, inactiveActor)
		membership := waitForFixedTargetCohort(t, f.ctx, &projects.membershipReads, coordinatorProject, 3)
		ownerAccount := waitForFixedTargetCohort(t, f.ctx, &accounts.identityReads, f.owner, 3)
		memberAccount := waitForFixedTargetCohort(t, f.ctx, &accounts.identityReads, f.actor, 1)
		inactiveAccount := waitForFixedTargetCohort(t, f.ctx, &accounts.identityReads, inactiveActor, 1)
		if membership == previousMembership || inactiveAccount == previousAccount {
			t.Fatal("fresh submitters reused a previous project or account read")
		}
		previousMembership, previousAccount = membership, inactiveAccount
		if round == "revoked" {
			// Revoke one actor's write grant and a different actor's account
			// after admission to the fresh cohorts but before their CQL starts.
			project := readProject()
			for i := range project.Members {
				if project.Members[i].UserID == f.actor {
					project.Members[i].Role = domain.ProjectRoleViewer
				}
			}
			if err := f.peer.runners.projects.PutProject(project); err != nil {
				t.Fatal(err)
			}
			if err := f.peer.runners.accounts.query(f.ctx, "DELETE FROM "+accounts.table+" WHERE account_id=?", inactiveActor).
				Consistency(gocql.LocalQuorum).Exec(); err != nil {
				t.Fatal(err)
			}
		}
		membership.ready <- struct{}{}
		ownerAccount.ready <- struct{}{}
		memberAccount.ready <- struct{}{}
		inactiveAccount.ready <- struct{}{}
		if result := waitForClosedReadSignal(t, owner); result.err != nil || !result.created {
			t.Fatalf("%s owner failed despite an active account and writable project: %+v", round, result)
		}
		for _, result := range []submission{waitForClosedReadSignal(t, member), waitForClosedReadSignal(t, inactive)} {
			if round == "initial" {
				if result.err != nil || !result.created {
					t.Fatalf("authorized actor failed in the initial cohort: %+v", result)
				}
				continue
			}
			if !errors.Is(result.err, runstore.ErrRunDispatchForbidden) || result.created {
				t.Fatalf("revoked actor inherited the owner's authorization: %+v", result)
			}
			if _, err := f.peer.ReplayFixedDispatch(f.ctx, result.dispatch); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				t.Fatalf("revoked actor published a run: %v", err)
			}
		}
	}
}

func TestScyllaExecutionFixedAdmissionPreparedRunnerOpeningRF3(t *testing.T) {
	t.Run("worker-and-session-checks-share-only-a-fresh-runner-fence", func(t *testing.T) {
		f := testFixedAdmissionCoordinatorWithReplication(t, 3)
		registry := f.first.runners
		cohort := &registry.fenceReads
		cohort.window = 8 * time.Second
		ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), 25*time.Second)
		defer cancel()
		type sessionResult struct {
			active bool
			err    error
		}
		check := func(hash string) <-chan sessionResult {
			result := make(chan sessionResult, 1)
			go func() {
				active, err := registry.CheckRunnerSession(ctx, coordinatorRunner, hash)
				result <- sessionResult{active, err}
			}()
			return result
		}
		initial := check(f.hash)
		worker := make(chan runnerRow, 1)
		workerErr := make(chan error, 1)
		go func() {
			row, err := f.first.readTargetFence(ctx, coordinatorRunner)
			worker <- row
			workerErr <- err
		}()
		first := waitForFixedTargetCohort(t, ctx, cohort, coordinatorRunner, 2)
		rotated, found := f.peer.runners.Runner(coordinatorRunner)
		if !found {
			t.Fatal("could not read the Runner before rotation")
		}
		newHash := strings.Repeat("d", 64)
		rotated.SessionTokenHash = newHash
		if err := f.peer.runners.RegisterRunner(rotated, true); err != nil {
			t.Fatal(err)
		}
		first.ready <- struct{}{}
		if result := waitForClosedReadSignal(t, initial); result.err != nil || result.active {
			t.Fatalf("shared session verification accepted the retired token: %+v", result)
		}
		row := waitForClosedReadSignal(t, worker)
		if err := waitForClosedReadSignal(t, workerErr); err != nil || row.hash != newHash || row.sessionGeneration <= 1 || len(row.rawProfile) != 0 {
			t.Fatalf("shared closing read did not retain the current scalar authority: generation=%d err=%v", row.sessionGeneration, err)
		}
		current := check(newHash)
		next := waitForFixedTargetCohort(t, ctx, cohort, coordinatorRunner, 1)
		if next == first {
			t.Fatal("a later session check reused the completed Runner fence")
		}
		next.ready <- struct{}{}
		if result := waitForClosedReadSignal(t, current); result.err != nil || !result.active {
			t.Fatalf("fresh session verification did not accept the rotated token: %+v", result)
		}

		accounts := registry.accounts
		accounts.identityReads.window = 8 * time.Second
		owner, submit := make(chan sessionResult, 1), make(chan sessionResult, 1)
		go func() {
			active, err := registry.runnerOwnerActive(ctx, f.owner)
			owner <- sessionResult{active, err}
		}()
		go func() {
			active, err := f.first.readSubmitTargetAccountActive(ctx, f.owner)
			submit <- sessionResult{active, err}
		}()
		identity := waitForFixedTargetCohort(t, ctx, &accounts.identityReads, f.owner, 2)
		if err := f.peer.runners.accounts.query(ctx, "DELETE FROM "+accounts.table+" WHERE account_id=?", f.owner).
			Consistency(gocql.LocalQuorum).Exec(); err != nil {
			t.Fatal(err)
		}
		identity.ready <- struct{}{}
		for _, result := range []sessionResult{waitForClosedReadSignal(t, owner), waitForClosedReadSignal(t, submit)} {
			if result.err != nil || result.active {
				t.Fatalf("a shared account read accepted the removed owner: %+v", result)
			}
		}
	})
	for _, scenario := range []struct {
		name       string
		revoke     bool
		heartbeats int
	}{
		{name: "opening-overlaps-prepare"},
		{name: "closing-and-fresh-fallback-reject-revocation", revoke: true},
		{name: "one-consecutive-heartbeat-preserves-authority", heartbeats: 1},
		{name: "version-gap-still-rechecks-authority", heartbeats: 2},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			f := testFixedAdmissionCoordinatorWithReplication(t, 3)
			proposal, dispatch := coordinatorRun(scenario.name, f.actor)
			ctx, cancel := context.WithTimeout(context.WithoutCancel(f.ctx), 25*time.Second)
			defer cancel()
			snapshot, err := f.first.runners.projects.ReadDispatchProject(ctx, coordinatorProject)
			if err != nil || snapshot == nil {
				t.Fatalf("read request project authority: %v", err)
			}
			_, miss, err := f.first.CheckFixedDispatchReplay(ctx, dispatch)
			if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
				t.Fatalf("obtain original dispatch miss: %v", err)
			}
			cohort := &f.first.submitTargetReads
			cohort.window = 8 * time.Second
			prepared := f.first.PrefetchFixedDispatchRunner(ctx, miss, coordinatorRunner)
			if prepared == miss || miss.opening != nil || prepared.opening == nil {
				t.Fatal("the speculative read must belong to a copy of the request miss")
			}
			opening := waitForFixedTargetCohort(t, ctx, cohort, coordinatorRunner, 1)
			opening.ready <- struct{}{}
			waitForClosedReadSignal(t, opening.done)
			if scenario.revoke {
				if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, nil); err != nil {
					t.Fatal(err)
				}
			}
			if scenario.heartbeats > 0 {
				before := opening.value.row
				now := time.UnixMilli(max(time.Now().UnixMilli(), before.seenMS))
				for range scenario.heartbeats {
					now = now.Add(time.Millisecond)
					if err := f.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, before.hash, before.profile.Runtimes,
						before.profile.RunnerVersion, before.profile.NativeSandboxAvailable, now, now.Add(24*time.Hour)); err != nil {
						t.Fatal(err)
					}
				}
				after, err := f.peer.runners.readRunner(ctx, coordinatorRunner, true)
				if err != nil || after.version-before.version != int64(scenario.heartbeats) {
					t.Fatalf("peer did not persist the expected heartbeats: version=%d, err=%v", after.version, err)
				}
				proof := fixedTargetOpeningProjection(before)
				if scenario.heartbeats == 1 {
					if !proof.sameAuthorityAtClosing(after) {
						t.Fatal("adjacent live heartbeat did not preserve the original authority")
					}
					late := after
					late.serverMS = before.expiresMS
					if proof.sameAuthorityAtClosing(late) {
						t.Fatal("a renewal after the opening expiry replaced the required fresh check")
					}
				}
			}
			type submitResult struct {
				run     domain.Run
				created bool
				err     error
			}
			finished := make(chan submitResult, 1)
			go func() {
				run, created, err := f.first.SubmitPreparedDispatch(ctx, proposal, dispatch, snapshot, prepared)
				finished <- submitResult{run: run, created: created, err: err}
			}()
			closing := waitForFixedTargetCohort(t, ctx, cohort, coordinatorRunner, 1)
			if closing == opening {
				t.Fatal("closing Runner authority reused the opening read")
			}
			closing.ready <- struct{}{}
			waitForClosedReadSignal(t, closing.done)
			if scenario.revoke || scenario.heartbeats > 1 {
				fallback := waitForFixedTargetCohort(t, ctx, cohort, coordinatorRunner, 1)
				if fallback == closing || fallback == opening {
					t.Fatal("denial fallback must use fresh Runner authority")
				}
				fallback.ready <- struct{}{}
			}
			select {
			case result := <-finished:
				if scenario.revoke {
					if result.created || !errors.Is(result.err, runstore.ErrRunTargetDenied) {
						t.Fatalf("revoked Runner accepted the old opening: %+v", result)
					}
					if _, err := f.peer.ReplayFixedDispatch(ctx, dispatch); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
						t.Fatalf("denied submit left a durable reservation: %v", err)
					}
					return
				}
				if !result.created || result.err != nil || result.run.ID == "" {
					t.Fatalf("prepared opening did not use one fresh closing read: %+v", result)
				}
				if replay, err := f.peer.ReplayFixedDispatch(ctx, dispatch); err != nil || replay.ID != result.run.ID {
					t.Fatalf("prepared dispatch did not replay the original run: id=%s err=%v", replay.ID, err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
		})
	}
	t.Run("upgraded-catalog-prefetch-keeps-workflow-and-report-fences", func(t *testing.T) {
		fixture := testFixedAdmissionCoordinatorWithReplication(t, 3)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
		defer cancel()
		session := fixture.first.runs.session
		keyspace := fixture.keyspace
		installTestWorkflowReferenceCatalog(t, ctx, session, keyspace)
		family, err := ApplyRunFamilyExecutionCatalog(ctx, session, keyspace)
		assertScyllaCatalogInstalled(t, family, family.TargetVersion, err)
		packed, err := ApplyPackedFixedAdmissionCatalog(ctx, session, keyspace)
		assertScyllaCatalogInstalled(t, packed, family.Version+1, err)
		if err := ActivatePackedFixedAdmissionRunner(ctx, session, keyspace, coordinatorRunner); err != nil {
			t.Fatal(err)
		}
		cluster, err := testScyllaConnection(t, keyspace).cluster()
		if err != nil {
			t.Fatal(err)
		}
		attachQueries := &fixedAttachQueryObserver{table: qualifiedTable(keyspace, runCommandTable)}
		cluster.QueryObserver = fixedDispatchIndexObserver{
			fixedAttachQueryObserver: attachQueries,
			indexRows:                qualifiedTable(keyspace, runIndexTable),
			indexBuckets:             qualifiedTable(keyspace, runIndexBucketsTable),
			workflowShards:           qualifiedTable(keyspace, workflowReferenceFenceTable),
		}
		cluster.BatchObserver = fixedDispatchSettlementObserver{}
		session, err = cluster.CreateSession()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(session.Close)
		runs, err := OpenRunsRepo(ctx, session, keyspace)
		if err != nil {
			t.Fatal(err)
		}
		buckets := runs.runIndexBucketWrites
		if buckets == nil {
			t.Fatal("expected packed dispatches to share same-bucket writes")
		}
		buckets.prepareContext = func(ctx context.Context, callers []context.Context) context.Context {
			for _, caller := range callers {
				if observe, ok := caller.Value(fixedDispatchIndexObserverKey{}).(func()); ok {
					return context.WithValue(ctx, fixedDispatchIndexObserverKey{}, observe)
				}
			}
			return ctx
		}
		runners := openTestRunners(t, ctx, session, keyspace)
		coordinator, err := OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, runners)
		if err != nil || runs.supportsFixedDispatchMiss() || !runs.packedAdmission || runs.reportRuns == nil || runs.workflowReferences == nil {
			t.Fatalf("expected the audited packed queue and reference authorities: %v", err)
		}
		coldHeadUsed := make(chan fixedAdmissionHead, 1)
		writeQueue := coordinator.coalescer.write
		coordinator.coalescer.write = func(ctx context.Context, runner string, entries []fixedAdmissionEnqueueEntry,
			confirmed *fixedAdmissionHead,
		) []fixedAdmissionEnqueueResult {
			if proposal, ok := ctx.Value(fixedAdmissionColdHeadKey{}).(fixedAdmissionHead); ok && runner == coordinatorRunner {
				select {
				case coldHeadUsed <- proposal:
				default:
				}
			}
			return writeQueue(ctx, runner, entries, confirmed)
		}
		t.Run("one-report-bucket-counts-duplicate-candidates-once", func(t *testing.T) {
			const project = "packed-report-batch"
			if err := runs.reportRuns.initializeProject(ctx, project); err != nil {
				t.Fatal(err)
			}
			var addresses []string
			for number := 0; len(addresses) < businessReportRunBatchLimit+1; number++ {
				id, err := RunIDForDispatch(project, fmt.Sprintf("packed-report-candidate-%d", number))
				if err != nil {
					t.Fatal(err)
				}
				address := strings.TrimPrefix(id, runIDPrefix)
				if businessReportRunBucket(address) == 0 {
					addresses = append(addresses, address)
				}
			}
			bucket := runs.reportRuns.bucket(project, 0)
			lane := &businessReportRunPublishLane{active: true}
			// Prequeue a duplicate, eight distinct tail entries, and check
			// both batches against the persisted, counted catalog.
			for _, address := range append([]string{addresses[0]}, addresses...) {
				lane.pending = append(lane.pending, businessReportRunPublishRequest{
					ctx: ctx, bucket: bucket, address: address, queuedAt: time.Now(),
					done: make(chan businessReportRunPublishResult, 1),
				})
			}
			pending := slices.Clone(lane.pending)
			lane.publish(runs.reportRuns.coalesceWindow)
			for _, request := range pending {
				select {
				case result := <-request.done:
					if result.err != nil {
						t.Fatal(result.err)
					}
				default:
					t.Fatal("report publication left a request pending")
				}
			}
			var found []string
			if err := bucket.walk(ctx, func(address string) { found = append(found, address) }); err != nil {
				t.Fatal(err)
			}
			slices.Sort(addresses)
			if !slices.Equal(found, addresses) {
				t.Fatalf("report bucket contained %d distinct candidates, want %d", len(found), len(addresses))
			}
		})
		draft, dispatch := coordinatorRun("packed-runner-prefetch", fixture.actor)
		workflows, err := OpenWorkflowsRepo(ctx, session, keyspace, workflowstore.Lookups{})
		if err != nil {
			t.Fatal(err)
		}
		workflow := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{
			ID: draft.WorkflowID, Name: "Packed prefetch", ProjectID: coordinatorProject,
			AutoSelectSandbox: true, Nodes: draft.WorkflowSnapshot.Nodes,
		})
		workflow, err = workflows.PublishWorkflow(workflow.ID)
		if err != nil {
			t.Fatal(err)
		}
		workflow.AutoSelectSandbox = false
		workflow.SandboxProfileID = draft.WorkflowSnapshot.SandboxProfileID
		workflow.SandboxSnapshot = draft.WorkflowSnapshot.SandboxSnapshot
		draft.WorkflowSnapshot = workflow
		draft.ExecutionContext.WorkflowVersion = workflow.Version
		t.Run("same-bucket-directory-write-covers-each-independent-run-row", func(t *testing.T) {
			probe, cancel := context.WithTimeout(ctx, 60*time.Second)
			defer cancel()
			baseWindow := buckets.window
			buckets.window = 15 * time.Second
			defer func() { buckets.window = baseWindow }()

			var commands []runCommand
			var sharedShard int
			for index := 0; len(commands) < 2; index++ {
				key := fmt.Sprintf("packed-directory-bucket-%d", index)
				id, err := RunIDForDispatch(coordinatorProject, key)
				if err != nil {
					t.Fatal(err)
				}
				address := strings.TrimPrefix(id, runIDPrefix)
				shard, ok := runIndexShard(address, runIndexGlobalShards)
				if !ok {
					t.Fatal("invalid fixture Run shard")
				}
				if len(commands) > 0 && shard != sharedShard {
					continue
				}
				run, err := initialRunForAdmission(id, coordinatorProject, draft, false)
				if err != nil {
					t.Fatal(err)
				}
				run.Status = "queued"
				run.CreatedAt = time.Date(2025, time.February, 1, 0, 0, index, 0, time.UTC)
				command := runCommand{
					address: address, projectID: coordinatorProject, key: key, state: commandActive, version: 1, run: run,
					fixedAdmission: &fixedRunAdmissionEvidence{RunnerID: coordinatorRunner},
				}
				if stagedID, err := command.publicRunID(); err != nil || stagedID != id {
					t.Fatalf("fixture command does not resolve to its dispatch Run: %v", err)
				}
				commands = append(commands, command)
				sharedShard = shard
			}
			var writes atomic.Int32
			counted := context.WithValue(probe, fixedDispatchIndexObserverKey{}, func() { writes.Add(1) })
			rowsReady := make(chan error, 4*len(commands))
			allowBuckets := make(chan struct{})
			releaseRows := sync.OnceFunc(func() { close(allowBuckets) })
			defer releaseRows()
			observed := context.WithValue(counted, fixedDispatchIndexRowObserverKey{}, func(err error) {
				rowsReady <- err
				select {
				case <-allowBuckets:
				case <-probe.Done():
				}
			})
			finished := make(chan error, len(commands))
			for _, command := range commands {
				go func() { finished <- runs.stageRunIndex(observed, command) }()
			}
			projectShard := sharedShard % runIndexProjectShards
			partitions := []runIndexPartition{
				{scope: runIndexProjectPrefix + coordinatorProject, shard: projectShard, month: 202502},
				{scope: runIndexGlobal, shard: sharedShard, month: 202502},
				{scope: runIndexRecovery, shard: sharedShard, month: 202502},
				{scope: runIndexFixedSubmitPrefix + coordinatorRunner, shard: projectShard, month: 202502},
			}
			for range len(commands) * len(partitions) {
				select {
				case err := <-rowsReady:
					if err != nil {
						t.Fatalf("an original candidate row could not be staged: %v", err)
					}
				case err := <-finished:
					t.Fatalf("candidate staging stopped before the directory write: %v", err)
				case <-probe.Done():
					t.Fatal("not all candidate rows were acknowledged before the directory write")
				}
			}
			releaseRows()
			for _, partition := range partitions {
				batch := waitForFixedTargetCohort(t, probe, buckets, partition, len(commands))
				batch.ready <- struct{}{}
			}
			for range commands {
				if err := waitForClosedReadSignal(t, finished); err != nil {
					t.Fatal(err)
				}
			}
			if actual := writes.Load(); actual != int32(len(partitions)) {
				t.Fatalf("made %d directory writes, want %d", actual, len(partitions))
			}
			peer := fixture.peer.runs.session
			for _, partition := range partitions {
				stmt := "SELECT command_id FROM " + runs.index + " WHERE scope=? AND shard=? AND month=? AND created_at_ns=? AND command_id=?"
				for _, command := range commands {
					var address string
					err := peer.QueryWithContext(probe, stmt, partition.scope, partition.shard, partition.month,
						command.run.CreatedAt.UnixNano(), command.address).Consistency(gocql.LocalQuorum).Scan(&address)
					if err != nil || address != command.address {
						t.Fatalf("peer did not read the original candidate from the acknowledged bucket: %v", err)
					}
				}
			}
			buckets.window = baseWindow
			if err := runs.stageRunIndex(counted, commands[0]); err != nil {
				t.Fatal(err)
			}
			if actual := writes.Load(); actual != 2*int32(len(partitions)) {
				t.Fatalf("a later candidate reused an earlier directory acknowledgement: writes=%d", actual)
			}
		})
		snapshot, err := runners.projects.ReadDispatchProject(ctx, coordinatorProject)
		if err != nil || snapshot == nil {
			t.Fatalf("read migrated project authority: %v", err)
		}
		_, miss, err := coordinator.CheckFixedDispatchReplay(ctx, dispatch)
		if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
			t.Fatalf("migrated catalog should expose an exact physical miss for prefetch: %v", err)
		}
		request, stop := context.WithTimeout(ctx, 25*time.Second)
		defer stop()
		cohort := &coordinator.submitTargetReads
		cohort.window = 8 * time.Second
		prepared := coordinator.PrefetchFixedDispatchRunner(request, miss, coordinatorRunner)
		opening := waitForFixedTargetCohort(t, request, cohort, coordinatorRunner, 1)
		opening.ready <- struct{}{}
		waitForClosedReadSignal(t, opening.done)
		type result struct {
			run    domain.Run
			fresh  bool
			err    error
			stages map[string]bool
		}
		finished := make(chan result, 1)
		absence := make(chan struct{}, 1)
		withAbsence := context.WithValue(request, fixedDispatchAbsenceObserverKey{}, func() { absence <- struct{}{} })
		beforeReads := attachQueries.counts()[1]
		go func() {
			stages := make(map[string]bool)
			observed := WithFixedAdmissionSubmitTiming(withAbsence, func(stage string, _ time.Duration) { stages[stage] = true })
			run, fresh, err := coordinator.SubmitPreparedDispatch(observed, draft, dispatch, snapshot, prepared)
			finished <- result{run, fresh, err, stages}
		}()
		closing := waitForFixedTargetCohort(t, request, cohort, coordinatorRunner, 1)
		if closing == opening {
			t.Fatal("migrated catalog reused the opening for closing authority")
		}
		waitForClosedReadSignal(t, absence)
		closing.ready <- struct{}{}
		select {
		case got := <-finished:
			if got.err != nil || !got.fresh || got.run.ID == "" {
				t.Fatalf("packed dispatch failed after fresh closing authority: %+v", got)
			}
			if reads := attachQueries.counts()[1] - beforeReads; reads != 1 {
				t.Fatalf("packed command lookup made %d serial reads, want just the overlapped absence observation", reads)
			}
			select {
			case proposal := <-coldHeadUsed:
				if !proposal.packed || proposal.version <= 0 {
					t.Fatalf("prefetch did not read the activated packed Runner head: %+v", proposal)
				}
			default:
				t.Fatal("first packed queue CAS did not receive its prefetched head")
			}
			for _, stage := range []string{"command_read", "command_run_index", "command_run_index_join", "command_report_index",
				"command_report_publish_wait", "command_workflow_target_join", "command_workflow_reserve", "command_workflow_settle"} {
				if !got.stages[stage] {
					t.Fatalf("packed dispatch did not execute %s", stage)
				}
			}
			replay, err := coordinator.ReplayFixedDispatch(request, dispatch)
			if err != nil || replay.ID != got.run.ID {
				t.Fatalf("same dispatch key lost its original Run after prefetch: %v", err)
			}
			ticket, found, err := coordinator.queue.ReadTicket(request, coordinatorRunner, got.run.ID)
			if err != nil || !found || ticket.State != FixedAdmissionQueued {
				t.Fatalf("same Run lacks its packed queue receipt: found=%t err=%v", found, err)
			}
		case <-request.Done():
			t.Fatal(request.Err())
		}
		t.Run("slow-packed-replay-retains-authoritative-result", func(t *testing.T) {
			multi := os.Getenv("MANTIS_EXECUTION_TEST_SCYLLADB_ALL_COORDINATORS") == "1"
			if multi && !runs.hasReplayReadAlternate() {
				t.Fatal("the multi-coordinator fixture has no reachable alternate")
			}
			originalID, err := RunIDForDispatch(dispatch.ProjectID, dispatch.DispatchKey)
			if err != nil {
				t.Fatal(err)
			}
			if multi {
				t.Run("single-coordinator-keeps-serial-read", func(t *testing.T) {
					connection := testScyllaConnection(t, keyspace)
					singleCluster, err := connection.cluster()
					if err != nil {
						t.Fatal(err)
					}
					singleCluster.HostFilter = gocql.HostFilterFunc(func(host *gocql.HostInfo) bool {
						return host.DataCenter() == connection.DataCenter && host.ConnectAddress().String() == connection.Hosts[0]
					})
					singleCluster.QueryObserver = cluster.QueryObserver
					singleSession, err := singleCluster.CreateSession()
					if err != nil {
						t.Fatal(err)
					}
					defer singleSession.Close()
					single, err := OpenRunsRepo(ctx, singleSession, keyspace)
					if err != nil {
						t.Fatal(err)
					}
					var calls atomic.Int32
					observed := context.WithValue(ctx, fixedDispatchReplayObserverKey{}, func(gocql.ObservedQuery) { calls.Add(1) })
					command, err := single.readDispatchCommandWithReplayPolicy(observed, dispatch.ProjectID, dispatch.DispatchKey, true)
					if err != nil || command.key != dispatch.DispatchKey || calls.Load() != 1 {
						t.Fatalf("single coordinator did not preserve one serial replay read: calls=%d err=%v", calls.Load(), err)
					}
				})
			}
			for _, name := range []string{"missing", "existing"} {
				t.Run(name, func(t *testing.T) {
					attempt := dispatch
					if name == "missing" {
						attempt.DispatchKey = "packed-replay-second-coordinator-miss"
					}
					probe, cancel := context.WithTimeout(ctx, 5*time.Second)
					defer cancel()
					release := make(chan struct{})
					defer close(release)
					var calls atomic.Int32
					attempts := make(chan gocql.ObservedQuery, 2)
					observed := context.WithValue(probe, fixedDispatchReplayObserverKey{}, func(query gocql.ObservedQuery) {
						number := calls.Add(1)
						if number <= 2 {
							attempts <- query
						}
						if number == 1 && multi {
							// Hold only the first response handoff; the
							// second real coordinator reads the same row.
							select {
							case <-release:
							case <-probe.Done():
							}
						}
					})
					got, miss, err := coordinator.CheckFixedDispatchReplay(observed, attempt)
					if name == "missing" {
						if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil || got.ID != "" {
							t.Fatalf("slow lookup changed the exact miss: %v", err)
						}
					} else if err != nil || miss != nil || got.ID != originalID {
						t.Fatalf("slow lookup did not replay the original run: %v", err)
					}
					if !multi {
						if calls.Load() != 1 {
							t.Fatalf("observed %d replay reads on the single CQL endpoint, want one", calls.Load())
						}
						return
					}
					if calls.Load() != 2 {
						t.Fatalf("observed %d replay reads, want two", calls.Load())
					}
					firstAttempt, secondAttempt := <-attempts, <-attempts
					first, second := firstAttempt.Host, secondAttempt.Host
					hasBothHosts := first != nil && second != nil
					sameEndpoint := hasBothHosts && first.ConnectAddress().Equal(second.ConnectAddress()) && first.Port() == second.Port()
					t.Logf("replay_attempt_evidence first=%d second=%d same_host_ref=%t same_endpoint=%t first_failed=%t second_failed=%t",
						firstAttempt.Attempt, secondAttempt.Attempt, hasBothHosts && first == second, sameEndpoint,
						firstAttempt.Err != nil, secondAttempt.Err != nil)
					switch {
					case first == nil || second == nil:
						t.Fatal("a replay read did not report a coordinator")
					case first.HostID() == "" || second.HostID() == "":
						t.Fatal("a replay read reported a coordinator without a member identity")
					case first.HostID() == second.HostID():
						t.Fatal("both replay reads reported the same coordinator member")
					case sameEndpoint:
						t.Fatal("both replay reads reached the same coordinator endpoint")
					}
				})
			}
		})
		t.Run("overlapped-absence-cannot-overwrite-a-concurrent-dispatch", func(t *testing.T) {
			// A new coordinator keeps this race on the physical opening path.
			// The preceding dispatch may have populated its own opening hint.
			cold, err := OpenFixedAdmissionCoordinator(ctx, session, keyspace, runs, runners)
			if err != nil {
				t.Fatal(err)
			}
			cohort := &cold.submitTargetReads
			cohort.window = 8 * time.Second
			peerSession := fixture.peer.runs.session
			peerRuns, err := OpenRunsRepo(ctx, peerSession, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			peer, err := OpenFixedAdmissionCoordinator(ctx, peerSession, keyspace, peerRuns, openTestRunners(t, ctx, peerSession, keyspace))
			if err != nil {
				t.Fatal(err)
			}
			attempt := dispatch
			attempt.DispatchKey = "packed-absence-concurrent-dispatch"
			probe, cancel := context.WithTimeout(ctx, 20*time.Second)
			defer cancel()
			_, miss, err := cold.CheckFixedDispatchReplay(probe, attempt)
			if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
				t.Fatalf("obtain a replay miss: %v", err)
			}
			prepared := cold.PrefetchFixedDispatchRunner(probe, miss, coordinatorRunner)
			opening := waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			opening.ready <- struct{}{}
			waitForClosedReadSignal(t, opening.done)
			read := make(chan struct{}, 1)
			observed := context.WithValue(probe, fixedDispatchAbsenceObserverKey{}, func() { read <- struct{}{} })
			go func() {
				run, fresh, err := cold.SubmitPreparedDispatch(observed, draft, attempt, snapshot, prepared)
				finished <- result{run, fresh, err, nil}
			}()
			closing := waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			waitForClosedReadSignal(t, read)
			winner := attempt
			winner.Fingerprint += "-concurrent"
			created, fresh, err := peer.Submit(probe, draft, winner)
			if err != nil || !fresh {
				t.Fatalf("independent session could not publish first: fresh=%t err=%v", fresh, err)
			}
			closing.ready <- struct{}{}
			loser := waitForClosedReadSignal(t, finished)
			if loser.fresh || !errors.Is(loser.err, runstore.ErrRunDispatchConflict) {
				t.Fatalf("absence observation overrode the concurrent command: %+v", loser)
			}
			if got, err := peer.ReplayFixedDispatch(probe, winner); err != nil || got.ID != created.ID {
				t.Fatalf("concurrent winner did not retain the original run: %v", err)
			}
		})
		t.Run("offer-while-settling-then-attach-with-exact-proof", func(t *testing.T) {
			cohort.window = 0
			peerSession := fixture.peer.runs.session
			peer, err := OpenRunsRepo(ctx, peerSession, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			queue, err := OpenFixedAdmissionQueue(ctx, peerSession, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			attempt := dispatch
			attempt.DispatchKey = "packed-offer-during-settlement"
			id, err := RunIDForDispatch(attempt.ProjectID, attempt.DispatchKey)
			if err != nil {
				t.Fatal(err)
			}
			probe, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			entered, release := make(chan struct{}, 1), make(chan struct{})
			call := context.WithValue(probe, fixedDispatchSettlementObserverKey{}, func() {
				entered <- struct{}{}
				select {
				case <-release:
				case <-probe.Done():
				}
			})
			before := attachQueries.counts()
			go func() {
				run, fresh, err := coordinator.Submit(call, draft, attempt)
				finished <- result{run: run, fresh: fresh, err: err}
			}()
			waitForClosedReadSignal(t, entered)
			op := admissionOperation(id, 0, "enqueue")
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				ticket, found, err := queue.ReadOperation(probe, coordinatorRunner, op)
				if err != nil {
					t.Fatal(err)
				}
				if found {
					if ticket.RunID != id || ticket.State != FixedAdmissionQueued {
						t.Fatalf("wrong offer while workflow settlement was outstanding: %+v", ticket)
					}
					break
				}
				select {
				case <-ticker.C:
				case <-probe.Done():
					t.Fatal("no durable queue offer while workflow settlement was outstanding")
				}
			}
			unattached, err := peer.readDispatchCommand(probe, attempt.ProjectID, attempt.DispatchKey)
			if err != nil || unattached.fixedAdmission == nil || unattached.fixedAdmission.Queued != nil {
				t.Fatalf("published offer was attached before workflow settlement returned: %v", err)
			}
			close(release)
			completed := waitForClosedReadSignal(t, finished)
			if completed.err != nil || !completed.fresh || completed.run.ID != id {
				t.Fatalf("submit did not return the original run: %+v", completed)
			}
			if got := attachQueries.counts(); got != [4]int32{before[0] + 1, before[1] + 1, before[2] + 1, before[3]} {
				t.Fatalf("packed attachment did not use the post-offer clock and exact insert proof: before=%v after=%v", before, got)
			}
		})
		t.Run("bounded-worker-uses-the-attached-ticket-and-keeps-fifo", func(t *testing.T) {
			proposed, attempt := projectAutoProposal("packed-bounded-already-attached", fixture.actor, false)
			flow := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{
				ID: "packed-bounded-script", Name: "Packed bounded script", ProjectID: coordinatorProject,
				AutoSelectSandbox: true, Nodes: proposed.WorkflowSnapshot.Nodes,
			})
			flow, err := workflows.PublishWorkflow(flow.ID)
			if err != nil {
				t.Fatal(err)
			}
			flow.AutoSelectSandbox = false
			flow.SandboxProfileID = proposed.WorkflowSnapshot.SandboxProfileID
			flow.SandboxSnapshot = proposed.WorkflowSnapshot.SandboxSnapshot
			proposed.WorkflowID = flow.ID
			proposed.WorkflowSnapshot = flow
			proposed.ExecutionContext.WorkflowVersion = flow.Version
			queued, created, err := coordinator.Submit(ctx, proposed, attempt)
			if err != nil || !created {
				t.Fatalf("submit bounded FIFO tail: created=%t err=%v", created, err)
			}
			ticket, found, err := coordinator.queue.ReadTicket(ctx, coordinatorRunner, queued.ID)
			if err != nil || !found || ticket.State != FixedAdmissionQueued {
				t.Fatalf("expected the persisted tail ticket: found=%t err=%v", found, err)
			}
			before := attachQueries.counts()
			if _, err := coordinator.decideFixedAdmissionHead(ctx, ticket, promoteBoundedNative); !errors.Is(err, ErrFixedAdmissionNotHead) {
				t.Fatalf("bounded Worker passed older queued work: %v", err)
			}
			after := attachQueries.counts()
			if after[1] != before[1]+1 || after[2] != before[2] || after[3] != before[3] {
				t.Fatalf("bounded Worker reread or rewrote the attached command: before=%v after=%v", before, after)
			}
			if still, found, err := coordinator.queue.ReadTicket(ctx, coordinatorRunner, queued.ID); err != nil || !found || still != ticket {
				t.Fatalf("FIFO rejection changed the original tail ticket: found=%t err=%v", found, err)
			}
		})
		t.Run("reads-workflow-during-index-staging-and-rechecks-frozen-shard", func(t *testing.T) {
			peer, err := OpenRunsRepo(ctx, fixture.peer.runs.session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			proposed := draft
			guardedWorkflow := saveScyllaWorkflow(t, workflows, domain.WorkflowDefinition{
				ID: "packed-reference-guard-workflow", Name: "Packed reference guard", ProjectID: coordinatorProject,
				AutoSelectSandbox: true, Nodes: draft.WorkflowSnapshot.Nodes,
			})
			guardedWorkflow, err = workflows.PublishWorkflow(guardedWorkflow.ID)
			if err != nil {
				t.Fatal(err)
			}
			guardedWorkflow.AutoSelectSandbox = false
			guardedWorkflow.SandboxProfileID = draft.WorkflowSnapshot.SandboxProfileID
			guardedWorkflow.SandboxSnapshot = draft.WorkflowSnapshot.SandboxSnapshot
			proposed.WorkflowID = guardedWorkflow.ID
			proposed.WorkflowSnapshot = guardedWorkflow
			proposed.ExecutionContext.WorkflowVersion = guardedWorkflow.Version
			attempt := dispatch
			attempt.DispatchKey = "packed-reference-frozen-during-index"
			row, err := peer.workflowReferences.referenceAuthority(ctx, proposed.WorkflowID)
			if err != nil {
				t.Fatal(err)
			}
			part := workflowReferencePartition{workflow: proposed.WorkflowID, generation: row.heads.effective().generation}
			ref, err := workflowRunCommand(workflowRunLocator{Project: attempt.ProjectID, Key: attempt.DispatchKey, Version: 1}, part, attempt.Fingerprint)
			if err != nil {
				t.Fatal(err)
			}
			refKey, shard := ref.address()
			part.shard = shard
			fence := peer.workflowReferences.references
			if _, err := fence.head(ctx, part); !errors.Is(err, gocql.ErrNotFound) {
				t.Fatalf("expected the targeted workflow shard to be absent: %v", err)
			}

			probe, cancel := context.WithTimeout(ctx, 9*time.Second)
			defer cancel()
			workflowReads := &runs.workflowReferences.referenceReads
			workflowReads.window = 7 * time.Second
			defer func() { workflowReads.window = 0 }()
			indexStarted, releaseIndex := make(chan struct{}), make(chan struct{})
			shardRead := make(chan struct{})
			var indexOnce, shardOnce sync.Once
			call := context.WithValue(probe, fixedDispatchIndexObserverKey{}, func() {
				indexOnce.Do(func() { close(indexStarted) })
				select {
				case <-releaseIndex:
				case <-probe.Done():
				}
			})
			call = context.WithValue(call, fixedDispatchWorkflowShardObserverKey{}, func() {
				shardOnce.Do(func() { close(shardRead) })
			})
			finished := make(chan error, 1)
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _, err := runs.createFixedAdmissionRun(call, proposed, attempt, nil)
				finished <- err
			}()
			defer func() {
				cancel()
				<-done
			}()
			waitForClosedReadSignal(t, indexStarted)
			workflowRead := waitForFixedTargetCohort(t, probe, workflowReads, proposed.WorkflowID, 1)
			workflowRead.ready <- struct{}{}
			waitForClosedReadSignal(t, workflowRead.done)
			if workflowRead.err != nil || workflowRead.value.heads.effective().generation != part.generation {
				t.Fatalf("overlapping workflow read did not see the intended generation: %v", workflowRead.err)
			}
			waitForClosedReadSignal(t, shardRead)
			if _, err := fence.readReceipt(probe, part, refKey); !errors.Is(err, gocql.ErrNotFound) {
				t.Fatalf("workflow reference was reserved before the index was ready: %v", err)
			}
			operation, err := gocql.RandomUUID()
			if err != nil {
				t.Fatal(err)
			}
			if err := fence.initialize(probe, part); err != nil {
				t.Fatal(err)
			}
			head, err := fence.head(probe, part)
			if err != nil || head.closed {
				t.Fatalf("expected the peer to initialize the workflow shard: %+v, %v", head, err)
			}
			if _, err := fence.transition(probe, part, head, operation); err != nil {
				t.Fatal(err)
			}
			close(releaseIndex)
			err = waitForClosedReadSignal(t, finished)
			if !errors.Is(err, errWorkflowReferenceStale) {
				t.Fatalf("stale workflow authority published after the shard froze: %v", err)
			}
			if _, err := peer.readDispatchCommand(probe, attempt.ProjectID, attempt.DispatchKey); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				t.Fatalf("peer observed a Run after its workflow guard closed: %v", err)
			}
			if _, err := fence.readReceipt(probe, part, refKey); !errors.Is(err, gocql.ErrNotFound) {
				t.Fatalf("frozen workflow recorded a reference: %v", err)
			}
		})
		t.Run("requires-both-indexes-before-the-command-is-visible", func(t *testing.T) {
			peer, err := OpenRunsRepo(ctx, fixture.peer.runs.session, keyspace)
			if err != nil {
				t.Fatal(err)
			}
			for _, brokenIndex := range []string{"run", "report"} {
				t.Run(brokenIndex, func(t *testing.T) {
					writer, err := OpenRunsRepo(ctx, session, keyspace)
					if err != nil {
						t.Fatal(err)
					}
					switch brokenIndex {
					case "run":
						writer.indexBuckets = qualifiedTable(keyspace, "missing_packed_run_index")
					case "report":
						writer.reportRuns.table = qualifiedTable(keyspace, "missing_packed_report_index")
					}
					attempt := dispatch
					attempt.DispatchKey = "packed-index-unavailable-" + brokenIndex
					id, err := RunIDForDispatch(attempt.ProjectID, attempt.DispatchKey)
					if err != nil {
						t.Fatal(err)
					}
					address := strings.TrimPrefix(id, runIDPrefix)
					bucket := peer.reportRuns.bucket(attempt.ProjectID, businessReportRunBucket(address))
					if _, created, err := writer.createFixedAdmissionRun(ctx, draft, attempt, nil); err == nil || created {
						t.Fatalf("publishing with the %s index unavailable: created=%t err=%v", brokenIndex, created, err)
					}
					if _, err := peer.readDispatchCommand(ctx, attempt.ProjectID, attempt.DispatchKey); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
						t.Fatalf("peer observed a partially indexed command: %v", err)
					}
					if found, err := bucket.contains(ctx, address); err != nil || found != (brokenIndex == "run") {
						t.Fatalf("independent report stage: found=%t broken=%s err=%v", found, brokenIndex, err)
					}
					if run, created, err := runs.createFixedAdmissionRun(ctx, draft, attempt, nil); err != nil || !created || run.ID != id {
						t.Fatalf("healthy retry did not publish the original address: created=%t err=%v", created, err)
					}
					if saved, err := peer.readDispatchCommand(ctx, attempt.ProjectID, attempt.DispatchKey); err != nil || saved.run.ID != id {
						t.Fatalf("peer did not observe the authorized command after both index writes: %v", err)
					}
					if found, err := bucket.contains(ctx, address); err != nil || !found {
						t.Fatalf("published command is missing from its report bucket: %v", err)
					}
					indexed, err := peer.listRunIndex(ctx, addRunIndexPartitions(nil, runIndexFixedSubmitPrefix+coordinatorRunner, runIndexProjectShards), 0)
					if err != nil || !slices.ContainsFunc(indexed, func(run domain.Run) bool { return run.ID == id }) {
						t.Fatalf("published command is missing from the Runner recovery index: %v", err)
					}
				})
			}
		})
		t.Run("recent-opening-requires-uninterrupted-fresh-runner-authority", func(t *testing.T) {
			probe, cancel := context.WithTimeout(ctx, 50*time.Second)
			defer cancel()
			project, err := runners.projects.ReadDispatchProject(probe, coordinatorProject)
			if err != nil || project == nil {
				t.Fatalf("read the project for a prepared claim: %v", err)
			}
			row, err := fixture.peer.runners.readRunner(probe, coordinatorRunner, true)
			if err != nil {
				t.Fatal(err)
			}
			cohort := &coordinator.submitTargetReads
			cohort.window = 8 * time.Second
			defer func() { cohort.window = 0 }()
			type outcome struct {
				created bool
				retried bool
				err     error
			}
			submit := func(key string) (runstore.Dispatch, <-chan outcome) {
				t.Helper()
				attempt := dispatch
				attempt.DispatchKey = key
				_, miss, err := coordinator.CheckFixedDispatchReplay(probe, attempt)
				if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
					t.Fatalf("obtain the exact dispatch miss: %v", err)
				}
				coordinator.submitOpenings.remember(row, time.Now())
				prepared := coordinator.PrefetchFixedDispatchRunner(probe, miss, coordinatorRunner)
				if prepared.openingHint == nil || prepared.opening != nil || prepared.openingHint.version != row.version {
					t.Fatal("expected the recent snapshot to replace only the opening database read")
				}
				result := make(chan outcome, 1)
				go func() {
					retried := false
					observed := WithFixedAdmissionSubmitTiming(probe, func(stage string, _ time.Duration) {
						if stage == "target_retry" {
							retried = true
						}
					})
					_, created, err := coordinator.SubmitPreparedDispatch(observed, draft, attempt, project, prepared)
					result <- outcome{created: created, retried: retried, err: err}
				}()
				return attempt, result
			}

			_, success := submit("recent-opening-with-fresh-closing")
			closing := waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			closing.ready <- struct{}{}
			if result := waitForClosedReadSignal(t, success); result.err != nil || !result.created || result.retried {
				t.Fatalf("a matching fresh version did not admit the proposal: %+v", result)
			}

			_, afterHeartbeat := submit("recent-opening-with-one-unchanged-heartbeat")
			closing = waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			heartbeat := time.UnixMilli(max(time.Now().UnixMilli(), row.seenMS+1))
			if err := fixture.peer.runners.RunnerHeartbeatForSession(coordinatorRunner, row.hash, row.profile.Runtimes,
				row.profile.RunnerVersion, row.profile.NativeSandboxAvailable, heartbeat, heartbeat.Add(24*time.Hour)); err != nil {
				t.Fatal(err)
			}
			closing.ready <- struct{}{}
			waitForClosedReadSignal(t, closing.done)
			renewed := closing.value.row
			if closing.err != nil || renewed.version != row.version+1 {
				t.Fatalf("closing did not read the next committed Runner version: version=%d err=%v", renewed.version, closing.err)
			}
			if result := waitForClosedReadSignal(t, afterHeartbeat); result.err != nil || !result.created || result.retried {
				t.Fatalf("a single unchanged heartbeat did not preserve admission: %+v", result)
			}
			expired := renewed
			expired.serverMS = row.expiresMS
			if fixedTargetOpeningProjection(row).sameAuthorityAtClosing(expired) {
				t.Fatal("a cached session expiry was crossed before closing")
			}
			changedCleanup := renewed
			changedCleanup.cleanupPending = !row.cleanupPending
			if fixedTargetOpeningProjection(row).sameAuthorityAtClosing(changedCleanup) {
				t.Fatal("a cleanup authority change was treated as unchanged")
			}
			row = renewed

			_, afterGap := submit("recent-opening-with-grant-revoked-and-restored")
			closing = waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			if err := fixture.peer.runners.SetRunnerSharedProjects(coordinatorRunner, fixture.owner, nil); err != nil {
				t.Fatal(err)
			}
			if err := fixture.peer.runners.SetRunnerSharedProjects(coordinatorRunner, fixture.owner, row.shares); err != nil {
				t.Fatal(err)
			}
			closing.ready <- struct{}{}
			waitForClosedReadSignal(t, closing.done)
			restored := closing.value.row
			if closing.err != nil || restored.version != row.version+2 || !slices.Equal(restored.shares, row.shares) {
				t.Fatalf("closing did not observe the grant restored across two versions: version=%d err=%v", restored.version, closing.err)
			}
			fresh := waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			if fresh == closing {
				t.Fatal("the intervening grant change did not require a fresh bracket")
			}
			fresh.ready <- struct{}{}
			if result := waitForClosedReadSignal(t, afterGap); result.err != nil || !result.created || !result.retried {
				t.Fatalf("the restored grant was not admitted using fresh authority: %+v", result)
			}
			row = restored

			attempt, denied := submit("recent-opening-with-revoked-grant")
			closing = waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			if err := fixture.peer.runners.SetRunnerSharedProjects(coordinatorRunner, fixture.owner, nil); err != nil {
				t.Fatal(err)
			}
			closing.ready <- struct{}{}
			waitForClosedReadSignal(t, closing.done)
			if closing.err != nil || closing.value.row.version <= row.version {
				t.Fatalf("closing read did not observe the independently revoked Runner: %v", closing.err)
			}
			retry := waitForFixedTargetCohort(t, probe, cohort, coordinatorRunner, 1)
			if retry == closing {
				t.Fatal("a mismatch must discard the historical opening before retrying")
			}
			retry.ready <- struct{}{}
			if result := waitForClosedReadSignal(t, denied); result.created || !errors.Is(result.err, runstore.ErrRunTargetDenied) {
				t.Fatalf("revoked Runner admitted a dispatch using an older snapshot: %+v", result)
			}
			if _, err := fixture.peer.ReplayFixedDispatch(probe, attempt); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				t.Fatalf("the denied attempt published a command: %v", err)
			}
		})
	})
	if !t.Failed() {
		t.Log("scylla-runner-prefetch request_local=true opening_before_prepare=true fresh_closing=true revoked_grant_rejected=true exact_replay=true")
	}
}
