// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"errors"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runstore"

	"github.com/gocql/gocql"
)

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

func TestScyllaExecutionFixedAdmissionSharesFreshDispatchProjectRead(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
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
	f := testFixedAdmissionCoordinator(t)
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

func TestScyllaExecutionFixedAdmissionPrefetchedRunnerOpening(t *testing.T) {
	f := testFixedAdmissionCoordinator(t)
	cohort := &f.first.submitTargetReads
	cohort.window = time.Hour
	// Keep the real submit on the cohort despite the manual collection window.
	requestCtx, stopRequests := context.WithCancel(context.WithoutCancel(f.ctx))
	defer stopRequests()
	setShared := func(t *testing.T, shared bool) {
		t.Helper()
		var projects []string
		if shared {
			projects = []string{coordinatorProject}
		}
		if err := f.peer.runners.SetRunnerSharedProjects(coordinatorRunner, f.owner, projects); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name               string
		sharedAtOpening    bool
		sharedBeforeSubmit bool
	}{
		{"uses-opening-and-fresh-close", true, true},
		{"revocation-after-opening", true, false},
		{"falls-back-after-early-denial", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setShared(t, tc.sharedAtOpening)
			proposed, dispatch := coordinatorRun("prefetch-"+tc.name, f.actor)
			snapshot, err := f.first.runners.projects.ReadDispatchProject(f.ctx, coordinatorProject)
			if err != nil || snapshot == nil {
				t.Fatalf("could not read the writer snapshot: %v", err)
			}
			_, miss, err := f.first.CheckFixedDispatchReplay(f.ctx, dispatch)
			if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
				t.Fatalf("could not read the physical replay miss: %v", err)
			}
			ctx, cancel := f.first.PrefetchRunnerOpening(requestCtx, dispatch, miss, coordinatorRunner)
			defer cancel()
			// Release a real Runner read before invoking SubmitPreparedDispatch.
			opening := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
			opening.ready <- struct{}{}
			prefetched := f.first.prefetchedRunnerOpening(ctx, miss, dispatch, coordinatorRunner)
			if prefetched == nil || f.first.prefetchedRunnerOpening(ctx, miss, dispatch, "different-runner") != nil ||
				f.peer.prefetchedRunnerOpening(ctx, miss, dispatch, coordinatorRunner) != nil {
				t.Fatal("prefetched read escaped its submission scope")
			}
			waitForClosedReadSignal(t, prefetched.done)
			if witness, ok := prefetched.await(ctx); !ok || witness.runner.ID != coordinatorRunner {
				t.Fatal("prefetch did not return the real Runner witness")
			}
			if tc.sharedBeforeSubmit != tc.sharedAtOpening {
				setShared(t, tc.sharedBeforeSubmit)
			}
			type submitted struct {
				created bool
				err     error
			}
			result := make(chan submitted, 1)
			go func() {
				_, created, err := f.first.SubmitPreparedDispatch(ctx, proposed, dispatch, snapshot, miss)
				result <- submitted{created, err}
			}()
			next := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
			if next == opening {
				t.Fatal("submit joined its own completed prefetch")
			}
			next.ready <- struct{}{}
			if !tc.sharedAtOpening {
				// The negative early witness forced a new canonical opening.
				waitForClosedReadSignal(t, next.done)
				closing := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
				if closing == next {
					t.Fatal("fallback reused its opening as a closing read")
				}
				closing.ready <- struct{}{}
			}
			got := waitForClosedReadSignal(t, result)
			if tc.sharedBeforeSubmit {
				if got.err != nil || !got.created {
					t.Fatalf("current share did not authorize submit: %+v", got)
				}
				return
			}
			if !errors.Is(got.err, runstore.ErrRunTargetDenied) || got.created {
				t.Fatalf("prefetch retained a revoked share: %+v", got)
			}
			if _, err := f.peer.ReplayFixedDispatch(f.ctx, dispatch); !errors.Is(err, runstore.ErrRunDispatchNotFound) {
				t.Fatalf("rejected submit left a durable command: %v", err)
			}
		})
	}
	t.Run("cancel-before-submit", func(t *testing.T) {
		_, dispatch := coordinatorRun("prefetch-cancelled", f.actor)
		_, miss, err := f.first.CheckFixedDispatchReplay(f.ctx, dispatch)
		if !errors.Is(err, runstore.ErrRunDispatchNotFound) || miss == nil {
			t.Fatalf("could not read the physical replay miss: %v", err)
		}
		ctx, cancel := f.first.PrefetchRunnerOpening(requestCtx, dispatch, miss, coordinatorRunner)
		defer cancel()
		opening := waitForFixedTargetCohort(t, f.ctx, cohort, coordinatorRunner, 1)
		prefetched := f.first.prefetchedRunnerOpening(ctx, miss, dispatch, coordinatorRunner)
		if prefetched == nil {
			t.Fatal("missing prefetched read")
		}
		cancel()
		waitForClosedReadSignal(t, prefetched.done)
		waitForClosedReadSignal(t, opening.done)
		if _, ok := prefetched.await(ctx); ok || !errors.Is(opening.ctx.Err(), context.Canceled) {
			t.Fatal("abandoned prefetch left an active Runner read")
		}
	})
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
