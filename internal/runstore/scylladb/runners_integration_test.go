// SPDX-License-Identifier: GPL-3.0-only

package scylladb

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"github.com/gocql/gocql"
)

func testExecutionRunners(t *testing.T) (context.Context, *gocql.Session, string, *RunnersRepo, *RunnersRepo) {
	t.Helper()
	return testExecutionRunnersWithReplication(t, 1)
}

func testExecutionRunnersWithReplication(t *testing.T, replication int) (context.Context, *gocql.Session, string, *RunnersRepo, *RunnersRepo) {
	t.Helper()
	ctx, session, keyspace := testScyllaCatalogWithReplication(t, replication)
	if _, err := ApplyCatalog(ctx, session, keyspace, true); err != nil {
		t.Fatal(err)
	}
	second, err := OpenConnection(ctx, testScyllaConnection(t, keyspace))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(second.Close)
	return ctx, session, keyspace, openTestRunners(t, ctx, session, keyspace), openTestRunners(t, ctx, second, keyspace)
}

func openTestRunners(t *testing.T, ctx context.Context, session *gocql.Session, keyspace string) *RunnersRepo {
	t.Helper()
	accounts, err := OpenAccountsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	projects, err := OpenProjectsRepo(ctx, session, keyspace)
	if err != nil {
		t.Fatal(err)
	}
	runners, err := OpenRunnersRepo(ctx, session, keyspace, accounts, projects)
	if err != nil {
		t.Fatal(err)
	}
	return runners
}

func runnerAccount(t *testing.T, store *RunnersRepo, login string) int64 {
	t.Helper()
	user, err := store.accounts.RefreshIdentity(domain.User{LoginName: login})
	if err != nil || user.ID <= 0 {
		t.Fatalf("create isolated Runner identity %q: %v", login, err)
	}
	return user.ID
}

func TestScyllaExecutionRunnerInventoryVerifiesPublishedSessions(t *testing.T) {
	ctx, _, _, first, peer := testExecutionRunners(t)
	owner := runnerAccount(t, first, "inventory-runner-owner")
	otherOwner := runnerAccount(t, peer, "inventory-other-owner")
	now := time.Now().UTC()
	until := now.Add(time.Hour)
	original := domain.Runner{ID: "inventory-a", Name: "Original", OwnerUserID: owner,
		SessionTokenHash: strings.Repeat("a", 64), SessionExpiresAt: &until}
	other := domain.Runner{ID: "inventory-b", Name: "Other owner", OwnerUserID: otherOwner,
		SessionTokenHash: strings.Repeat("b", 64), SessionExpiresAt: &until}
	if err := first.RegisterRunner(original, false); err != nil {
		t.Fatal(err)
	}
	if err := first.RegisterRunner(other, false); err != nil {
		t.Fatal(err)
	}
	// Registration writes a candidate before committing its authoritative row.
	if err := first.stageRunnerInventory(ctx, runnerRow{id: "inventory-unpublished", ownerID: owner}); err != nil {
		t.Fatal(err)
	}
	items := peer.Runners()
	if len(items) != 2 || items[0].ID != original.ID || items[1].ID != other.ID {
		t.Fatalf("operator inventory lost a Runner or included an unpublished registration: got %d items", len(items))
	}
	for i, expected := range []domain.Runner{original, other} {
		if item := items[i]; item.OwnerUserID != expected.OwnerUserID || item.Name != expected.Name ||
			item.SessionTokenHash != "" || item.SessionExpiresAt != nil {
			t.Fatalf("operator inventory changed identity or exposed session material for %q", expected.ID)
		}
	}
	if err := first.DeregisterRunnerForSession(original.ID, original.SessionTokenHash, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if items := peer.Runners(); len(items) != 1 || items[0].ID != other.ID || items[0].OwnerUserID != otherOwner {
		t.Fatalf("revocation exposed a retired Runner or hid another owner's machine: got %d items", len(items))
	}
	if _, found := peer.RunnerSessionByHash(original.SessionTokenHash); found {
		t.Fatal("revoked Runner still authenticated from its stale candidate")
	}
}

func TestScyllaExecutionRunnerLoginModelCatalogOwnerAndSession(t *testing.T) {
	ctx, _, _, first, second := testExecutionRunners(t)
	owner := runnerAccount(t, first, "model-catalog-owner")
	foreign := runnerAccount(t, first, "model-catalog-foreign")
	now := time.Now().UTC()
	until := now.Add(time.Hour)
	runner := domain.Runner{ID: "runner-model-catalog", OwnerUserID: owner, Status: domain.RunnerStatusOnline,
		SessionTokenHash: strings.Repeat("e", 64), SessionExpiresAt: &until,
		Runtimes: []domain.RunnerRuntime{{Provider: "codex"}, {Provider: "claude-code"}}}
	if err := first.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	models := []domain.CLIModel{{ID: "owner-codex-model"}}
	if _, err := second.SetOwnedRunnerLoginModels(ctx, runner.ID, foreign, "codex", models); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("foreign user updated account models: %v", err)
	}
	if _, err := second.SetOwnedRunnerLoginModels(ctx, runner.ID, owner, "codex", models); err != nil {
		t.Fatal(err)
	}
	if _, err := first.SetOwnedRunnerLoginModels(ctx, runner.ID, owner, "claude-code", []domain.CLIModel{{ID: "owner-claude-model"}}); err != nil {
		t.Fatal(err)
	}
	downgrade := runnerstore.RuntimePreference{Provider: "codex", AuthMode: domain.RuntimeAuthPersonal}
	if _, err := first.SetOwnedRunnerRuntimePreference(ctx, runner.ID, owner, downgrade, time.Now()); err != nil {
		t.Fatal(err)
	}
	if _, err := second.SetOwnedRunnerLoginModels(ctx, runner.ID, owner, "codex", nil); !errors.Is(err, runnerstore.ErrRunnerLocalLoginRequired) {
		t.Fatalf("personal-key runtime accepted an account model update: %v", err)
	}
	if err := second.RunnerHeartbeatForSession(runner.ID, runner.SessionTokenHash, runner.Runtimes, "1.2.3", false, time.Now(), until); err != nil {
		t.Fatal(err)
	}
	current, found := first.Runner(runner.ID)
	if !found || len(current.LoginModels["codex"]) != 1 || current.LoginModels["codex"][0].ID != models[0].ID ||
		len(current.LoginModels["claude-code"]) != 1 || current.RunnerVersion != "1.2.3" {
		t.Fatalf("catalog replacement or heartbeat changed another preference: %+v", current)
	}
	downgrade.AuthMode = domain.RuntimeAuthLocal
	if _, err := first.SetOwnedRunnerRuntimePreference(ctx, runner.ID, owner, downgrade, time.Now()); err != nil {
		t.Fatal(err)
	}
	after, err := second.SetOwnedRunnerLoginModels(ctx, runner.ID, owner, "codex", nil)
	if err != nil || len(after.LoginModels["codex"]) != 0 || len(after.LoginModels["claude-code"]) != 1 {
		t.Fatalf("clearing Codex removed or changed another provider: %+v %v", after.LoginModels, err)
	}
}

func TestScyllaExecutionRunnerSessionRotationAndCurrentDaemonFence(t *testing.T) {
	ctx, session, keyspace, first, second := testExecutionRunners(t)
	owner, intruder := runnerAccount(t, first, "runner-owner"), runnerAccount(t, first, "runner-intruder")
	const id = "runner-v3-session"
	hashA, hashB, hashC := strings.Repeat("a", 64), strings.Repeat("b", 64), strings.Repeat("c", 64)
	now := time.Now().UTC().Truncate(time.Millisecond)
	until := now.Add(10 * time.Minute)
	proposed := domain.Runner{ID: id, Name: "Original", OwnerUserID: owner, SessionTokenHash: hashA, SessionExpiresAt: &until,
		LastSeenAt: &now, Status: domain.RunnerStatusOnline, Runtimes: []domain.RunnerRuntime{{Provider: "codex"}}}
	if err := first.RegisterRunner(proposed, false); err != nil {
		t.Fatal(err)
	}
	original, ok := second.RunnerSessionByHash(hashA)
	if !ok || original.OwnerUserID != owner || original.RunLimit != domain.DefaultRunnerRunLimit || original.MaxConcurrency != 1 || original.SessionTokenHash != hashA {
		t.Fatal("registered Runner session lost scope or defaults")
	}
	if body, err := json.Marshal(original); err != nil || strings.Contains(string(body), hashA) {
		t.Fatal("Runner session digest escaped JSON")
	}
	stolen := proposed
	stolen.OwnerUserID, stolen.SessionTokenHash = intruder, hashB
	if err := second.RegisterRunner(stolen, true); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("cross-owner renewal attempted to take over the id: %v", err)
	}
	stolen.OwnerUserID = 0
	if err := second.RegisterRunner(stolen, true); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("platform renewal downgraded a private Runner: %v", err)
	}
	duplicate := proposed
	duplicate.ID = "runner-conflicting-digest"
	if err := second.RegisterRunner(duplicate, false); !errors.Is(err, runnerstore.ErrRegistrationConflict) {
		t.Fatalf("same session digest was registered by two Runners: %v", err)
	}
	if ok, err := first.RunnerQueueState(ctx, duplicate.ID); ok || err != nil {
		t.Fatalf("duplicate digest created a published Runner: %t %v", ok, err)
	}
	if err := first.addRunnerScope(ctx, runnerInventoryScope, 0, "unpublished-candidate"); err != nil {
		t.Fatal(err)
	}
	q := "INSERT INTO " + qualifiedTable(keyspace, runnerSessionTable) + " (session_hash,runner_id,session_generation) VALUES (?, ?, ?) IF NOT EXISTS"
	if applied, err := (catalogDB{session: session}).catalogLWT(ctx, q, hashC, id, int64(2)); err != nil || !applied {
		t.Fatalf("stage isolated unfinished candidate: %t %v", applied, err)
	}
	if _, ok := second.RunnerSessionByHash(hashC); ok {
		t.Fatal("unpublished session candidate authenticated")
	}
	preference := runnerstore.RuntimePreference{Provider: "codex", Status: domain.RuntimeStatusDisabled, AuthMode: domain.RuntimeAuthPersonal}
	if _, err := second.SetOwnedRunnerRuntimePreference(ctx, id, intruder, preference, now); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("foreign Runner preference write returned %v", err)
	}
	invalid := preference
	invalid.AuthMode = "invalid"
	if _, err := second.SetOwnedRunnerRuntimePreference(ctx, id, owner, invalid, now); !errors.Is(err, runnerstore.ErrInvalidRuntimePreference) {
		t.Fatalf("invalid combined Runner preference returned %v", err)
	}
	unchanged, ok := first.Runner(id)
	if !ok || unchanged.Runtimes[0].Status == domain.RuntimeStatusDisabled || unchanged.Runtimes[0].AuthMode == domain.RuntimeAuthPersonal {
		t.Fatalf("rejected preference changed runtime: %+v", unchanged.Runtimes)
	}
	configured, err := second.SetOwnedRunnerRuntimePreference(ctx, id, owner, preference, now)
	if err != nil || configured.Runtimes[0].Status != domain.RuntimeStatusDisabled ||
		configured.Runtimes[0].AuthMode != domain.RuntimeAuthPersonal {
		t.Fatalf("owner runtime preference write failed: %+v %v", configured.Runtimes, err)
	}
	proposed.Name, proposed.SessionTokenHash = "Rotated", hashB
	if err := first.RegisterRunner(proposed, true); err != nil {
		t.Fatal(err)
	}
	if _, ok := second.RunnerSessionByHash(hashA); ok {
		t.Fatal("retired digest still authenticates through its durable candidate")
	}
	if _, ok := second.RunnerSessionByHash(hashC); ok {
		t.Fatal("candidate for another session on the same generation authenticated")
	}
	for _, err := range []error{
		second.RunnerHeartbeatForSession(id, original.SessionTokenHash, nil, "stale-version", false, now.Add(time.Second), until),
		second.MarkRunnerOfflineForSession(id, original.SessionTokenHash, now.Add(time.Second)),
		second.DeregisterRunnerForSession(id, original.SessionTokenHash, now.Add(time.Second)),
	} {
		if !errors.Is(err, runnerstore.ErrNotFound) {
			t.Fatalf("a delayed old token changed the replacement registration: %v", err)
		}
	}
	stale := proposed
	stale.SessionTokenHash = hashA
	if err := second.RegisterRunner(stale, true); !errors.Is(err, runnerstore.ErrRegistrationConflict) {
		t.Fatalf("retired digest was activated by a later renewal: %v", err)
	}
	if err := second.MarkRunnerOfflineForSession(id, hashB, now.Add(2*time.Second)); err != nil {
		t.Fatal(err)
	}
	if offline, ok := first.RunnerSessionByHash(hashB); !ok || offline.Status != domain.RunnerStatusOffline {
		t.Fatal("disconnect revoked registration or did not update status")
	}
	version := "1.3.0"
	laterExpiry := until.Add(time.Minute)
	if err := second.RunnerHeartbeatForSession(id, hashB, []domain.RunnerRuntime{{Provider: "codex", Status: domain.RuntimeStatusOnline}}, version, true, now.Add(3*time.Second), laterExpiry); err != nil {
		t.Fatal(err)
	}
	current, ok := first.RunnerSessionByHash(hashB)
	if !ok || current.Name != "Rotated" || current.Status != domain.RunnerStatusOnline || current.RunnerVersion != version ||
		current.Runtimes[0].Status != domain.RuntimeStatusDisabled || current.Runtimes[0].AuthMode != domain.RuntimeAuthPersonal ||
		current.SessionExpiresAt == nil || !current.SessionExpiresAt.Equal(laterExpiry) {
		t.Fatal("auth heartbeat lost server preferences or current expiry")
	}
	first.MarkOfflineRunners(time.Minute, now.Add(5*time.Minute))
	if offline, ok := second.RunnerSessionByHash(hashB); !ok || offline.Status != domain.RunnerStatusOffline {
		t.Fatal("stale-current heartbeat sweep did not retain the session while taking Runner offline")
	}
	if enabled, err := first.RunnerQueueState(ctx, id); err != nil || !enabled {
		t.Fatalf("offline registration lost its work queue: %t %v", enabled, err)
	}
	expired := proposed
	expired.ID, expired.SessionTokenHash = "runner-expired-session", strings.Repeat("d", 64)
	past := now.Add(-time.Second)
	expired.SessionExpiresAt = &past
	if err := first.RegisterRunner(expired, false); err != nil {
		t.Fatal(err)
	}
	if _, ok := second.RunnerSessionByHash(expired.SessionTokenHash); ok {
		t.Fatal("database-expired session authenticated")
	}
	if err := second.RunnerHeartbeatForSession(expired.ID, expired.SessionTokenHash, nil, "expired", false, now, laterExpiry); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("expired session was revived by heartbeat: %v", err)
	}
}

func TestScyllaExecutionRunnerProjectShareRequiresCurrentLiveAuthority(t *testing.T) {
	ctx, _, _, first, second := testExecutionRunners(t)
	owner := runnerAccount(t, first, "shared-runner-owner")
	member := runnerAccount(t, first, "shared-runner-member")
	viewer := runnerAccount(t, first, "shared-runner-viewer")
	other := runnerAccount(t, first, "shared-runner-stranger")
	const runnerID, projectID, foreignID = "runner-project-v3", "runner-project-alpha", "runner-project-other"
	const missingUser = int64(47)
	project := domain.Project{ID: projectID, OwnerID: other, Members: []domain.ProjectMember{
		{UserID: owner, Role: domain.ProjectRoleMaintainer}, {UserID: member, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer},
		{UserID: missingUser, Role: domain.ProjectRoleMember},
	}}
	if err := first.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if err := first.projects.PutProject(domain.Project{ID: foreignID, OwnerID: other}); err != nil {
		t.Fatal(err)
	}
	original := domain.Runner{ID: runnerID, OwnerUserID: owner, SessionTokenHash: strings.Repeat("e", 64)}
	if err := first.RegisterRunner(original, false); err != nil {
		t.Fatal(err)
	}
	if err := first.addRunnerScope(ctx, runnerProjectScope(projectID), 0, runnerID); err != nil {
		t.Fatal(err)
	}
	if second.CanUseRunner(original, projectID, member) || len(second.RunnersForUser(member, projectID)) != 0 {
		t.Fatal("candidate without an authoritative grant gave a project member use")
	}
	if err := second.SetRunnerSharedProjects(runnerID, member, []string{projectID}); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("non-owner changed Runner sharing: %v", err)
	}
	if err := second.SetRunnerSharedProjects(runnerID, owner, []string{foreignID, projectID}); !errors.Is(err, runnerstore.ErrProjectDenied) {
		t.Fatalf("Runner owner shared across unauthorized project: %v", err)
	}
	if err := first.SetRunnerSharedProjects(runnerID, owner, []string{projectID, " " + projectID + " "}); err != nil {
		t.Fatal(err)
	}
	views := second.RunnersForUser(member, projectID)
	if !second.CanUseRunner(original, projectID, member) || !second.CanUseRunner(original, projectID, other) ||
		second.CanUseRunner(original, projectID, viewer) || second.CanUseRunner(original, foreignID, member) || second.CanUseRunner(original, projectID, missingUser) ||
		len(views) != 1 || views[0].ID != runnerID || !views[0].CanUseInProject || views[0].SessionTokenHash != "" || len(views[0].SharedProjectIDs) != 0 {
		t.Fatal("project view allowed an unauthorized role or exposed another user's opaque registry fields")
	}
	if err := second.SetRunnerSharedProjects(runnerID, owner, nil); err != nil {
		t.Fatal(err)
	}
	if candidates, err := first.runnerScopeIDs(ctx, runnerProjectScope(projectID), 0); err != nil || !slices.Contains(candidates, runnerID) {
		t.Fatalf("revoked grant did not retain the exact stale candidate used by this test: %v", err)
	}
	if first.CanUseRunner(original, projectID, member) || len(first.RunnersForUser(member, projectID)) != 0 {
		t.Fatal("revoked grant came back through its stale index")
	}
	if err := second.SetRunnerSharedProjects(runnerID, owner, []string{projectID}); err != nil {
		t.Fatal(err)
	}
	project, _ = second.projects.Project(projectID)
	for i := range project.Members {
		if project.Members[i].UserID == owner {
			project.Members[i].Role = domain.ProjectRoleViewer
		}
	}
	if err := second.projects.PutProject(project); err != nil {
		t.Fatal(err)
	}
	if first.CanUseRunner(original, projectID, member) || len(first.RunnersForUser(member, projectID)) != 0 || !first.CanUseRunner(original, "", owner) {
		t.Fatal("demoted Runner owner could still share, or lost its personal machine")
	}
}

func TestScyllaExecutionRunnerDeregistrationIsDurableAcrossCleanupFailure(t *testing.T) {
	ctx, _, _, first, second := testExecutionRunners(t)
	owner := runnerAccount(t, first, "deregister-runner-owner")
	const id = "runner-revoked-v3"
	digest := strings.Repeat("f", 64)
	now := time.Now().UTC()
	until := now.Add(time.Minute)
	input := domain.Runner{ID: id, OwnerUserID: owner, SessionTokenHash: digest, SessionExpiresAt: &until}
	if err := first.RegisterRunner(input, false); err != nil {
		t.Fatal(err)
	}
	queueFailure := errors.New("isolated queue cleanup interruption")
	first.SetRunnerQueueRevoker(revokeRunnerFixture(func(_ context.Context, id string) error {
		return queueFailure
	}))
	if err := first.DeregisterRunnerForSession(id, digest, now); !errors.Is(err, queueFailure) {
		t.Fatalf("deregistration hid the staged queue cleanup failure: %v", err)
	}
	retired, err := second.readRunner(ctx, id, false)
	if err != nil || retired.state != runnerRegistryRevoked || retired.hash != "" || !retired.cleanupPending {
		t.Fatalf("queue failure rolled back the primary Runner tombstone: %v", err)
	}
	if enabled, err := second.RunnerQueueState(ctx, id); err != nil || enabled {
		t.Fatalf("revoked Runner still eligible for queued work: %t %v", enabled, err)
	}
	if _, ok := second.RunnerSessionByHash(digest); ok {
		t.Fatal("registry-revoked Runner authenticated via old lookup candidate")
	}
	input.SessionTokenHash = strings.Repeat("9", 64)
	if err := second.RegisterRunner(input, false); !errors.Is(err, runnerstore.ErrRegistrationConflict) {
		t.Fatalf("retired Runner ID could be recycled: %v", err)
	}
	called := 0
	second.SetRunnerQueueRevoker(revokeRunnerFixture(func(_ context.Context, obtained string) error {
		if obtained == id {
			called++
		}
		return nil
	}))
	second.MarkOfflineRunners(time.Minute, now.Add(time.Minute))
	second.MarkOfflineRunners(time.Minute, now.Add(2*time.Minute))
	recovered, err := first.readRunner(ctx, id, false)
	if err != nil || called != 1 || recovered.cleanupPending || recovered.state != runnerRegistryRevoked {
		t.Fatalf("new process did not resume the pending revocation exactly once: calls=%d error=%v", called, err)
	}
}

type revokeRunnerFixture func(context.Context, string) error

func (fixture revokeRunnerFixture) ReconcileRevokedRunner(ctx context.Context, id string) error {
	return fixture(ctx, id)
}

func TestScyllaExecutionRunnerConcurrentRegistrationHoldsOneSession(t *testing.T) {
	_, _, _, first, second := testExecutionRunners(t)
	owner := runnerAccount(t, first, "concurrent-runner-owner")
	const id = "runner-concurrent-v3"
	start := make(chan struct{})
	result := make(chan error, 2)
	var operations sync.WaitGroup
	inputs := []domain.Runner{
		{ID: id, Name: "first", OwnerUserID: owner, SessionTokenHash: strings.Repeat("1", 64)},
		{ID: id, Name: "second", OwnerUserID: owner, SessionTokenHash: strings.Repeat("2", 64)},
	}
	for i, registry := range []*RunnersRepo{first, second} {
		operations.Go(func() {
			<-start
			result <- registry.RegisterRunner(inputs[i], false)
		})
	}
	close(start)
	operations.Wait()
	close(result)
	winners := 0
	for err := range result {
		if err == nil {
			winners++
		} else if !errors.Is(err, runnerstore.ErrRegistrationConflict) {
			t.Fatal(err)
		}
	}
	authenticated := 0
	for _, input := range inputs {
		if runner, ok := second.RunnerSessionByHash(input.SessionTokenHash); ok && runner.ID == id {
			authenticated++
		}
	}
	if winners != 1 || authenticated != 1 {
		t.Fatalf("concurrent ID registration established multiple authorities: created=%d authenticated=%d", winners, authenticated)
	}
}
