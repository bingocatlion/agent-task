// SPDX-License-Identifier: GPL-3.0-only

package mongodb

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/runnerstore"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
)

func TestMongoRunnerRegistrySessionOwnershipAndExpiry(t *testing.T) {
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	var registry runnerstore.Registry = store
	now := time.Now().UTC().Truncate(time.Millisecond)
	expires := now.Add(time.Hour)
	const oldToken = "fixture-first-runner-session"
	const newToken = "fixture-rotated-runner-session"
	owned := domain.Runner{
		ID: "personal-runner", Name: "first registration", OwnerUserID: 41, Status: domain.RunnerStatusOnline,
		CreatedAt: now.Add(-time.Hour), LastSeenAt: &now, SessionTokenHash: mongoRunnerSessionHash(oldToken), SessionExpiresAt: &expires,
	}
	if err := registry.RegisterRunner(owned, false); err != nil {
		t.Fatal(err)
	}
	registered, ok := registry.Runner(owned.ID)
	if !ok || registered.Status != domain.RunnerStatusOnline || registered.OwnerUserID != owned.OwnerUserID ||
		!registered.CreatedAt.Equal(owned.CreatedAt) || registered.LastSeenAt == nil || !registered.LastSeenAt.Equal(now) ||
		registered.SessionExpiresAt == nil || !registered.SessionExpiresAt.Equal(expires) {
		t.Fatal("registered runner lost its identity, online status, or timestamps")
	}
	if authenticated, ok := registry.RunnerSessionByHash(owned.SessionTokenHash); !ok || authenticated.ID != owned.ID {
		t.Fatal("fresh runner session did not resolve to its registration")
	}
	var stored bson.Raw
	if err := db.Collection(runnerRegistryEntries).FindOne(ctx, idFilter(owned.ID)).Decode(&stored); err != nil {
		t.Fatal(err)
	}
	if hash, ok := stored.Lookup("session_token_hash").StringValueOK(); !ok || hash != owned.SessionTokenHash || bytes.Contains(stored, []byte(oldToken)) {
		t.Fatal("registration did not persist the credential in hash-only form")
	}
	if _, ok := registry.RunnerSessionByHash(oldToken); ok {
		t.Fatal("plaintext credential was accepted as a session hash")
	}
	duplicate := owned
	duplicate.ID = "duplicate-runner-session"
	duplicate.OwnerUserID = 42
	if err := registry.RegisterRunner(duplicate, false); !errors.Is(err, runnerstore.ErrRegistrationConflict) {
		t.Fatalf("duplicate session hash did not cause a registration conflict: %v", err)
	}
	if _, ok := registry.Runner(duplicate.ID); ok {
		t.Fatal("duplicate session hash partially persisted a registration")
	}
	invalid := duplicate
	invalid.SessionTokenHash = oldToken
	if err := registry.RegisterRunner(invalid, false); err == nil {
		t.Fatal("registry accepted a plaintext credential as a session hash")
	}

	rotation := owned
	rotation.Name = "renewed registration"
	rotation.SessionTokenHash = mongoRunnerSessionHash(newToken)
	rotation.CreatedAt = now
	for _, owner := range []int64{42, 0} {
		attempt := rotation
		attempt.OwnerUserID = owner
		if err := registry.RegisterRunner(attempt, true); !errors.Is(err, runnerstore.ErrNotFound) {
			t.Fatalf("unexpected result for cross-owner renewal as user %d: %v", owner, err)
		}
	}
	if stillOwned, ok := registry.RunnerSessionByHash(owned.SessionTokenHash); !ok || stillOwned.Name != owned.Name {
		t.Fatal("a failed renewal modified the original owner registration")
	}
	if err := registry.RegisterRunner(rotation, true); err != nil {
		t.Fatal(err)
	}
	if _, ok := registry.RunnerSessionByHash(owned.SessionTokenHash); ok {
		t.Fatal("old session still authenticated after rotation")
	}
	if current, ok := registry.RunnerSessionByHash(rotation.SessionTokenHash); !ok || current.Name != rotation.Name ||
		current.OwnerUserID != owned.OwnerUserID || !current.CreatedAt.Equal(owned.CreatedAt) {
		t.Fatal("same-owner rotation changed identity or creation time")
	}

	legacy := domain.Runner{ID: "ownerless-legacy", SessionTokenHash: mongoRunnerSessionHash("fixture-legacy-session")}
	if err := registry.RegisterRunner(legacy, false); err != nil {
		t.Fatal(err)
	}
	if current, ok := registry.RunnerSessionByHash(legacy.SessionTokenHash); !ok || current.OwnerUserID != 0 || current.SessionExpiresAt != nil {
		t.Fatal("legacy session without a deadline was not accepted")
	}
	ownerClaim := legacy
	ownerClaim.OwnerUserID = owned.OwnerUserID
	ownerClaim.SessionTokenHash = owned.SessionTokenHash
	if err := registry.RegisterRunner(ownerClaim, true); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("owned renewal over a bootstrap registration returned %v", err)
	}
	if current, ok := registry.RunnerSessionByHash(legacy.SessionTokenHash); !ok || current.OwnerUserID != 0 {
		t.Fatal("ownerless registration was modified by an owned renewal")
	}

	expiredAt := now.Add(-time.Minute)
	expired := domain.Runner{ID: "expired-runner", SessionTokenHash: mongoRunnerSessionHash("fixture-expired-session"), SessionExpiresAt: &expiredAt}
	if err := registry.RegisterRunner(expired, false); err != nil {
		t.Fatal(err)
	}
	if _, ok := registry.RunnerSessionByHash(expired.SessionTokenHash); ok {
		t.Fatal("expired credential was accepted")
	}
	for _, id := range []string{"legacy-inert-one", "legacy-inert-two"} {
		if err := registry.RegisterRunner(domain.Runner{ID: id}, false); err != nil {
			t.Fatal("store legacy row without a session:", err)
		}
	}
	if _, ok := registry.RunnerSessionByHash(""); ok {
		t.Fatal("a blank session matched an inert legacy registration")
	}
}

func TestMongoRunnerRegistryHeartbeatPreferencesAndPresence(t *testing.T) {
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	now := time.Now().UTC().Truncate(time.Millisecond)
	firstSeen := now.Add(-time.Minute)
	created := now.Add(-time.Hour)
	expires := now.Add(time.Hour)
	runner := domain.Runner{
		ID: "runner-presence", OwnerUserID: 53, Status: domain.RunnerStatusOnline, RunnerVersion: "1.0.0",
		CreatedAt: created, LastSeenAt: &firstSeen, SessionTokenHash: mongoRunnerSessionHash("fixture-presence-session"),
		SessionExpiresAt: &expires, Runtimes: []domain.RunnerRuntime{
			{Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal},
		},
	}
	if err := store.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	// Seed the existing owner configuration that a machine-plane update must preserve.
	if result, err := db.Collection(runnerRegistryEntries).UpdateOne(ctx, idFilter(runner.ID), bson.M{"$set": bson.M{
		"run_limit": 7, "allow_privileged_sandbox": true, "shared_project_ids": []string{"fixture-project"},
		"login_models": map[string][]domain.CLIModel{"codex": {{ID: "fixture-model"}}},
	}}); err != nil || result.MatchedCount != 1 {
		t.Fatalf("seed owner preferences: %v", err)
	}
	preference := runnerstore.RuntimePreference{Provider: "codex", Status: domain.RuntimeStatusDisabled, AuthMode: domain.RuntimeAuthPersonal}
	if _, err := store.SetOwnedRunnerRuntimePreference(ctx, runner.ID, runner.OwnerUserID+1, preference, now); !errors.Is(err, runnerstore.ErrShareForbidden) {
		t.Fatalf("foreign owner changed preference: %v", err)
	}
	invalid := preference
	invalid.AuthMode = "invalid"
	if _, err := store.SetOwnedRunnerRuntimePreference(ctx, runner.ID, runner.OwnerUserID, invalid, now); !errors.Is(err, runnerstore.ErrInvalidRuntimePreference) {
		t.Fatalf("accepted invalid combined preferences: %v", err)
	}
	before, ok := store.Runner(runner.ID)
	if !ok || before.Runtimes[0].Status != domain.RuntimeStatusOnline || before.Runtimes[0].AuthMode != domain.RuntimeAuthLocal {
		t.Fatalf("rejected update changed runtime: %+v", before.Runtimes)
	}
	if _, err := store.SetOwnedRunnerRuntimePreference(ctx, runner.ID, runner.OwnerUserID, preference, now); err != nil {
		t.Fatal(err)
	}
	heartbeatRuntimes := []domain.RunnerRuntime{{
		Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal, Version: "2.0.0",
	}}
	checkRegistration := func(at time.Time, status string) {
		t.Helper()
		current, ok := store.RunnerSessionByHash(runner.SessionTokenHash)
		if !ok || current.Status != status || current.OwnerUserID != runner.OwnerUserID || !current.CreatedAt.Equal(created) ||
			current.LastSeenAt == nil || !current.LastSeenAt.Equal(at) || current.SessionExpiresAt == nil ||
			!current.SessionExpiresAt.Equal(expires) || current.RunLimit != 7 || !current.AllowPrivilegedSandbox ||
			!slices.Equal(current.SharedProjectIDs, []string{"fixture-project"}) || len(current.LoginModels["codex"]) != 1 ||
			current.LoginModels["codex"][0].ID != "fixture-model" {
			t.Fatal("presence update changed the identity, session, or owner preferences")
		}
		if len(current.Runtimes) != 1 || current.Runtimes[0].Status != domain.RuntimeStatusDisabled ||
			current.Runtimes[0].AuthMode != domain.RuntimeAuthPersonal {
			t.Fatal("machine runtime report overrode server-managed preferences")
		}
	}
	checkRegistration(firstSeen, domain.RunnerStatusOnline)
	store.MarkOfflineRunners(time.Minute, now)
	checkRegistration(firstSeen, domain.RunnerStatusOnline)
	store.MarkOfflineRunners(time.Minute, now.Add(time.Millisecond))
	checkRegistration(firstSeen, domain.RunnerStatusOffline)
	expires = now.Add(2 * time.Hour)
	if err := store.RunnerHeartbeat(runner.ID, heartbeatRuntimes, " 2.0.0 ", true, now, expires); err != nil {
		t.Fatal(err)
	}
	checkRegistration(now, domain.RunnerStatusOnline)
	if current, ok := store.Runner(runner.ID); !ok || !current.NativeSandboxAvailable ||
		current.RunnerVersion != "2.0.0" || current.Runtimes[0].Version != "2.0.0" {
		t.Fatal("heartbeat failed to save runtime inventory and daemon capabilities")
	}
	if err := store.MarkRunnerOffline(runner.ID, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	checkRegistration(now, domain.RunnerStatusOffline)
	restoredAt := now.Add(2 * time.Second)
	if err := store.RunnerHeartbeat(runner.ID, heartbeatRuntimes, "", true, restoredAt, expires); err != nil {
		t.Fatal(err)
	}
	checkRegistration(restoredAt, domain.RunnerStatusOnline)
	if current, ok := store.Runner(runner.ID); !ok || current.RunnerVersion != "2.0.0" {
		t.Fatal("empty heartbeat version cleared the recorded version")
	}
}

func TestMongoRunnerRegistryHeartbeatWritesOnceAndRechecksChangedPreferences(t *testing.T) {
	for _, scenario := range []string{"uncontended", "preference-changed", "revoked"} {
		t.Run(scenario, func(t *testing.T) {
			var heartbeatWrites atomic.Int32
			var transactionalHeartbeat atomic.Bool
			beforeWrite, proceed := make(chan struct{}), make(chan struct{})
			defer close(proceed)
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, ev *event.CommandStartedEvent) {
				if ev.CommandName != "update" || ev.Command.Lookup("update").StringValue() != runnerRegistryEntries {
					return
				}
				updates, err := ev.Command.Lookup("updates").Array().Values()
				if err != nil || len(updates) != 1 {
					return
				}
				update, ok := updates[0].Document().Lookup("u").DocumentOK()
				if !ok {
					return
				}
				set, ok := update.Lookup("$set").DocumentOK()
				if !ok || set.Lookup("session_expires_at_ns").Type == 0 {
					return
				}
				if _, err := ev.Command.LookupErr("autocommit"); err == nil {
					transactionalHeartbeat.Store(true)
				}
				concern, _ := ev.Command.Lookup("writeConcern").DocumentOK()
				if w, _ := concern.Lookup("w").StringValueOK(); w != "majority" {
					t.Error("heartbeat write did not use majority write concern")
				}
				if heartbeatWrites.Add(1) == 1 && scenario != "uncontended" {
					close(beforeWrite)
					select {
					case <-proceed:
					case <-ctx.Done():
					}
				}
			}}
			ctx, store, _ := newMongoRunnerTaskFixture(t, monitor)
			now := time.Now().UTC()
			runner := domain.Runner{ID: "registry-heartbeat-race", OwnerUserID: 53, Status: domain.RunnerStatusOnline,
				Runtimes: []domain.RunnerRuntime{{Provider: "codex", Status: domain.RuntimeStatusOnline, AuthMode: domain.RuntimeAuthLocal}}}
			if err := store.RegisterRunner(runner, false); err != nil {
				t.Fatal(err)
			}
			result := make(chan error, 1)
			go func() {
				result <- store.RunnerHeartbeat(runner.ID, runner.Runtimes, "2.0.0", true, now, now.Add(time.Hour))
			}()
			switch scenario {
			case "preference-changed":
				waitForFixedDispatchResult(t, beforeWrite)
				pref := runnerstore.RuntimePreference{Provider: "codex", Status: domain.RuntimeStatusDisabled, AuthMode: domain.RuntimeAuthPersonal}
				if _, err := store.SetOwnedRunnerRuntimePreference(ctx, runner.ID, runner.OwnerUserID, pref, now); err != nil {
					t.Fatal(err)
				}
				proceed <- struct{}{}
			case "revoked":
				waitForFixedDispatchResult(t, beforeWrite)
				if err := store.DeregisterRunner(runner.ID, now); err != nil {
					t.Fatal(err)
				}
				proceed <- struct{}{}
			}
			err := waitForFixedDispatchResult(t, result)
			if transactionalHeartbeat.Load() {
				t.Fatal("heartbeat held a transaction open on the Runner row")
			}
			current, found := store.Runner(runner.ID)
			switch scenario {
			case "uncontended":
				if err != nil || !found || heartbeatWrites.Load() != 1 || current.RunnerVersion != "2.0.0" {
					t.Fatalf("heartbeat did not publish once: found=%t writes=%d err=%v", found, heartbeatWrites.Load(), err)
				}
			case "preference-changed":
				if err != nil || !found || heartbeatWrites.Load() != 2 || len(current.Runtimes) != 1 ||
					current.Runtimes[0].Status != domain.RuntimeStatusDisabled || current.Runtimes[0].AuthMode != domain.RuntimeAuthPersonal {
					t.Fatalf("heartbeat did not preserve the concurrent runtime preference: found=%t writes=%d err=%v", found, heartbeatWrites.Load(), err)
				}
			case "revoked":
				if !errors.Is(err, runnerstore.ErrNotFound) || found || heartbeatWrites.Load() != 1 {
					t.Fatalf("revoked Runner was refreshed: found=%t writes=%d err=%v", found, heartbeatWrites.Load(), err)
				}
			}
		})
	}
}

func TestMongoRunnerRegistryRevokesSessionAndResumesQueuedCleanup(t *testing.T) {
	ctx, store, db := newMongoRunnerTaskFixture(t, nil)
	now := time.Now().UTC().Truncate(time.Millisecond)
	const runnerID = "runner-deregister"
	const runID = "runner-deregister-run"
	const taskID = "runner-deregister-large-queued"
	const skillID = "deregister-fixture-skill"
	runner := domain.Runner{
		ID: runnerID, OwnerUserID: 73, Status: domain.RunnerStatusOnline,
		SessionTokenHash: mongoRunnerSessionHash("fixture-revocable-runner-session"),
	}
	if err := store.RegisterRunner(runner, false); err != nil {
		t.Fatal(err)
	}
	mustPutMongoRunnerTask(t, store, domain.RunnerTask{
		ID: "runner-deregister-active", RunnerID: runnerID, Provider: "codex", RunID: runID,
		Invocation: mongoRunnerInvocation(runID),
	})
	active := mustClaimMongoRunnerTask(t, store, runnerID, "codex", "runner-deregister-active", now)
	if err := store.StartRunnerTask(active.ID, runnerID, active.Attempt, now); err != nil {
		t.Fatal(err)
	}
	invocation := mongoRunnerInvocation(runID)
	skillBytes := transferBytes(2 << 20)
	invocation.Assets = domain.AgentAssetBundle{
		Skills: []domain.SkillDefinition{{ID: skillID, Name: "fixture skill"}},
		SkillFiles: map[string]map[string][]byte{
			skillID: {"fixtures/body.bin": skillBytes},
		},
	}
	mustPutMongoRunnerTask(t, store, domain.RunnerTask{
		ID: taskID, RunnerID: runnerID, Provider: "codex", RunID: runID, Invocation: invocation,
	})
	mustPutMongoRunnerTask(t, store, domain.RunnerTask{ID: "independent-queue-entry", Provider: "codex", RunID: runID})
	var queued runnerTaskDoc
	if err := db.Collection(runnerTasks).FindOne(ctx, idFilter(taskID)).Decode(&queued); err != nil {
		t.Fatal(err)
	}
	if queued.Payload.Parts < 2 {
		t.Fatal("deregistration fixture requires a staged, multi-part queue payload")
	}
	parts := db.Collection(runnerTaskPayloads)
	partKey := idFilter(runnerTaskPayloadKey{PayloadID: queued.Payload.ID, Part: 0})
	var missing runnerTaskPayloadPart
	if err := parts.FindOneAndDelete(ctx, partKey).Decode(&missing); err != nil {
		t.Fatal("inject temporary queue payload loss:", err)
	}
	revokedAt := now.Add(time.Second)
	if err := store.DeregisterRunner(runnerID, revokedAt); err == nil {
		t.Fatal("deregistration reported successful cleanup while the queue payload was unavailable")
	}
	if _, ok := store.RunnerSessionByHash(runner.SessionTokenHash); ok {
		t.Fatal("queue cleanup failure rolled back session revocation")
	}
	if _, ok := store.Runner(runnerID); ok {
		t.Fatal("revoked runner remained visible during queued cleanup")
	}
	registrations := db.Collection(runnerRegistryEntries)
	revoked := append(idFilter(runnerID), bson.E{Key: "revoked_at_ns", Value: revokedAt.UnixNano()})
	requireCount(t, ctx, registrations, append(revoked, bson.E{Key: "cleanup_pending", Value: true}), 1)
	requireCount(t, ctx, registrations, append(revoked, bson.E{Key: "session_token_hash", Value: bson.M{"$exists": true}}), 0)
	if _, found, err := store.ClaimRunnerTask(runnerID, []string{"codex"}, now.Add(2*time.Second), time.Minute, true); err != nil || found {
		t.Fatalf("revoked runner could claim queued work: found=%v error=%v", found, err)
	}
	if err := store.PutRunnerTask(domain.RunnerTask{ID: "new-pinned-task", RunnerID: runnerID, Provider: "codex"}); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("enqueue to revoked runner returned %v", err)
	}
	if err := store.RegisterRunner(runner, true); !errors.Is(err, runnerstore.ErrNotFound) {
		t.Fatalf("revoked identity could renew its session: %v", err)
	}
	if err := store.RegisterRunner(runner, false); !errors.Is(err, runnerstore.ErrRegistrationConflict) {
		t.Fatalf("revoked identity could be registered anew: %v", err)
	}
	if current, ok := store.RunnerTaskControl(active.ID); !ok || current.Status != domain.RunnerTaskRunning ||
		current.LeaseOwner != runnerID || current.Attempt != active.Attempt || current.LeaseUntil == nil ||
		!current.LeaseUntil.Equal(*active.LeaseUntil) || current.DesiredState != "" {
		t.Fatal("deregistration changed the running task or its active lease")
	}
	if _, err := parts.InsertOne(ctx, missing); err != nil {
		t.Fatal("restore queue payload:", err)
	}
	// Simulate the periodic worker after opening a new store instance.
	reopened, err := OpenRunnersRepo(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	recoveredAt := now.Add(3 * time.Second)
	if _, err := reopened.ExpireRunnerTasks(recoveredAt); err != nil {
		t.Fatal("resume cleanup after restoring the payload:", err)
	}
	saved, ok := reopened.RunnerTask(taskID)
	if !ok || saved.Status != domain.RunnerTaskCanceled || saved.CompletedAt == nil {
		t.Fatal("durable recovery did not cancel the queued task")
	}
	mustSeeTerminalMongoRunnerTask(t, saved, revokedAt)
	if !bytes.Equal(saved.Invocation.Assets.SkillFiles[skillID]["fixtures/body.bin"], skillBytes) {
		t.Fatal("queued cancellation lost the non-secret skill payload")
	}
	requireCount(t, ctx, parts, runnerPayloadFilter(queued.Payload.ID), 0)
	requireCount(t, ctx, registrations, append(revoked, bson.E{Key: "cleanup_pending", Value: true}), 0)
	requireCount(t, ctx, registrations, revoked, 1)
	if _, ok := reopened.RunnerSessionByHash(runner.SessionTokenHash); ok {
		t.Fatal("cleanup recovery reactivated a revoked session")
	}
	if other, ok := reopened.RunnerTaskControl("independent-queue-entry"); !ok || other.Status != domain.RunnerTaskQueued {
		t.Fatal("runner-specific cleanup changed unrelated queued work")
	}
	if err := reopened.CompleteRunnerTask(active.ID, runnerID, active.Attempt, domain.RunnerTaskSuccess, nil,
		"previously authenticated work completed", "", nil, nil, recoveredAt); err != nil {
		t.Fatal("deregistration invalidated the previously issued task lease:", err)
	}
}

func mongoRunnerSessionHash(token string) string {
	digest := sha256.Sum256([]byte(token))
	return hex.EncodeToString(digest[:])
}
