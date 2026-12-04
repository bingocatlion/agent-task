// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"testing"

	"go.mongodb.org/mongo-driver/v2/bson"
	"mantis.local/mantis/hub/storage"
)

// TestMongoAutoRunnerMayStartWhenPolicyAndBindingAreCurrent exercises the start gate.
func TestMongoAutoRunnerMayStartWhenPolicyAndBindingAreCurrent(t *testing.T) {
	// given
	ref, row, _, task := runnerExecutionFixture()
	const claim = "outbox_auto"
	const policyVersion = int64(5)
	binding := runnerFixtureBinding()
	policy := storage.AutoDispatchPolicy{Project: ref.Project, AgentID: row.Agent,
		BindingID: binding.Value.ID, BindingVersion: binding.Value.Version, Enabled: true}
	row.Value.Automatic = true
	row.Work = &runnerWork{ClaimDigest: digestCredential(claim), Until: claimTime.Add(runnerOutboxLease)}
	encoded, err := bson.Marshal(row)
	if err != nil {
		t.Fatal(err)
	}
	var dispatch bson.M
	if err := bson.Unmarshal(encoded, &dispatch); err != nil {
		t.Fatal(err)
	}
	dispatch["auto_policy_version"] = policyVersion
	replies := runnerAuthorizedReplies(row)
	replies[0] = findTasksReply(runnerDispatchCollection, dispatch)
	replies[4] = reflectMongoValue(bson.M{"_id": keyForProject(ref.ProjectKey), "lease_clock": claimTime, "event_cursor": int64(7),
		"runner_policy": bson.M{"value": policy, "version": policyVersion, "platform": binding.Value.BaseURL}})
	store, _ := mockTaskStore(t, append(replies, findTasksReply(runnerBindingCollection, binding),
		findTasksReply(taskCollection, task), mongoWriteAccepted())...)

	// when
	canStart, err := store.MayStartRunnerDispatch(t.Context(), runnerFixturePlatform, ref, claim)

	// then
	if err != nil || !canStart {
		t.Fatalf("current automatic Runner execution is not permitted: %v (%v)", canStart, err)
	}

	t.Run("changed binding blocks start", func(t *testing.T) {
		changed := binding
		changed.Value.Version++
		peer, commands := mockTaskStore(t, append(replies[:len(replies):len(replies)],
			findTasksReply(runnerBindingCollection, changed), mongoWriteAccepted())...)
		ok, err := peer.MayStartRunnerDispatch(t.Context(), runnerFixturePlatform, ref, claim)
		if err != nil || ok || len(*commands) != 8 || (*commands)[7].CommandName != "commitTransaction" {
			t.Fatalf("a stale binding reached the task start check: %v (%v)", ok, err)
		}
	})
}

// TestMongoAutoRunnerReservesWithPinnedPolicy exercises the full storage reservation.
func TestMongoAutoRunnerReservesWithPinnedPolicy(t *testing.T) {
	// given
	binding := runnerFixtureBinding()
	task := claimFixtureRow("auto-task", "todo")
	job := storage.AutomaticRunnerWork{ProjectKey: claimProject, AgentID: "agent", Target: binding.Value, PolicyVersion: 5}
	policy := storage.AutoDispatchPolicy{Project: job.Project, AgentID: job.AgentID, BindingID: binding.Value.ID,
		BindingVersion: binding.Value.Version, Enabled: true}
	fences := claimFenceReplies()
	fences[3] = reflectMongoValue(bson.M{"_id": keyForProject(job.ProjectKey), "lease_clock": claimTime, "event_cursor": int64(7),
		"runner_policy": bson.M{"value": policy, "version": job.PolicyVersion, "platform": binding.Value.BaseURL}})
	digest := digestCredential("fixture-worker")
	reply := findTasksReply(credentialCollection, bson.M{"_id": credentialID{Tenant: job.Tenant, Digest: digest}})
	ok := mongoWriteAccepted()
	replies := append([]bson.D{reply}, fences...)
	replies = append(replies, findTasksReply(runnerBindingCollection, binding), findTasksReply(runnerDispatchCollection),
		findTasksReply(taskCollection), findTasksReply(taskCollection, task), findTasksReply(dependencyCollection),
		findTasksReply(taskCollection, task), ok, ok, ok, ok, ok)
	store, seen := mockTaskStore(t, replies...)

	// when
	ref, err := store.ReserveAutomaticRunnerDispatch(t.Context(), job)

	// then
	if err != nil || !validRunnerRef(ref) || ref.ProjectKey != job.ProjectKey {
		t.Fatalf("automatic reservation did not return a stable project request: %+v (%v)", ref, err)
	}
	if len(*seen) != 17 {
		t.Fatalf("expected 17 commands in the reservation, got %d", len(*seen))
	}
	row := handoffReceiptFromInsert[runnerDispatch](t, (*seen)[15].Command)
	if row.ID != runnerRefID(ref) || !row.Value.Automatic || row.AutoPolicyVersion != job.PolicyVersion ||
		row.CredentialDigest != digest || row.Value.Target == nil || *row.Value.Target != job.Target ||
		(*seen)[12].Command.Lookup("txnNumber").AsInt64() != (*seen)[15].Command.Lookup("txnNumber").AsInt64() ||
		(*seen)[16].CommandName != "commitTransaction" {
		t.Fatal("automatic reservation did not pin the policy, target, Agent and outbox in its transaction")
	}

	t.Run("pending work prevents another reservation", func(t *testing.T) {
		replies := append(replies[:7:7], findTasksReply(runnerDispatchCollection, row), mongoWriteAccepted())
		peer, commands := mockTaskStore(t, replies...)
		result, err := peer.ReserveAutomaticRunnerDispatch(t.Context(), job)
		if err != nil || result.RequestID != "" || len(*commands) != 9 || (*commands)[8].CommandName != "commitTransaction" {
			t.Fatalf("a second reservation attempted to claim a task: %+v (%v)", result, err)
		}
	})
	t.Run("revoked Worker cannot reserve", func(t *testing.T) {
		peer, commands := mockTaskStore(t, findTasksReply(credentialCollection))
		result, err := peer.ReserveAutomaticRunnerDispatch(t.Context(), job)
		if err != nil || result.RequestID != "" || len(*commands) != 2 || (*commands)[1].CommandName != "commitTransaction" {
			t.Fatalf("a revoked Worker reached task selection: %+v (%v)", result, err)
		}
	})
}

func TestMongoAutoRunnerDisableInvalidatesPolicyGeneration(t *testing.T) {
	binding := runnerFixtureBinding()
	current := runnerAutoPolicy{Value: storage.AutoDispatchPolicy{Project: claimProject.Project, AgentID: "agent",
		BindingID: binding.Value.ID, BindingVersion: binding.Value.Version, Enabled: true}, Platform: binding.Value.BaseURL, Version: 5}
	fences := ownerReviewFence()
	fences[2] = reflectMongoValue(bson.M{"_id": keyForProject(claimProject), "lease_clock": claimTime, "event_cursor": int64(7),
		"runner_policy": current})
	ok := mongoWriteAccepted()
	store, commands := mockTaskStore(t, append(fences, ok, ok, ok, ok)...)

	next, err := store.PutRunnerAutoPolicy(t.Context(), claimProject, "fixture-owner", storage.AutoDispatchPolicy{})
	if err != nil || next.Enabled || next.BindingID != current.Value.BindingID || len(*commands) != 7 {
		t.Fatalf("the Owner could not disable the current policy: %+v (%v)", next, err)
	}
	updated := mongoUpdateFields(t, (*commands)[3].Command).Lookup("$set", "runner_policy")
	if updated.Document().Lookup("version").AsInt64() != current.Version+1 ||
		(*commands)[5].Command.Lookup("insert").StringValue() != eventCollection ||
		(*commands)[5].Command.Lookup("txnNumber").AsInt64() != (*commands)[3].Command.Lookup("txnNumber").AsInt64() ||
		(*commands)[6].CommandName != "commitTransaction" {
		t.Fatal("the disabling policy generation and event were not published together")
	}
}

func TestMongoAutoRunnerDiscoverySkipsStaleBindingAndSelectsCurrentProject(t *testing.T) {
	binding := runnerFixtureBinding()
	current := projectState{ID: keyForProject(claimProject), RunnerPolicy: &runnerAutoPolicy{
		Value: storage.AutoDispatchPolicy{Project: claimProject.Project, AgentID: "agent", BindingID: binding.Value.ID,
			BindingVersion: binding.Value.Version, Enabled: true}, Version: 6, Platform: binding.Value.BaseURL,
	}}
	stale := current
	stale.ID.Project = "alpha"
	old := *current.RunnerPolicy
	old.Value.Project, old.Value.BindingVersion = stale.ID.Project, 1
	stale.RunnerPolicy = &old
	changed := binding
	changed.ID.Scope = stale.ID
	changed.Value.Project = stale.ID.Project
	changed.Value.Version = 2
	credential := credentialID{Tenant: claimProject.Tenant, Digest: digestCredential("fixture-worker")}
	store, commands := mockTaskStore(t, findTasksReply(projectCollection, stale, current),
		findTasksReply(runnerBindingCollection, changed), findTasksReply(runnerBindingCollection, binding),
		findTasksReply(runnerDispatchCollection), findTasksReply(taskCollection, claimFixtureRow("task-a", "todo")),
		findTasksReply(credentialCollection, bson.M{"_id": credential}),
		findTasksReply(credentialCollection, bson.M{"actor": "agent", "project": current.ID.Project, "channel": "both"}),
		findTasksReply(agentCollection, bson.M{"name": "Worker"}), findTasksReply(grantCollection, bson.M{"scope": "write"}))

	jobs, err := store.AutomaticRunnerWork(t.Context(), claimProject.Tenant, binding.Value.BaseURL, "a")
	expected := storage.AutomaticRunnerWork{ProjectKey: claimProject, Target: binding.Value, AgentID: "agent", PolicyVersion: 6}
	if err != nil || len(jobs) != 1 || jobs[0] != expected || len(*commands) != 9 {
		t.Fatalf("discovery did not skip stale metadata and keep current work: %+v (%v)", jobs, err)
	}
	query := (*commands)[0].Command.Lookup("filter").Document()
	if query.Lookup("_id.tenant").StringValue() != claimProject.Tenant || query.Lookup("_id.project", "$gt").StringValue() != "a" ||
		(*commands)[0].Command.Lookup("sort", "_id.project").AsInt64() != 1 {
		t.Fatal("discovery must remain in the requested tenant and scan past the cursor")
	}
}
