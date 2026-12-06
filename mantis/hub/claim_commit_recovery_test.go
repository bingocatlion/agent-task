// SPDX-License-Identifier: GPL-3.0-only
package hub

import "testing"

func TestSQLiteClaim_ReconcilesOnlyTheOriginalResultAfterCommitReplyLoss(t *testing.T) {
	t.Run("queue and exact claims preserve one lease", func(t *testing.T) {
		for _, exact := range []bool{false, true} {
			name := "queue"
			if exact {
				name = "exact"
			}
			t.Run(name, func(t *testing.T) {
				ctx := t.Context()
				writer, peer, owner, actor, _, pending := prepareSQLiteTaskPair(t)
				lost := withSQLiteCommitFault(t, writer, 0, true, func() {})
				cmd := func(store *Store, change bool) (*Claim, error) {
					if exact {
						in := ClaimTaskInput{Project: actor.Project, TaskID: pending, RequestID: "claim-once"}
						if change {
							in.TaskID = "different"
						}
						return store.ClaimTask(ctx, actor, in)
					}
					in := ClaimInput{Project: actor.Project, RequestID: "claim-once"}
					if change {
						in.Labels = []string{"different"}
					}
					return store.ClaimNext(ctx, actor, in)
				}
				got, err := cmd(lost, false)
				replay, replayErr := cmd(peer, false)
				if err != nil || got == nil || got.ID != pending || got.Token == "" {
					t.Errorf("lost commit reply must recover the original claim: %v", err)
				} else if replayErr != nil || replay == nil || got.Token != replay.Token || got.LeaseGeneration != replay.LeaseGeneration {
					t.Errorf("explicit replay must have the same token and generation: %v", replayErr)
				}
				if changed, err := cmd(peer, true); PublicFault(err).Code != "CONFLICT" || changed != nil {
					t.Errorf("changed parameters must reject the original key: %v", err)
				}
				task, err := peer.GetTask(ctx, owner, actor.Project, pending)
				if err != nil || task.Attempt != 1 {
					t.Fatalf("expected exactly one attempt for the original task: %v", err)
				}
				countOwnerProvisioningEvents(t, writer, "task_claimed", 2)
			})
		}
	})

	t.Run("empty claim survives new work", func(t *testing.T) {
		ctx := t.Context()
		writer, peer, owner, actor, _, _ := prepareSQLiteTaskPair(t)
		lost := withSQLiteCommitFault(t, writer, 0, true, func() {
			if _, err := peer.CreateTasks(ctx, owner, CreateTasksInput{Project: actor.Project, RequestID: "new-labeled",
				Tasks: []BatchTaskDraft{{Ref: "labeled", TaskDraft: TaskDraft{Title: "New work", Labels: []string{"new"}}}}}); err != nil {
				t.Fatal(err)
			}
		})
		in := ClaimInput{Project: actor.Project, Labels: []string{"new"}, RequestID: "filtered"}
		if got, err := lost.ClaimNext(ctx, actor, in); err != nil || got != nil {
			t.Errorf("original empty result must stay empty: %v", err)
		}
		if replay, err := peer.ClaimNext(ctx, actor, in); err != nil || replay != nil {
			t.Errorf("explicit replay of an empty result changed: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "task_claimed", 1)
	})

	t.Run("released lease stays unavailable", func(t *testing.T) {
		ctx := t.Context()
		writer, peer, _, actor, _, pending := prepareSQLiteTaskPair(t)
		in := ClaimInput{Project: actor.Project, RequestID: "release-before-readback"}
		lost := withSQLiteCommitFault(t, writer, 0, true, func() {
			original, err := peer.ClaimNext(ctx, actor, in)
			if err != nil || original == nil || original.ID != pending {
				t.Fatalf("peer could not replay the committed claim: %v", err)
			}
			_, err = peer.ReleaseTask(ctx, actor, ReleaseTaskInput{Project: actor.Project, TaskID: pending,
				ClaimToken: original.Token, LeaseGeneration: original.LeaseGeneration, RequestID: "release-before-recovery",
				Reason: "Return the task to another worker"})
			if err != nil {
				t.Fatal(err)
			}
		})
		if got, err := lost.ClaimNext(ctx, actor, in); PublicFault(err).Code != "LEASE_LOST" || got != nil {
			t.Errorf("readback returned the released lease: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "task_claimed", 2)
	})

	t.Run("rollback never claims during readback", func(t *testing.T) {
		ctx := t.Context()
		writer, peer, owner, actor, _, pending := prepareSQLiteTaskPair(t)
		in := ClaimTaskInput{Project: actor.Project, TaskID: pending, RequestID: "rolled-back-claim"}
		lost := withSQLiteCommitFault(t, writer, 0, false, func() {})
		if got, err := lost.ClaimTask(ctx, actor, in); PublicFault(err).Code != "COMMIT_UNKNOWN" || got != nil {
			t.Errorf("rolled-back claim outcome should stay uncertain: %v", err)
		}
		current, err := peer.GetTask(ctx, owner, actor.Project, pending)
		if err != nil || current.Status != "todo" || current.Attempt != 0 {
			t.Fatalf("readback claimed uncommitted work: %v", err)
		}
		got, err := peer.ClaimTask(ctx, actor, in)
		if err != nil || got == nil || got.ID != pending || got.Attempt != 1 {
			t.Fatalf("explicit retry must claim once: %v", err)
		}
		countOwnerProvisioningEvents(t, writer, "task_claimed", 2)
	})
}
