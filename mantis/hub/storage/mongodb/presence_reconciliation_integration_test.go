//go:build mongodb_integration

// SPDX-License-Identifier: GPL-3.0-only
package mongodb

import (
	"context"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyMongoPresenceReadback(t *testing.T, writer, peer *Store) {
	t.Helper()
	t.Run("original confirmation preserves a subsequent machine and model", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "presence-current")
		credential := createReconciliationAgent(t, writer, key, "presence-current-agent")
		in := storage.IdentityPresenceCommand{RequestID: "presence-first",
			RuntimePresence: storage.RuntimePresence{Machine: "original-machine", Model: "original-model"}}
		report := func(s *Store) (storage.IdentityPresenceReceipt, error) {
			return s.ReportRuntimeIdentityPresence(ctx, key, credential, in)
		}
		before := mongoPlanControlCursor(t, peer, key)
		stop := rejectPlanControlCommit(t, writer)
		_, err := report(writer)
		stop()
		assertClaimFault(t, err, "COMMIT_UNKNOWN")
		assertMongoPresence(t, peer, key, "", "")
		newer := storage.IdentityPresenceCommand{RequestID: "presence-next",
			RuntimePresence: storage.RuntimePresence{Machine: "updated-machine", Model: "updated-model"}}
		original := recoverMongoWorkerResult(t, writer, peer, "Agent presence", report, func(storage.IdentityPresenceReceipt) {
			if _, err := peer.ReportRuntimeIdentityPresence(ctx, key, credential, newer); err != nil {
				t.Fatal(err)
			}
		})
		if original.RequestID != in.RequestID || original.Machine != in.Machine || original.Model != in.Model || original.Reported.IsZero() {
			t.Fatalf("did not recover the original presence response: %+v", original)
		}
		verifyMongoReceiptWhileLocked(t, writer, peer, key, original, func(ctx context.Context, changed bool) (storage.IdentityPresenceReceipt, error) {
			replay := in
			if changed {
				replay.Model = "conflicting-model"
			}
			return peer.ReportRuntimeIdentityPresence(ctx, key, credential, replay)
		})
		in.Model = "conflicting-model"
		_, err = report(peer)
		assertClaimFault(t, err, "CONFLICT")
		assertMongoPresence(t, peer, key, newer.Machine, newer.Model)
		assertMongoWorkerEventDelta(t, peer, key, before, 0)
	})

	t.Run("presence recovery rechecks the original Agent credential", func(t *testing.T) {
		ctx := t.Context()
		key := reconciliationProject(t, writer, "presence-revoked")
		const agent = "presence-revoked-agent"
		credential := createReconciliationAgent(t, writer, key, agent)
		in := storage.IdentityPresenceCommand{RequestID: "presence-before-revocation", RuntimePresence: storage.RuntimePresence{Machine: "machine"}}
		monitored, stop := losePlanControlCommitReply(t, writer, func() {
			if _, err := peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{
				Tenant: key.Tenant, Project: key.Project, AgentID: agent, OwnerCredential: reconciliationOwner,
				NewCredential: "presence-fixture-replacement", Lifetime: time.Hour,
			}); err != nil {
				t.Fatal(err)
			}
		})
		out, err := monitored.ReportRuntimeIdentityPresence(ctx, key, credential, in)
		stop()
		assertClaimFault(t, err, "UNAUTHORIZED")
		if out != (storage.IdentityPresenceReceipt{}) {
			t.Fatalf("revoked Agent received the committed presence response: %+v", out)
		}
		checkMongoAdmissionWhileLocked(t, writer, keyForProject(key), func(ctx context.Context) {
			out, err := peer.ReportRuntimeIdentityPresence(ctx, key, credential, in)
			assertClaimFault(t, err, "UNAUTHORIZED")
			if out != (storage.IdentityPresenceReceipt{}) {
				t.Fatal("locked replay returned a revoked Agent's old presence")
			}
		})
		assertMongoPresence(t, peer, key, in.Machine, "")
	})
}

func assertMongoPresence(t *testing.T, store *Store, key storage.ProjectKey, machine, model string) {
	t.Helper()
	agents, err := store.ListRuntimeAgents(t.Context(), key, reconciliationOwner)
	if err != nil || len(agents) != 1 || agents[0].Machine != machine || agents[0].Model != model {
		t.Fatalf("unexpected Agent presence: %+v (%v)", agents, err)
	}
}
