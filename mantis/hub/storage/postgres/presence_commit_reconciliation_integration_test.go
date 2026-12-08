// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"mantis.local/mantis/hub/storage"
)

func verifyPostgresPresenceCommitReadback(t *testing.T, writer, peer *Schema, tenant, owner string) {
	t.Helper()
	t.Run("committed presence can be reconciled while the project is write locked", func(t *testing.T) {
		key, agent := postgresPresenceFixture(t, writer, tenant, owner, "presence-project-lock")
		in := storage.IdentityPresenceCommand{RequestID: "presence-locked",
			RuntimePresence: storage.RuntimePresence{Machine: "committed-machine", Model: "committed-model"}}
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			holdProjectDuringLeaseReadback(t, peer, key)
		}}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		original, err := writer.reportRuntimeIdentityPresenceOn(ctx, lost, key, agent, in)
		if err != nil || original.RequestID != in.RequestID || original.Reported.IsZero() {
			t.Fatalf("could not reconcile the committed presence while the project was locked: %v", err)
		}
		replayed, err := peer.ReportRuntimeIdentityPresence(ctx, key, agent, in)
		if err != nil || replayed != original {
			t.Fatalf("explicit retry did not return the committed presence: %v", err)
		}
		in.Model = "changed-model"
		_, err = peer.ReportRuntimeIdentityPresence(ctx, key, agent, in)
		assertPostgresReviewFault(t, err, "CONFLICT")

		in.RequestID = "presence-new"
		_, err = peer.ReportRuntimeIdentityPresence(ctx, key, agent, in)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("first write should have waited for the project lock: %v", err)
		}
		assertPostgresPresence(t, peer, key, owner, storage.RuntimePresence{Machine: original.Machine, Model: original.Model})
	})
	t.Run("old confirmation preserves later machine and model", func(t *testing.T) {
		ctx := t.Context()
		key, agent := postgresPresenceFixture(t, writer, tenant, owner, "presence-reply")
		in := storage.IdentityPresenceCommand{RequestID: "presence-first",
			RuntimePresence: storage.RuntimePresence{Machine: "first-machine", Model: "first-model"}}
		original, err := writer.reportRuntimeIdentityPresenceOn(ctx, runnerCommitLoss{transactionStarter: writer.pool}, key, agent, in)
		assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
		if original != (storage.IdentityPresenceReceipt{}) {
			t.Fatalf("uncommitted presence disclosed a result: %+v", original)
		}
		assertPostgresPresence(t, peer, key, owner, storage.RuntimePresence{})
		newer := storage.IdentityPresenceCommand{RequestID: "presence-next",
			RuntimePresence: storage.RuntimePresence{Machine: "later-machine", Model: "later-model"}}
		original = recoverPostgresCommand(t, writer, peer, func(s *Schema, pool transactionStarter) (storage.IdentityPresenceReceipt, error) {
			return s.reportRuntimeIdentityPresenceOn(ctx, pool, key, agent, in)
		}, func(storage.IdentityPresenceReceipt) {
			if _, err := peer.ReportRuntimeIdentityPresence(ctx, key, agent, newer); err != nil {
				t.Fatal(err)
			}
		})
		if original.RequestID != in.RequestID || original.Reported.IsZero() || original.Machine != in.Machine || original.Model != in.Model {
			t.Fatalf("wrong original presence confirmation: %+v", original)
		}
		in.Model = "conflicting-model"
		_, err = peer.ReportRuntimeIdentityPresence(ctx, key, agent, in)
		assertPostgresReviewFault(t, err, "CONFLICT")
		assertPostgresPresence(t, peer, key, owner, newer.RuntimePresence)
	})
	t.Run("rotated Agent credential cannot recover the confirmation", func(t *testing.T) {
		ctx := t.Context()
		key, agent := postgresPresenceFixture(t, writer, tenant, owner, "presence-revoked")
		in := storage.IdentityPresenceCommand{RequestID: "presence-before-rotation",
			RuntimePresence: storage.RuntimePresence{Machine: "committed-machine"}}
		lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
			_, err := peer.RotateRuntimeAgent(ctx, storage.RuntimeCredentialChange{Tenant: key.Tenant, Project: key.Project, AgentID: "agent-" + key.Project,
				OwnerCredential: owner, NewCredential: "postgres-presence-fixture-replacement", Lifetime: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
		}}
		got, err := writer.reportRuntimeIdentityPresenceOn(ctx, lost, key, agent, in)
		assertPostgresReviewFault(t, err, "UNAUTHORIZED")
		if got != (storage.IdentityPresenceReceipt{}) {
			t.Fatalf("rotated credential received the committed acknowledgment: %+v", got)
		}
		assertPostgresPresence(t, peer, key, owner, in.RuntimePresence)
	})

}

func postgresPresenceFixture(t *testing.T, s *Schema, tenant, owner, project string) (storage.ProjectKey, string) {
	t.Helper()
	key := newPostgresReadbackProject(t, s, tenant, owner, project)
	credential := "fixture-agent-" + project
	if _, _, err := s.CreateRuntimeAgent(t.Context(), storage.RuntimeAgentDraft{ProjectKey: key, ID: "agent-" + project,
		Name: "Presence test Agent", OwnerCredential: owner, Credential: credential, Scope: "write"}); err != nil {
		t.Fatal(err)
	}
	return key, credential
}

func assertPostgresPresence(t *testing.T, s *Schema, key storage.ProjectKey, owner string, expected storage.RuntimePresence) {
	t.Helper()
	agents, err := s.ListRuntimeAgents(t.Context(), key, owner)
	if err != nil || len(agents) != 1 || agents[0].Machine != expected.Machine || agents[0].Model != expected.Model {
		t.Fatalf("unexpected Agent presence: %+v (%v)", agents, err)
	}
}
