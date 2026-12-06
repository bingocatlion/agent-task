// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresForwardActivationReconcilesOnlyCommittedAuthority(t *testing.T) {
	for _, backend := range []string{"mongodb", "scylladb"} {
		t.Run(backend, func(t *testing.T) {
			ctx := t.Context()
			dsn := os.Getenv("MANTIS_POSTGRES_FORWARD_" + strings.ToUpper(backend) + "_TEST_DSN")
			writer, peer := openPostgresCutoverReceiptFixtureAt(t, dsn, "mantis_test_forward_"+backend)
			const tenant, operation, owner = "forward-team", "forward-cutover", "postgres-forward-activation-fixture-owner"
			at := time.Date(2025, 10, 1, 10, 0, 0, 0, time.UTC)
			image := storage.RuntimeArchive{
				Tenant: tenant, Root: strings.Repeat("a", 64), Revision: 15, StorageEpoch: 2,
				CatalogVersion: 4, ArchiveSHA256: strings.Repeat("b", 64), CommittedAt: at,
				Projects: []storage.RuntimeArchiveProject{{Project: storage.RuntimeProject{ID: "before", UnblockOn: "done"}}},
				Authority: storage.RuntimeArchiveAuthority{
					Agents: []storage.RuntimeArchiveAgent{{ID: "owner", Name: "Owner", Owner: true}},
					Credentials: []storage.RuntimeArchiveCredential{
						{ID: "owner", AgentID: "owner", Digest: credentialDigest(owner), Channel: storage.CredentialChannelBoth},
					},
				},
			}

			var staged storage.CutoverStage
			var activate func(context.Context, *Schema, transactionStarter, string, time.Time) (storage.CutoverStage, error)
			var err error
			if backend == "mongodb" {
				image.CatalogVersion = 30
				source := storage.MongoCutoverSource{
					SourceID: strings.Repeat("a", 32), TenantSHA256: strings.Repeat("c", 64), CatalogVersion: image.CatalogVersion, Epoch: 2,
				}
				staged, err = writer.StageMongoCutover(ctx, operation, image.ArchiveSHA256, source, image)
				target := storage.MongoCutoverTarget{Tenant: tenant, TargetID: staged.TargetID, Operation: operation, ManifestSHA256: image.ArchiveSHA256, Source: source}
				activate = func(ctx context.Context, s *Schema, conn transactionStarter, owner string, sealedAt time.Time) (storage.CutoverStage, error) {
					seal := storage.MongoCutoverSeal{MongoCutoverTarget: target, SealedEpoch: 3, SealedAt: sealedAt}
					return s.activateMongoCutoverOn(ctx, conn, seal, owner, image)
				}
			} else {
				staged, err = writer.StageScyllaCutover(ctx, operation, image)
				if err == nil && staged.ScyllaSource == nil {
					t.Fatal("staging did not return ScyllaDB coordinates")
				}
				activate = func(ctx context.Context, s *Schema, conn transactionStarter, owner string, sealedAt time.Time) (storage.CutoverStage, error) {
					seal := storage.ScyllaCutoverSeal{Target: *staged.ScyllaSource, Operation: operation, FreezeGeneration: 2, SealGeneration: 3, SealedAt: sealedAt}
					return s.activateScyllaCutoverOn(ctx, conn, seal, owner)
				}
			}
			if err != nil || staged.Phase != "staged" {
				t.Fatalf("could not stage the original destination: %v", err)
			}

			sealedAt := at.Add(time.Minute)
			unknown, err := activate(ctx, writer, runnerCommitLoss{transactionStarter: writer.pool}, owner, sealedAt)
			assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
			stillStaged, err := peer.CutoverTarget(ctx)
			if err != nil || !reflect.DeepEqual(stillStaged, staged) || unknown.Activation != nil {
				t.Fatalf("unconfirmed activation changed the staged authority: %v", err)
			}
			_, err = peer.pool.Exec(ctx, "INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES($1,'too-early','done')", tenant)
			var fence *pgconn.PgError
			if !errors.As(err, &fence) || fence.Code != "55000" {
				t.Fatalf("target fence did not survive rollback: %v", err)
			}

			var committed storage.CutoverStage
			key := storage.ProjectKey{Tenant: tenant, Project: "after-activation"}
			lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
				var err error
				committed, err = peer.CutoverTarget(ctx)
				if err != nil || committed.Phase != "active" || committed.Activation == nil {
					t.Fatalf("peer did not observe committed activation: %v", err)
				}
				if _, err := peer.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
					t.Fatal(err)
				}
			}}
			got, err := activate(ctx, writer, lost, owner, sealedAt)
			if err != nil || !reflect.DeepEqual(got, committed) {
				t.Errorf("lost activation reply did not recover the original committed receipt: %v", err)
			}
			replay, err := activate(ctx, peer, peer.pool, owner, sealedAt)
			if err != nil || !reflect.DeepEqual(replay, committed) || replay.Activation.TargetID != staged.TargetID {
				t.Fatalf("the explicit retry changed the original activation: %v", err)
			}
			if changed, err := activate(ctx, peer, peer.pool, owner, sealedAt.Add(time.Second)); err == nil || changed.Activation != nil {
				t.Fatal("an altered source seal returned authority")
			}
			forbidden, err := activate(ctx, peer, peer.pool, "a-different-valid-owner-credential", sealedAt)
			assertPostgresReviewFault(t, err, "FORBIDDEN")
			if forbidden.Activation != nil {
				t.Fatal("a different Owner received an activation receipt")
			}
			var preserved bool
			if err := peer.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM mantis.projects WHERE tenant_id=$1 AND id=$2)", key.Tenant, key.Project).Scan(&preserved); err != nil || !preserved {
				t.Fatalf("readback did not preserve the peer's post-activation write: %v", err)
			}
		})
	}
}
