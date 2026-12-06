// SPDX-License-Identifier: GPL-3.0-only
//go:build postgres_integration

package postgres

import (
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"mantis.local/mantis/hub/storage"
)

func TestPostgresForwardStage_RecoversOnlyTheCommittedFencedDestination(t *testing.T) {
	for _, backend := range []string{"mongodb", "scylladb"} {
		t.Run(backend, func(t *testing.T) {
			// given
			ctx := t.Context()
			dsn := os.Getenv("MANTIS_POSTGRES_STAGE_" + strings.ToUpper(backend) + "_TEST_DSN")
			writer, peer := openPostgresCutoverReceiptFixtureAt(t, dsn, "mantis_test_stage_"+backend)
			const tenant, operation, owner = "stage-team", "stage-cutover", "postgres-forward-stage-fixture-owner"
			at := time.Date(2025, 12, 1, 10, 0, 0, 0, time.UTC)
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
			if backend == "mongodb" {
				image.CatalogVersion = 30
			}
			mongoSource := storage.MongoCutoverSource{
				SourceID: strings.Repeat("c", 32), TenantSHA256: strings.Repeat("d", 64), CatalogVersion: image.CatalogVersion, Epoch: image.StorageEpoch,
			}
			stage := func(conn transactionStarter) (storage.CutoverStage, error) {
				if backend == "mongodb" {
					return writer.stageMongoCutoverOn(ctx, conn, operation, image.ArchiveSHA256, mongoSource, image)
				}
				return writer.stageScyllaCutoverOn(ctx, conn, operation, image)
			}

			// when the transaction has not committed
			unknown, err := stage(runnerCommitLoss{transactionStarter: writer.pool})
			// then a separate connection sees no target or copied rows
			assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
			rolledBack, err := peer.CutoverTarget(ctx)
			if err != nil || rolledBack.Phase != "unstaged" || unknown.TargetID != "" {
				t.Fatalf("unconfirmed staging exposed a target: %v", err)
			}
			var rows int
			if err := peer.pool.QueryRow(ctx, "SELECT count(*) FROM mantis.projects").Scan(&rows); err != nil || rows != 0 {
				t.Fatalf("unconfirmed staging left %d project rows: %v", rows, err)
			}

			// when a real commit succeeds and its response is lost
			var committed storage.CutoverStage
			lost := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
				var err error
				committed, err = peer.CutoverTarget(ctx)
				if err != nil || committed.Phase != "staged" || committed.TargetID == "" || committed.Copied["projects"] != 1 {
					t.Fatalf("peer did not observe the committed staging receipt: %v", err)
				}
				_, err = peer.pool.Exec(ctx, "INSERT INTO mantis.projects(tenant_id,id,deps_unblock_on) VALUES($1,'too-early','done')", tenant)
				var fence *pgconn.PgError
				if !errors.As(err, &fence) || fence.Code != "55000" {
					t.Fatalf("the committed stage did not fence business writes: %v", err)
				}
			}}
			got, err := stage(lost)
			// then the initiator recovers the original destination without re-staging
			if err != nil || !reflect.DeepEqual(got, committed) {
				t.Errorf("lost stage reply did not recover the original receipt: %v", err)
			}
			replay, err := stage(peer.pool)
			if err != nil || !reflect.DeepEqual(replay, committed) {
				t.Fatalf("the explicit retry changed the fenced stage: %v", err)
			}

			// when another connection activates the same target before reconciliation
			key := storage.ProjectKey{Tenant: tenant, Project: "after-stage"}
			advanced := runnerCommitLoss{transactionStarter: writer.pool, afterCommit: func() {
				if backend == "mongodb" {
					target := storage.MongoCutoverTarget{Tenant: tenant, TargetID: committed.TargetID, Operation: operation,
						ManifestSHA256: image.ArchiveSHA256, Source: mongoSource}
					proof := storage.MongoCutoverSeal{MongoCutoverTarget: target, SealedEpoch: 3, SealedAt: at.Add(time.Minute)}
					if _, err := peer.ActivateMongoCutover(ctx, proof, owner, image); err != nil {
						t.Fatal(err)
					}
				} else {
					proof := storage.ScyllaCutoverSeal{Target: *committed.ScyllaSource, Operation: operation,
						FreezeGeneration: 2, SealGeneration: 3, SealedAt: at.Add(time.Minute)}
					if _, err := peer.ActivateScyllaCutover(ctx, proof, owner); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := peer.CreateRuntimeProject(ctx, key, owner, "done"); err != nil {
					t.Fatal(err)
				}
			}}
			stale, err := stage(advanced)
			// then the active destination cannot be returned or changed as a staged result
			assertPostgresReviewFault(t, err, "COMMIT_UNKNOWN")
			if stale.TargetID != "" {
				t.Fatal("an active destination was returned as a stage")
			}
			var stillPresent bool
			if err := peer.pool.QueryRow(ctx, "SELECT EXISTS(SELECT 1 FROM mantis.projects WHERE tenant_id=$1 AND id=$2)", key.Tenant, key.Project).Scan(&stillPresent); err != nil || !stillPresent {
				t.Fatalf("stage recovery changed the peer's post-activation write: %v", err)
			}
		})
	}
}
