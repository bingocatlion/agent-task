// SPDX-License-Identifier: GPL-3.0-only

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/repo"
	"agentflow/internal/runstore/scylladb"

	"github.com/gocql/gocql"
)

func TestMySQLScyllaProjectReverseCancelledUnclaimed(t *testing.T) {
	const enabled = scyllaMigrationFixturePrefix + "REVERSE_CANCELLED_UNCLAIMED"
	if os.Getenv(enabled) != "1" {
		t.Skip("requires isolated MySQL source, authenticated TLS ScyllaDB and separate MySQL candidate")
	}
	dsn := os.Getenv(scyllaReverseCandidateFixtureDSN)
	if dsn == "" {
		t.Fatal("missing " + scyllaReverseCandidateFixtureDSN)
	}
	ctx := t.Context()
	workflow := reverseRowsWorkflow()
	workflow.Nodes = workflow.Nodes[:1]
	workflow.Nodes[0].ArtifactOutputs = nil
	workflow.Edges = nil
	f := prepareMySQLScyllaHandoff(t, func(f mysqlScyllaHandoffFixture) { f.seedReverseRowsWorkflow(t, workflow) })
	f.sealStaging(t)
	_, authorization, err := f.decision(ctx, string(scylladb.AuthorizeMySQLScyllaHandoff), f.cli.source, f.intent)
	if err != nil {
		t.Fatal(err)
	}
	auth := scyllaReverseReceiptDigest(authorization)
	seed := func(t *testing.T, stores scyllaRunStores) domain.Run {
		run := f.seedNativeHandoffWorkflow(t, stores, workflow)
		now := time.Now().UTC()
		if err := stores.runners.RunnerHeartbeatForSession(run.ExecutionContext.ExecutionRunnerID, f.nativeRunnerSessionHash(),
			[]domain.RunnerRuntime{{Provider: "terminal", Status: domain.RuntimeStatusOnline}}, domain.RunnerVersionBoundScriptCancellation, true, now, now.Add(15*time.Minute)); err != nil {
			t.Fatal(err)
		}
		return run
	}
	settle := func(ctx context.Context, stores scyllaRunStores, run domain.Run) {
		id, err := scylladb.FixedNativeScriptTaskID(run.ID, "shell", 1)
		if err != nil {
			t.Fatal(err)
		}
		runner := run.ExecutionContext.ExecutionRunnerID
		queued, found := stores.tasks.RunnerTask(id)
		if !found || queued.Status != domain.RunnerTaskQueued || queued.Attempt != 0 || queued.RunnerID != runner {
			t.Fatal("Worker did not publish the unclaimed pinned script")
		}
		if err := stores.admission.CancelForProject(ctx, run.ID, myScyllaFixtureProject); err != nil {
			t.Fatal(err)
		}
		waitScyllaReverseRows(t, ctx, "never-leased cancellation and queue acknowledgement", func() bool {
			current, found := stores.runs.RunState(run.ID)
			if !found || current.Status != "cancelled" || current.AdmissionState != scylladb.FixedAdmissionReleased {
				return false
			}
			if !current.WorkspaceCleanedAt.IsZero() || current.CancelRequested {
				t.Fatal("never-leased cancellation retained a request or acquired a cleanup timestamp")
			}
			var kind int
			err := f.admin.QueryWithContext(ctx, "SELECT kind FROM "+f.table("fixed_admission")+" WHERE runner_id=? AND kind=4 LIMIT 1", runner).Consistency(gocql.LocalQuorum).Scan(&kind)
			if err != nil && !errors.Is(err, gocql.ErrNotFound) {
				t.Fatal(err)
			}
			return errors.Is(err, gocql.ErrNotFound)
		})
		task, found := stores.tasks.RunnerTask(id)
		if !found || task.ID != id || task.RunID != run.ID || task.RunnerID != runner || task.Status != domain.RunnerTaskCanceled ||
			task.Attempt != 0 || task.StartedAt != nil || task.CompletedAt == nil {
			t.Fatal("original never-leased script was not cancelled")
		}
		if _, err := repo.ProjectScyllaMySQLTerminalTask(task); err != nil {
			t.Fatal(err)
		}
	}
	run := f.runWorkerScenario(t, f.provisionWorker(t), auth, seed, settle)
	f.query(t, fmt.Sprintf("DROP ROLE %q", f.intent.RuntimeRole))
	f.waitForRetiredReverseRunner(t)
	_, sealed, err := f.reverseSource(ctx, migrationScyllaReverseSeal, auth, "")
	if err != nil {
		t.Fatal(err)
	}
	fence := scyllaReverseReceiptDigest(sealed)
	plan, _, err := f.reverseRowsPlan(ctx, auth, fence)
	if err != nil || plan.Kind != "scylladb-mysql-reverse-plan" || plan.CatalogVersion != 25 || plan.ProjectID != myScyllaFixtureProject ||
		plan.AuthorizationSHA256 != auth || plan.FenceSHA256 != fence || plan.OriginalRunID != myScyllaFixtureRun ||
		!slices.Equal(plan.NewRunIDs, []string{run.ID}) || !plan.RequiresReconciliation || plan.MySQLRows["runs"] != 2 {
		t.Fatalf("reverse plan lost the original cancellation: %+v %v", plan, err)
	}
	f.assertSourceFrozen(t)
	var originalUUID string
	if err := f.sourceReader.QueryRowContext(ctx, "SELECT @@GLOBAL.server_uuid").Scan(&originalUUID); err != nil {
		t.Fatal(err)
	}
	candidate := prepareScyllaReverseCandidateFixture(t, dsn, originalUUID, 0)
	invoke := func(action string, sourceFree bool, args ...string) []byte {
		t.Helper()
		awaitReverseCandidateFixtureClients(t, candidate.admin)
		raw, err := f.scyllaReverseCandidateCommand(ctx, candidate, plan, action, sourceFree, args...)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	staged := invoke(migrationScyllaReverseCandidateStage, false)
	var receipt executionstorage.ScyllaMySQLReverseCandidateReceipt
	if err := json.Unmarshal(staged, &receipt); err != nil || receipt.Kind != "scylladb-mysql-reverse-stage" || !receipt.RequiresReconciliation ||
		receipt.Source.NativeEvidenceSHA256 != plan.NativeEvidenceSHA256 || receipt.MySQLRows["runs"] != 2 || receipt.NativeRows <= 0 {
		t.Fatalf("stage lost cancellation evidence: %+v %v", receipt, err)
	}
	candidate.exec(t, "ALTER USER 'reverse_e2e_writer'@'%' ACCOUNT LOCK")
	candidate.exec(t, "ALTER USER 'reverse_e2e_reader'@'%' ACCOUNT UNLOCK")
	if verified := invoke(migrationScyllaReverseCandidateVerify, true); !bytes.Equal(verified, staged) {
		t.Fatal("source-free verification changed the candidate receipt")
	}
	var count int
	if err := candidate.admin.QueryRowContext(ctx, `SELECT COUNT(*) FROM runs r JOIN run_dispatch_keys d ON d.run_id=r.id
        WHERE r.id=? AND r.status='cancelled' AND r.admission_state='released' AND r.workspace_cleaned_at IS NULL
        AND d.project_id=? AND d.dispatch_key='new-native-after-handoff'`, run.ID, myScyllaFixtureProject).Scan(&count); err != nil || count != 1 {
		t.Fatalf("candidate lost the original cancelled dispatch or fabricated cleanup: count=%d %v", count, err)
	}
	digest := scyllaReverseReceiptDigest(staged)
	preflight := invoke(migrationScyllaReconciliationPlan, true, "-"+scyllaReconcileVerifiedCandidateFlag+"="+digest)
	var report scylladb.ScyllaMySQLReconciliationPlan
	if err := json.Unmarshal(preflight, &report); err != nil || report.Kind != "scylladb-mysql-reconciliation-preflight" ||
		report.VerifiedStageSHA256 != digest || !slices.Equal(report.TerminalRunIDs, []string{run.ID}) ||
		report.TerminalRunnerTasks != 1 || report.RunnerEvents != 0 || report.NodeApprovals != 0 || report.NativeCleanupReceipts != 0 ||
		report.ReleasedQueueTickets != 1 || report.NeverLeasedCancellations != 1 || report.DormantRunners != 1 || report.RunnerSessionsToRetire != 1 {
		t.Fatalf("source-free reconciliation changed the never-leased cancellation: %+v %v", report, err)
	}
	f.assertSourceFrozen(t)
	t.Log("REVERSE_CANCELLED_UNCLAIMED verified original cancellation and source-free MySQL candidate")
}
