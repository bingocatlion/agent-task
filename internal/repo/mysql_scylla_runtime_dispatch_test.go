// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
	"agentflow/internal/runstore"
)

func TestScyllaMySQLOrdinaryRuntimeKeepsSealedRunsReadableAndUnchanged(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const project, prior, fresh, unlinked, outside = "exact-project", "imported-run", "ordinary-run", "unlinked-run", "foreign-run"
	now := time.Now().UTC().Truncate(time.Millisecond)
	for _, id := range []string{prior, fresh, unlinked, outside} {
		row := runRow{ID: id, Status: "succeeded", Updated: &now, Revision: 17, AdmissionState: "released",
			ExecutionContext: jsonBytes(domain.TelemetryContext{ProjectID: project, RunID: id})}
		if err := store.DB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	for _, row := range []runDispatchRow{
		{ProjectID: project, DispatchKey: "old", RunID: prior},
		{ProjectID: project, DispatchKey: "ordinary", RunID: fresh},
		{ProjectID: "other-project", DispatchKey: "foreign", RunID: outside},
	} {
		row.Fingerprint, row.CreatedAt = strings.Repeat("a", 64), now
		if err := store.DB.Create(&row).Error; err != nil {
			t.Fatal(err)
		}
	}
	store.RunsRepo.scyllaMySQLRuntime = &scyllaMySQLRunScope{project: project, authority: strings.Repeat("b", 64), historical: []string{prior}}
	cleanups := store.TerminalWorkspaceCleanupRuns()
	if len(cleanups) != 1 || cleanups[0].ID != fresh {
		t.Fatalf("invalid ordinary cleanup inventory: %v", cleanups)
	}
	for _, runID := range []string{prior, unlinked, outside} {
		if store.ScyllaMySQLRuntimeRunWritable(runID) {
			t.Fatalf("runtime can mutate %q without ordinary scope", runID)
		}
		if claimed, err := store.ClaimRunWorkspaceCleanup(runID, now); claimed || err != nil {
			t.Fatalf("direct cleanup claimed %q: %t %v", runID, claimed, err)
		}
		if _, err := store.BeginWorkspaceCheckpointSave(runID, now); err == nil {
			t.Fatalf("workspace save created an unauthorized lease for %q: %v", runID, err)
		}
		if _, exists := store.WorkspaceCheckpoint(runID); exists {
			t.Fatalf("refused workspace save persisted a checkpoint for %q", runID)
		}
	}
	if !store.ScyllaMySQLRuntimeRunWritable(fresh) {
		t.Fatal("ordinary dispatch is not mutable")
	}
	if claimed, err := store.ClaimRunWorkspaceCleanup(fresh, now); !claimed || err != nil {
		t.Fatalf("ordinary cleanup: %t %v", claimed, err)
	}
	if created := (domain.Run{ID: "missing-key", Status: "queued", ExecutionContext: domain.TelemetryContext{ProjectID: project}}); !errors.Is(store.PutRun(created), executionstorage.ErrScyllaMySQLRuntimeAuthority) {
		t.Fatal("SQL 065 created an ordinary Run without its keyed dispatch transaction")
	}
	historical, err := store.RunForDispatch(project, "old", strings.Repeat("a", 64))
	if err != nil || historical.ID != prior || historical.Revision != 17 || !historical.UpdatedAt.Equal(now) || !historical.WorkspaceCleanedAt.IsZero() {
		t.Fatalf("sealed ordinary readback changed: %s %d %t %v", historical.ID, historical.Revision, !historical.WorkspaceCleanedAt.IsZero(), err)
	}
}

func TestScyllaMySQLCombinedRuntimeProtectsHistoryAcrossProjects(t *testing.T) {
	store, err := OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	const old, deleted, active = "old-ordinary-run", "old-deleted-run", "active-run"
	now := time.Now().UTC()
	for _, run := range []runRow{{ID: old, Status: "succeeded", Revision: 7, Updated: &now}, {ID: active, Status: "succeeded", Updated: &now}} {
		if err := store.DB.Create(&run).Error; err != nil {
			t.Fatal(err)
		}
	}
	store.RunsRepo.scyllaMySQLRuntime = &scyllaMySQLRunScope{combined: true, historical: []string{deleted, old}}
	cleanups := store.TerminalWorkspaceCleanupRuns()
	if len(cleanups) != 1 || cleanups[0].ID != active || !store.ScyllaMySQLRuntimeRunWritable(active) {
		t.Fatal("combined runtime must offer cleanup for new ordinary Runs")
	}
	if err := store.DeleteRun(old); !errors.Is(err, executionstorage.ErrScyllaMySQLRuntimeAuthority) {
		t.Fatalf("combined runtime could delete a frozen Run: %v", err)
	}
	if historical, ok := store.Run(old); !ok || historical.Revision != 7 {
		t.Fatal("combined runtime lost the original read-only Run")
	}
	for _, project := range []string{"team-one", "team-two"} {
		if err := store.PutProject(domain.Project{ID: project, Name: project}); err != nil {
			t.Fatal(err)
		}
		dispatch := runstore.Dispatch{ProjectID: project, DispatchKey: "new", Fingerprint: strings.Repeat("a", 64)}
		run := domain.Run{ID: deleted, Status: "queued", ExecutionContext: domain.TelemetryContext{ProjectID: project}}
		if _, _, err := store.CreateDispatchedRun(run, dispatch); !errors.Is(err, executionstorage.ErrScyllaMySQLRuntimeAuthority) {
			t.Fatalf("combined runtime reused a deleted historical identity: %v", err)
		}
		run.ID = "active-" + project
		if got, fresh, err := store.CreateDispatchedRun(run, dispatch); err != nil || !fresh || got.ID != run.ID {
			t.Fatalf("combined runtime rejected a new dispatch in %s: %v", project, err)
		}
	}
}
