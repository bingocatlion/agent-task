// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"errors"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/executionstorage"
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
