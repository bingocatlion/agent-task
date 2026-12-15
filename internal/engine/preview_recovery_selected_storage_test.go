// SPDX-License-Identifier: GPL-3.0-only

package engine

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/repo"
	"agentflow/internal/runtime"
)

func TestPreviewRecoveryUsesSelectedStores(t *testing.T) {
	open := func() *repo.Store {
		t.Helper()
		store, err := repo.OpenTest()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(store.Close)
		return store
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	primary, selected := open(), open()
	e := NewWithExecutionRuntime(primary, runtime.NewManager(t.TempDir()), nil, nil, ExecutionConfiguration{},
		ExecutionRuntimeStores{Lifecycle: selected.RunsRepo, Workspaces: selected.RunsRepo,
			Admission: selected.RunsRepo, Timeline: selected.RunsRepo})
	enablePreview(t, e, selected)
	contract := &domain.PreviewContract{Enabled: true, Kind: domain.PreviewKindStatic, SourcePath: "dist", IndexFile: "index.html"}
	for _, status := range []string{"waiting", "succeeded"} {
		run := domain.Run{ID: "selected-preview-recovery-" + status, Status: status,
			WorkflowSnapshot: domain.WorkflowDefinition{Preview: contract}, Nodes: map[string]*domain.NodeRun{}}
		if status == "waiting" {
			run.Nodes[domain.PreviewBuildNodeID] = &domain.NodeRun{NodeID: domain.PreviewBuildNodeID, Status: "succeeded"}
		}
		must(selected.PutRun(run))
		must(primary.PutRun(run))
		must(primary.PutPreview(domain.RunPreview{ID: domain.PreviewID(run.ID), RunID: run.ID, Status: domain.PreviewSkipped,
			Kind: domain.PreviewKindStatic, SourcePath: "dist", EntryFile: "index.html"}))
		build := filepath.Join(e.RunWorkspace(run.ID), "dist")
		must(os.MkdirAll(build, 0o755))
		must(os.WriteFile(filepath.Join(build, "index.html"), []byte("<html>selected "+status+"</html>"), 0o644))

		if status == "waiting" {
			e.recoverBuiltPreviewArchives()
		} else {
			e.recoverMissingPreviewFinalizers()
		}
		if _, exists := selected.PreviewByRun(run.ID); !exists {
			t.Fatalf("recovery ignored the selected %s Run", status)
		}
		deadline := time.Now().Add(5 * time.Second)
		for {
			p, _ := selected.PreviewByRun(run.ID)
			current, err := selected.RunWithNodes(run.ID)
			must(err)
			if p.Status == domain.PreviewReady && current.WorkspaceCleanupNotBefore.IsZero() &&
				(status == "waiting" || !current.WorkspaceCleanedAt.IsZero()) {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("selected %s preview did not finish: %+v", status, p)
			}
			time.Sleep(20 * time.Millisecond)
		}
		p, _ := primary.PreviewByRun(run.ID)
		if p.Status != domain.PreviewSkipped || p.StorageKey != "" {
			t.Fatalf("recovery overwrote the independent %s preview: %+v", status, p)
		}
	}
}
