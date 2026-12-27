// SPDX-License-Identifier: GPL-3.0-only

package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
	"agentflow/internal/repo"

	"github.com/gin-gonic/gin"
)

const sopCLITestModel = "claude-code:fixture-detection-model"

func selectedSOPCLIFixture(t *testing.T) (*evoTestEnv, *repo.Store, *evolutionHandlers) {
	t.Helper()
	t.Setenv("AGENTFLOW_AUTH_REQUIRED", "true")
	t.Setenv("AGENTFLOW_PLATFORM_ADMINS", "")
	primary := newEvoTestEnv(t)
	selected, err := repo.OpenTest()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(selected.Close)
	projectID := primary.wf.ProjectID
	if err := selected.PutUser(domain.User{ID: primary.user.ID, StaffID: primary.user.StaffID, LoginName: primary.user.LoginName}); err != nil {
		t.Fatal(err)
	}
	for store, key := range map[*repo.Store]string{primary.store: "fixture-legacy-detector", selected: "fixture-selected-detector"} {
		project, _ := store.Project(projectID)
		project.ID, project.Name = projectID, "LOOP detection"
		project.Members = []domain.ProjectMember{{UserID: primary.user.ID, Role: domain.ProjectRoleMember}}
		if err := store.PutProject(project); err != nil {
			t.Fatal(err)
		}
		if _, err := store.UpdateUserCredentials(primary.user.ID, repo.UserCredentialUpdate{ClaudeCodeAPIKey: key}); err != nil {
			t.Fatal(err)
		}
	}
	d := &deps{repo: primary.store}
	ExecutionHTTPStorage{Projects: selected.ProjectsRepo, Runs: selected.RunsRepo, Accounts: selected.UsersRepo}.configure(d)
	h := newEvolutionHandlers(d)
	router := gin.New()
	registerEvolutionRoutes(router, h)
	requestJSONAuthed[domain.EvoSOPDetectionSetting](t, router, primary.user, http.MethodPut,
		"/api/evolution/sop-detection?projectId="+projectID,
		domain.EvoSOPDetectionSetting{Enabled: true, Model: sopCLITestModel}, http.StatusOK)
	return primary, selected, h
}

func seedSOPCLIRun(t *testing.T, primary *evoTestEnv, store *repo.Store, runID, tool string) {
	t.Helper()
	now := time.Now().UTC()
	run := domain.Run{ID: runID, WorkflowID: primary.wf.ID, WorkflowSnapshot: primary.wf, Status: "succeeded",
		ExecutionContext: domain.TelemetryContext{ProjectID: primary.wf.ProjectID},
		CreatedAt:        now, UpdatedAt: now, Nodes: map[string]*domain.NodeRun{"code": {NodeID: "code", Status: "succeeded", Attempt: 1}},
		TelemetrySequence: 1, Telemetry: []domain.TelemetryEvent{{
			ID: "tool-" + runID, RunID: runID, Sequence: 1, NodeID: "code", Category: "tool", Phase: "error",
			Tool: &domain.ToolObservation{Name: tool, CallID: "failed-call"}, Attributes: map[string]any{"private": "raw-private-tool-argument"},
		}},
	}
	if err := store.PutRun(run); err != nil {
		t.Fatal(err)
	}
}

func TestEvolutionSOPDetectionCLIUsesSelectedTelemetryAndCredentials(t *testing.T) {
	for _, tt := range []struct {
		name, result, wantError string
	}{
		{name: "grounded finding", result: `{"findings":[{"index":0,"reason":"Review the failed callback"},{"index":0},{"index":7}]}`},
		{name: "invalid model result", result: "invalid model output", wantError: "模型未返回有效的 LOOP 检测结果"},
		{name: "process exits", wantError: "检测模型调用失败，请检查模型、执行器及账号配置"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			primary, selected, h := selectedSOPCLIFixture(t)
			const runID = "same-run-in-two-databases"
			seedSOPCLIRun(t, primary, selected, runID, "selected-tool-marker")
			seedSOPCLIRun(t, primary, primary.store, runID, "legacy-tool-marker")
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			t.Setenv("ANTHROPIC_AUTH_TOKEN", "fixture-host-auth")
			t.Setenv("ANTHROPIC_API_KEY", "fixture-host-key")
			bin := filepath.Join(t.TempDir(), "claude")
			t.Setenv("AGENTFLOW_CLAUDE_BIN", bin)
			script := `#!/bin/sh
set -eu
test "$ANTHROPIC_API_KEY" = fixture-selected-detector
test -z "${ANTHROPIC_AUTH_TOKEN:-}"
test -d "$CLAUDE_CONFIG_DIR"
facts=
for arg do facts=$arg; done
case "$facts" in *selected-tool-marker*) ;; *) exit 21;; esac
case "$facts" in *legacy-tool-marker*|*raw-private-tool-argument*) exit 22;; esac
case " $* " in *" --model fixture-detection-model "*) ;; *) exit 23;; esac
case " $* " in *" --strict-mcp-config "*) ;; *) exit 24;; esac
case " $* " in *" --no-session-persistence "*) ;; *) exit 24;; esac
`
			exit := "printf '%s\\n' 'fixture-process-error' >&2\nexit 25\n"
			if tt.result != "" {
				line, err := json.Marshal(map[string]string{"type": "result", "subtype": "success", "result": tt.result})
				if err != nil {
					t.Fatal(err)
				}
				exit = "cat <<'JSON'\n" + string(line) + "\nJSON\n"
			}
			if err := os.WriteFile(bin, []byte(script+exit), 0o700); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				h.sweepSOPDetections(t.Context(), h.evaluateSOPTrace)
			}
			rec, ok := selected.RunEval(domain.SOPDetectionEvalID(runID))
			if !ok || rec.Model != sopCLITestModel || rec.CreatedBy != primary.user.ID {
				t.Fatalf("missing scoped detection receipt: %+v", rec)
			}
			findings := primary.store.EvoFindings(primary.wf.ProjectID, domain.EvoFindingOpen)
			if tt.wantError != "" {
				if rec.Status != domain.RunEvalFailed || rec.Error != tt.wantError || len(findings) != 0 {
					t.Fatalf("failed detection published incorrect evidence: status %q, error %q, findings %d", rec.Status, rec.Error, len(findings))
				}
			} else if rec.Status != domain.RunEvalSucceeded || rec.Passed || len(rec.Result.Findings) != 1 ||
				!strings.Contains(rec.Result.Findings[0].Message, "selected-tool-marker") ||
				len(findings) != 1 || !findings[0].SelectedSOPDetection || !slices.Equal(findings[0].SampleRunIDs, []string{runID}) {
				t.Fatalf("detection did not publish the selected run's sole grounded finding: receipt %+v, findings %+v", rec, findings)
			}
			if _, ok := primary.store.RunEval(rec.ID); ok {
				t.Fatal("detection was settled in the legacy run database")
			}
			if entries, err := os.ReadDir(tmp); err != nil || len(entries) != 0 {
				t.Fatalf("private CLI files were not cleaned up: %v, %v", entries, err)
			}
		})
	}
}

func TestEvolutionSOPDetectionRechecksAuthorityBeforeNoFindingSettlement(t *testing.T) {
	for _, change := range []string{"model configuration changed", "project writer revoked"} {
		t.Run(change, func(t *testing.T) {
			primary, selected, h := selectedSOPCLIFixture(t)
			const runID = "detection-in-progress"
			projectID := primary.wf.ProjectID
			seedSOPCLIRun(t, primary, selected, runID, "selected-tool-marker")
			settings, runs, accounts, available := h.sopDetectionStores()
			if !available {
				t.Fatal("test must use selected project, run and account storage")
			}
			config, found, err := settings.ReadSOPDetection(projectID)
			if err != nil || !found {
				t.Fatalf("missing test detection config: %v", err)
			}
			project := projectstore.SOPDetectionProject{ID: projectID, Config: config}
			err = h.detectSOPRun(t.Context(), settings, runs, accounts, project, runID,
				func(_ context.Context, _ string, cfg domain.SOPDetectionConfig, _ domain.Run) (domain.RunEvalResult, error) {
					if change == "model configuration changed" {
						cfg.Model = "claude-code:new-fixture-model"
						if err := selected.PutSOPDetection(projectID, cfg); err != nil {
							t.Fatal(err)
						}
						return domain.RunEvalResult{Passed: true, Score: 100}, nil
					}
					p, ok := primary.store.Project(projectID)
					if !ok {
						t.Fatal("missing primary project")
					}
					p.Members[0].Role = domain.ProjectRoleViewer
					if err := primary.store.PutProject(p); err != nil {
						t.Fatal(err)
					}
					return domain.RunEvalResult{}, errors.New("simulated CLI failure")
				})
			rec, found := selected.RunEval(domain.SOPDetectionEvalID(runID))
			if !found || rec.Status != domain.RunEvalRunning || !rec.FinishedAt.IsZero() {
				t.Fatalf("stale evaluator settled a retired configuration: status %q, error %v", rec.Status, err)
			}
			if fs := primary.store.EvoFindings(projectID, domain.EvoFindingOpen); len(fs) != 0 {
				t.Fatal("stale evaluator published findings")
			}
			if change == "project writer revoked" {
				p, _ := primary.store.Project(projectID)
				p.Members[0].Role = domain.ProjectRoleMember
				if err := primary.store.PutProject(p); err != nil {
					t.Fatal(err)
				}
			}
			// Advance the persisted claim past the lease cutoff without
			// waiting for the production lease duration.
			expired := rec.CreatedAt.Add(-sopDetectionLease - time.Second)
			update := selected.DB.Exec("UPDATE run_evals SET created_at = ? WHERE id = ? AND status = ?", expired, rec.ID, rec.Status)
			if update.Error != nil || update.RowsAffected != 1 {
				t.Fatalf("expire the original claim: %d, %v", update.RowsAffected, update.Error)
			}
			current, found, err := settings.ReadSOPDetection(projectID)
			if err != nil || !found {
				t.Fatalf("retry configuration unavailable: %v", err)
			}
			h.sweepSOPDetections(t.Context(), func(_ context.Context, project string, cfg domain.SOPDetectionConfig, run domain.Run) (domain.RunEvalResult, error) {
				if project != projectID || run.ID != runID || cfg != current {
					t.Fatalf("retry changed run, project or mode: %q, %q, %+v", run.ID, project, cfg)
				}
				return domain.RunEvalResult{Passed: true, Score: 100}, nil
			})
			recovered, found := selected.RunEval(rec.ID)
			if !found || recovered.Status != domain.RunEvalSucceeded || !recovered.Passed || recovered.Model != current.Model {
				t.Fatalf("same run did not settle with the current configuration after reclaim: %+v", recovered)
			}
		})
	}
}
