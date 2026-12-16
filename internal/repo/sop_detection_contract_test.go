// SPDX-License-Identifier: GPL-3.0-only

package repo

import (
	"slices"
	"testing"
	"time"

	"agentflow/internal/apperr"
	"agentflow/internal/domain"
	"agentflow/internal/projectstore"
)

func testSOPDetectionPersistence(t *testing.T, store *Store) {
	t.Helper()
	const id = "sop-detection-contract"
	const other = "sop-detection-neighbor"
	const workflow = "sop-detection-workflow"
	const nowOwner = 10
	const writer = 20
	const viewer = 30
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	p := domain.Project{ID: id, Name: "Detection contract", OwnerID: nowOwner, Members: []domain.ProjectMember{
		{UserID: writer, Role: domain.ProjectRoleMember}, {UserID: viewer, Role: domain.ProjectRoleViewer},
	}}
	must(store.PutProject(p))
	must(store.PutProject(domain.Project{ID: other, Name: "Neighbor project", OwnerID: nowOwner}))
	now := time.Now().UTC().Truncate(time.Millisecond)
	cfg := domain.SOPDetectionConfig{Enabled: true, Model: "first-model", EnabledAt: now.Add(-time.Hour), ConfiguredBy: viewer}
	update := projectstore.SOPDetectionUpdate{ProjectID: id, ActorID: viewer, Config: cfg}
	_, err := store.UpdateSOPDetection(t.Context(), update)
	if result, ok := apperr.As(err); !ok || result.Kind != apperr.Forbidden {
		t.Fatalf("viewer write: %v", err)
	}
	update.ActorID = writer
	stored, err := store.UpdateSOPDetection(t.Context(), update)
	must(err)
	if stored.ConfiguredBy != writer || !stored.EnabledAt.Equal(cfg.EnabledAt) {
		t.Fatalf("member write = %+v", stored)
	}
	update.Config.EnabledAt, update.Config.Model = now, "second-model"
	stored, err = store.UpdateSOPDetection(t.Context(), update)
	must(err)
	if !stored.EnabledAt.Equal(cfg.EnabledAt) || stored.Model != "second-model" {
		t.Fatalf("editing active detection changed its window: %+v", stored)
	}
	projects, err := store.SOPDetectionProjects()
	must(err)
	if len(projects) != 1 || projects[0].ID != id || projects[0].Config != stored {
		t.Fatalf("eligible projects = %+v", projects)
	}

	seed := func(runID, projectID, wf string, created time.Time, ec domain.TelemetryContext) {
		t.Helper()
		ec.ProjectID = projectID
		must(store.PutRun(domain.Run{ID: runID, WorkflowID: wf, Status: "succeeded", CreatedAt: created, UpdatedAt: created, ExecutionContext: ec}))
	}
	const runID = "contract-sop-run"
	const legacyID = "contract-sop-legacy-run"
	const oldID = "contract-sop-old-run"
	const replayID = "contract-sop-replay-run"
	const alternateWorkflow = "neighbor-sop-workflow"
	const alternateID = "contract-sop-alt-run"
	must(store.PutIssue(domain.Issue{ID: "sop-contract-issue", ProjectID: id, Title: "Legacy issue"}))
	seed(runID, id, workflow, now.Add(-25*time.Minute), domain.TelemetryContext{})
	seed(legacyID, "", workflow, now.Add(-20*time.Minute), domain.TelemetryContext{IssueID: "sop-contract-issue"})
	seed(oldID, id, workflow, now.Add(-2*time.Hour), domain.TelemetryContext{})
	seed(replayID, id, workflow, now.Add(-50*time.Minute), domain.TelemetryContext{Purpose: domain.RunPurposeEvolutionReplay})
	seed("contract-sop-neighbor-run", other, workflow, now.Add(-45*time.Minute), domain.TelemetryContext{})
	seed(alternateID, id, alternateWorkflow, now.Add(-30*time.Minute), domain.TelemetryContext{})
	evidence, err := store.ReadSOPDetectionRun(runID)
	must(err)
	evidence.Telemetry = []domain.TelemetryEvent{
		{ID: "contract-sop-tool", RunID: runID, Sequence: 1, Category: "tool", Timestamp: now},
		{ID: "contract-sop-model", RunID: runID, Sequence: 2, Category: "model", Timestamp: now},
	}
	must(store.PutRun(evidence))
	for project, count := range map[string]int{id: 1, other: 0} {
		tools, err := store.ReadSOPDetectionTools(project, runID, 3)
		must(err)
		if len(tools) != count || count == 1 && tools[0].ID != "contract-sop-tool" {
			t.Fatalf("scoped tools in %s = %+v", project, tools)
		}
	}
	stale := now.Add(-5 * time.Minute)
	pending := func(since time.Time, want ...string) {
		t.Helper()
		ids, err := store.PendingSOPDetectionsForWorkflows(id, []string{workflow}, since, stale, 10)
		must(err)
		if !slices.Equal(ids, want) {
			t.Fatalf("pending = %v, want %v", ids, want)
		}
	}
	pending(cfg.EnabledAt, runID, legacyID)
	ids, err := store.PendingSOPDetectionsExcludingWorkflows(id, []string{workflow}, cfg.EnabledAt, stale, 1)
	must(err)
	if !slices.Equal(ids, []string{alternateID}) {
		t.Fatalf("pending excluding workflow = %v", ids)
	}
	rec := domain.RunEvalRecord{RunID: runID, ID: domain.SOPDetectionEvalID(runID), Status: domain.RunEvalRunning, SOPDetection: true,
		CreatedAt: now.Add(-time.Hour), CreatedBy: writer, Model: "first-model"}
	claim := func(project string, item domain.RunEvalRecord, want bool) {
		t.Helper()
		got, err := store.ClaimSOPDetection(project, item, stale)
		must(err)
		if got != want {
			t.Fatalf("claim in %s = %v, want %v", project, got, want)
		}
	}
	claim(other, rec, false)
	claim(id, rec, true)
	pending(cfg.EnabledAt, runID, legacyID)
	recovered := rec
	recovered.CreatedAt, recovered.Model = now, "second-model"
	claim(id, recovered, true)
	claim(id, recovered, false)
	pending(cfg.EnabledAt, legacyID)
	rec.Status, rec.FinishedAt = domain.RunEvalSucceeded, now
	must(store.FinishSOPDetection(id, rec))
	owns, err := store.OwnsSOPDetection(id, recovered)
	must(err)
	if !owns {
		t.Fatal("expired claimant settled the replacement claim")
	}
	recovered.Status, recovered.FinishedAt = domain.RunEvalSucceeded, now
	must(store.FinishSOPDetection(other, recovered))
	owns, err = store.OwnsSOPDetection(id, recovered)
	must(err)
	if !owns {
		t.Fatal("claim was settled in a different project")
	}
	must(store.FinishSOPDetection(id, recovered))
	retry := recovered
	retry.Status = domain.RunEvalRunning
	claim(id, retry, false)
	pending(cfg.EnabledAt, legacyID)
	evals, err := store.ReadSOPDetectionEvaluations([]string{runID, legacyID})
	must(err)
	if len(evals) != 1 || evals[runID].Model != "second-model" || evals[runID].Status != domain.RunEvalSucceeded {
		t.Fatalf("persisted detections = %+v", evals)
	}
	update.Config = domain.SOPDetectionConfig{}
	stored, err = store.UpdateSOPDetection(t.Context(), update)
	must(err)
	if stored.Enabled || stored.Model != "second-model" {
		t.Fatalf("disabled detection = %+v", stored)
	}
	must(store.SetProjectArchived(id, &now, nowOwner))
	if _, found, err := store.ReadSOPDetection(id); err != nil || found {
		t.Fatalf("archived setting found = %v, err = %v", found, err)
	}
	_, err = store.UpdateSOPDetection(t.Context(), update)
	if result, ok := apperr.As(err); !ok || result.Kind != apperr.NotFound {
		t.Fatalf("archived project write: %v", err)
	}
	finding := domain.EvoFinding{ID: "selected-sop-contract-finding", ProjectID: other, AssetKind: domain.EvoAssetAgent,
		AssetID: "sop-contract-agent", Status: domain.EvoFindingOpen, SelectedSOPDetection: true}
	if err, ok := apperr.As(store.PutSelectedSOPFinding(finding, writer, false, true)); !ok || err.Kind != apperr.Forbidden {
		t.Fatalf("foreign finding write = %v", err)
	}
	if _, found := store.EvoFinding(finding.ID); found {
		t.Fatal("unauthorized finding was persisted")
	}
	must(store.PutSelectedSOPFinding(finding, nowOwner, false, true))
}
